package telegram

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/buyerworkflow"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func (c *Collector) SetMarketplaceRepo(db *postgres.DB) { c.marketDB = db }
func (c *Collector) cacheEntities(ctx context.Context, e tg.Entities) error {
	if c.marketDB == nil {
		return nil
	}
	for id, user := range e.Users {
		if user.AccessHash == 0 {
			continue
		}
		if _, err := c.marketDB.Pool.Exec(ctx, `INSERT INTO telegram_peer_cache(peer_id,access_hash,telegram_account_id) VALUES($1,$2,$3) ON CONFLICT(peer_id) DO UPDATE SET access_hash=EXCLUDED.access_hash,telegram_account_id=EXCLUDED.telegram_account_id,updated_at=NOW()`, id, user.AccessHash, c.AccountID()); err != nil {
			return err
		}
	}
	return nil
}
func (c *Collector) runOutbox(ctx context.Context) {
	// Demo-auth and mock Telegram modes must never fall through to a real
	// MTProto client. A mock mode without its mock transport fails closed.
	if c.cfg.DemoAuthEnabled || (c.cfg.TelegramMockMode && c.mockClient == nil) {
		return
	}
	if c.marketDB == nil || !c.cfg.OutreachEnabled {
		return
	}
	// Abandoned-claim recovery runs in the independent maintenance service, so
	// the gateway does not duplicate scheduled maintenance and still never
	// blind-resends an already-started claim (the outbox only selects queued
	// work).
	interval := c.cfg.OutboundInterval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := c.dispatchOne(ctx); err != nil {
				slog.Warn("outbound dispatch", "error", err)
			}
		}
	}
}

type outboundRowQuerier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// outboundAllowed evaluates the live delivery fence for one outbound prompt.
// With claimed=true it requires the caller's active claim generation; with
// claimed=false it previews a queued/failed row before a claim lease or exchange
// is created, so already-unauthorized work leaves no exchange artifact.
func (c *Collector) outboundAllowed(ctx context.Context, q outboundRowQuerier, id uuid.UUID, generation, accountID, seller int64, claimed bool) (bool, *uuid.UUID, string, string, string, string, []byte, error) {
	claimFence := "m.status IN ('queued','failed') AND m.claim_generation=$2"
	if claimed {
		claimFence = "m.status='sending' AND m.claim_generation=$2"
	}
	query := `
		SELECT
		  EXISTS(
		    SELECT 1 FROM outbound_messages m
		    JOIN conversations c ON c.id=m.conversation_id
		    JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		    JOIN interests i ON i.id=c.interest_id AND i.user_id=c.owner_id AND i.product_id=c.product_id AND i.buy_enabled=true
		    JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		    JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
		    JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		    JOIN action_approvals a ON a.id=m.approval_id
		    JOIN action_approvals live ON live.id=c.approval_action_id
		    WHERE m.id=$1 AND ` + claimFence + `
		      AND m.approval_id IS NOT NULL AND m.action_digest<>'' AND m.content_digest<>''
		      AND a.binding_version=1 AND a.owner_id=c.owner_id AND a.workspace_id=o.workspace_id
		      AND a.action_type='contact' AND a.action_purpose=c.purpose
		      AND a.conversation_id=c.id AND a.telegram_account_id=$3 AND a.peer_id=c.seller_id
		      AND a.requirement_id IS NOT DISTINCT FROM c.approval_requirement_id
		      AND a.requirement_version IS NOT DISTINCT FROM c.approval_requirement_version
		      AND a.offer_id=o.id AND a.listing_revision=o.source_revision_at
		      AND a.action_digest IS NOT NULL AND a.action_digest<>''
		      AND a.status='used' AND a.used_at IS NOT NULL
		      AND a.revoked_at IS NULL AND a.expires_at>NOW()
		      AND a.consumed_entity_type='conversation' AND a.consumed_entity_id=c.id
		      AND live.binding_version=1 AND live.owner_id=c.owner_id AND live.workspace_id=o.workspace_id
		      AND live.action_type='contact' AND live.action_purpose=c.purpose
		      AND live.conversation_id=c.id AND live.telegram_account_id=$3 AND live.peer_id=c.seller_id
		      AND live.requirement_id IS NOT DISTINCT FROM c.approval_requirement_id
		      AND live.requirement_version IS NOT DISTINCT FROM c.approval_requirement_version
		      AND live.offer_id=o.id AND live.listing_revision=o.source_revision_at
		      AND live.action_digest=c.approval_action_digest
		      AND live.status='used' AND live.used_at IS NOT NULL
		      AND live.revoked_at IS NULL AND live.expires_at>NOW()
		      AND live.consumed_entity_type='conversation' AND live.consumed_entity_id=c.id
		      AND c.invalidated_at IS NULL
		      AND c.state IN ('AWAITING_CONSENT','WAITING_FOR_REPLY','ACTIVE')
		      AND c.approved_at IS NOT NULL AND NOT c.approval_legacy AND c.approval_expires_at>NOW()
		      AND c.approval_purpose=c.purpose AND c.approval_purpose IN ('listing_intake','price_clarification','availability_check')
		      AND c.approval_policy_version='purchasing-v1'
		      AND c.approval_telegram_account_id=$3 AND c.approval_peer_id=c.seller_id
		      AND m.telegram_account_id=c.approval_telegram_account_id
		      AND i.version=c.approval_interest_version
		      AND o.source_revision_at=c.approval_offer_revision_at
		      AND o.source_message_id=c.approval_source_message_id
		      AND o.source_item_key=c.approval_source_item_key
		      AND o.price_amount IS NOT DISTINCT FROM c.approval_price_amount
		      AND COALESCE(o.price_currency,'')=COALESCE(c.approval_price_currency,'')
		      AND COALESCE(o.price_basis,'')=COALESCE(c.approval_price_basis,'')
		      AND o.pack_size IS NOT DISTINCT FROM c.approval_pack_size
		      AND COALESCE(o.quantity,0)=COALESCE(c.approval_quantity,0)
		      AND o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
		      AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())
		      AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		      AND ts.reconciliation_required_at IS NULL
		      AND NOT COALESCE((SELECT sp.opted_out FROM seller_profiles sp WHERE sp.seller_id=c.seller_id),false)
		      AND NOT EXISTS(SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=c.seller_id AND sp.cooldown_until>NOW())
		      AND NOT EXISTS(SELECT 1 FROM telegram_peer_stops st WHERE st.telegram_account_id=$3 AND st.peer_id=$4)
		      AND EXISTS(SELECT 1 FROM source_permissions p WHERE p.source_id=o.source_id AND p.purpose='contact'
		                 AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>'')
		      AND NOT EXISTS(SELECT 1 FROM system_controls sc WHERE sc.name='outreach_halt' AND sc.enabled)
		  ) OR EXISTS(
		    SELECT 1 FROM outbound_messages m
		    JOIN conversations c ON c.id=m.conversation_id
		    JOIN users u ON u.id=c.owner_id AND u.active=true AND u.role='buyer'
		    JOIN interests i ON i.id=c.interest_id AND i.user_id=c.owner_id AND i.product_id=c.product_id AND i.buy_enabled=true
		    JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		    JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
		    JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
		    JOIN action_approvals a ON a.id=m.approval_id
		    JOIN seller_quotes q ON q.id=a.consumed_entity_id AND q.conversation_id=c.id
		      AND q.owner_id=c.owner_id AND q.seller_id=c.seller_id AND q.direction='buyer'
		      AND q.status='pending' AND q.nonbinding
		    JOIN seller_quotes tq ON tq.id=a.quote_id AND tq.conversation_id=c.id
		      AND tq.owner_id=c.owner_id AND tq.version=a.quote_version AND tq.direction='seller'
		      AND tq.status='countered' AND (tq.expires_at IS NULL OR tq.expires_at>NOW())
		      AND tq.price_basis IN ('unit','pack','box','carton','total')
		    WHERE m.id=$1 AND ` + claimFence + `
		      AND m.approval_id IS NOT NULL AND m.action_digest<>'' AND m.content_digest<>''
		      AND a.binding_version=1 AND a.owner_id=c.owner_id AND a.workspace_id=o.workspace_id
		      AND a.action_type='counter' AND a.action_purpose='nonbinding_counteroffer'
		      AND a.conversation_id=c.id AND a.telegram_account_id=$3 AND a.peer_id=c.seller_id
		      AND m.telegram_account_id=a.telegram_account_id AND m.seller_id=a.peer_id
		      AND a.requirement_id IS NOT NULL AND a.requirement_version IS NOT NULL
		      AND EXISTS(SELECT 1 FROM owner_requirement_versions rv
		                 WHERE rv.requirement_id=a.requirement_id AND rv.version=a.requirement_version
		                   AND rv.status='confirmed' AND rv.activated_interest_id=c.interest_id
		                   AND rv.activated_interest_version=i.version
		                   AND NOT EXISTS(SELECT 1 FROM owner_requirement_versions newer
		                                  WHERE newer.requirement_id=a.requirement_id
		                                    AND newer.version>a.requirement_version AND newer.status='confirmed'))
		      AND a.offer_id=o.id AND a.listing_revision=o.source_revision_at
		      AND a.action_digest IS NOT NULL AND a.action_digest<>''
		      AND a.status='used' AND a.used_at IS NOT NULL
		      AND a.revoked_at IS NULL AND a.expires_at>NOW()
		      AND a.consumed_entity_type='seller_quote' AND a.consumed_entity_id=q.id
		      AND q.version=tq.version+1 AND q.round=(a.terms->>'round')::int
		      AND q.price_amount=(a.terms->>'price_amount')::bigint
		      AND q.price_currency=a.terms->>'currency'
		      AND q.price_basis=a.terms->>'basis'
		      AND q.pack_size IS NOT DISTINCT FROM NULLIF(a.terms->>'pack_size','')::int
		      AND q.quantity IS NOT DISTINCT FROM NULLIF(a.terms->>'quantity','')::int
		      AND NOT EXISTS(SELECT 1 FROM seller_quotes newer
		                     WHERE newer.conversation_id=c.id AND newer.version>q.version)
		      AND c.invalidated_at IS NULL
		      AND c.state IN ('AWAITING_APPROVAL','AWAITING_CONSENT','WAITING_FOR_REPLY','ACTIVE')
		      AND NOT EXISTS(SELECT 1 FROM conversation_outcomes co WHERE co.conversation_id=c.id)
		      AND o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
		      AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW())
		      AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
		      AND ts.reconciliation_required_at IS NULL
		      AND NOT COALESCE((SELECT sp.opted_out FROM seller_profiles sp WHERE sp.seller_id=c.seller_id),false)
		      AND NOT EXISTS(SELECT 1 FROM seller_profiles sp WHERE sp.seller_id=c.seller_id AND sp.cooldown_until>NOW())
		      AND NOT EXISTS(SELECT 1 FROM telegram_peer_stops st WHERE st.telegram_account_id=$3 AND st.peer_id=$4)
		      AND EXISTS(SELECT 1 FROM source_permissions p WHERE p.source_id=o.source_id AND p.purpose='contact'
		                 AND p.revoked_at IS NULL AND p.expires_at>NOW() AND btrim(p.contact_basis)<>'')
		      AND NOT EXISTS(SELECT 1 FROM system_controls sc WHERE sc.name='outreach_halt' AND sc.enabled)
		  ),
		  m.approval_id,m.action_digest,m.content_digest,COALESCE(a.action_digest,''),COALESCE(a.action_type,''),
		  COALESCE(a.terms,'{}'::jsonb)::text
		FROM outbound_messages m
		LEFT JOIN action_approvals a ON a.id=m.approval_id
		WHERE m.id=$1 AND ` + claimFence
	var allowed bool
	var approvalID *uuid.UUID
	var promptDigest, contentDigest, authorityDigest, actionType string
	var termsRaw []byte
	err := q.QueryRow(ctx, query, id, generation, accountID, seller).Scan(&allowed, &approvalID, &promptDigest, &contentDigest, &authorityDigest, &actionType, &termsRaw)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil, "", "", "", "", nil, nil
	}
	if err != nil {
		return false, nil, "", "", "", "", nil, err
	}
	allowed = allowed && approvalID != nil && authorityDigest != "" && contentDigest != "" && promptDigest != "" && actionType != ""
	return allowed, approvalID, promptDigest, contentDigest, authorityDigest, actionType, termsRaw, nil
}

// outboundPolicyAllows is the final live buyer-policy check before the durable
// send-start marker. It uses the same basis-aware policy as matching, approval
// and shortlist generation, under the shared send boundary held by dispatch.
func (c *Collector) outboundPolicyAllows(ctx context.Context, id uuid.UUID) (bool, error) {
	var purpose string
	var interest domain.Interest
	var offer domain.Offer
	var listingStatus string
	var requiredRaw []byte
	err := c.marketDB.Pool.QueryRow(ctx, `
		SELECT c.purpose,
		       i.buy_enabled,i.max_price_amount,i.price_basis,i.min_quantity,COALESCE(i.preferred_city,''),i.required_attributes,
		       o.price_amount,o.price_currency,COALESCE(o.price_basis,''),o.pack_size,COALESCE(o.quantity,0),
		       COALESCE(o.seller_city,''),COALESCE(o.brand,''),COALESCE(o.model,''),COALESCE(o.manufacturer,''),
		       COALESCE(o.condition,''),COALESCE(o.listing_status,'')
		FROM outbound_messages m
		JOIN conversations c ON c.id=m.conversation_id
		JOIN interests i ON i.id=c.interest_id AND i.user_id=c.owner_id AND i.product_id=c.product_id
		JOIN offers o ON o.id=c.offer_id AND o.seller_id=c.seller_id
		WHERE m.id=$1`, id).Scan(&purpose,
		&interest.BuyEnabled, &interest.MaxPriceAmount, &interest.PriceBasis, &interest.MinQuantity,
		&interest.PreferredCity, &requiredRaw,
		&offer.PriceAmount, &offer.PriceCurrency, &offer.PriceBasis, &offer.PackSize, &offer.Quantity,
		&offer.SellerCity, &offer.Brand, &offer.Model, &offer.Manufacturer, &offer.Condition, &listingStatus)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	interest.RequiredAttributes = requiredRaw
	if listingStatus != string(domain.ListingStatusActive) {
		return false, nil
	}
	offer.ListingStatus = domain.ListingStatusActive
	return policy.AuthorizesPurpose(purpose, policy.EvaluateInterest(interest, &offer)), nil
}

func (c *Collector) outboundBindingValid(actionType, text string, approvalID *uuid.UUID, promptDigest, contentDigest, authorityDigest string, termsRaw []byte, id uuid.UUID) bool {
	if approvalID == nil || authorityDigest == "" || contentDigest == "" || promptDigest == "" {
		return false
	}
	switch actionType {
	case "contact":
		var approvedTerms struct {
			Message string `json:"message"`
		}
		if json.Unmarshal(termsRaw, &approvedTerms) != nil || approvedTerms.Message != text {
			return false
		}
	case "counter":
		var approvedTerms struct {
			QuoteID      string `json:"quote_id"`
			QuoteVersion int    `json:"quote_version"`
			PriceAmount  int64  `json:"price_amount"`
			Currency     string `json:"currency"`
			Basis        string `json:"basis"`
			PackSize     *int   `json:"pack_size"`
			Quantity     *int   `json:"quantity"`
			Round        int    `json:"round"`
		}
		if json.Unmarshal(termsRaw, &approvedTerms) != nil || approvedTerms.QuoteID == "" ||
			approvedTerms.QuoteVersion <= 0 || approvedTerms.PriceAmount <= 0 || approvedTerms.Round <= 0 ||
			(buyerworkflow.CounterMessage(approvedTerms.PriceAmount, approvedTerms.Currency,
				approvedTerms.Basis, approvedTerms.PackSize, approvedTerms.Quantity, approvedTerms.Round) != text) {
			return false
		}
	default:
		return false
	}
	return contentDigest == buyerworkflow.ContentDigest(text) &&
		promptDigest == buyerworkflow.PromptDigest(authorityDigest, id, contentDigest)
}

// dispatchOne claims one prompt under a short transaction, serializes its
// transport boundary with peer stops and authority mutations, records a durable
// send-start marker, and releases database locks before the network call.
func (c *Collector) dispatchOne(ctx context.Context) error {
	if c.cfg.DemoAuthEnabled || (c.cfg.TelegramMockMode && c.mockClient == nil) {
		return fmt.Errorf("outbound delivery is disabled in demo or unconfigured mock mode")
	}
	accountID := c.AccountID()
	if accountID <= 0 {
		return fmt.Errorf("outbound delivery requires an authenticated telegram account")
	}
	if c.cfg.InQuietHours(time.Now()) {
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	var conversation uuid.UUID
	err := c.marketDB.Pool.QueryRow(callCtx, `
		SELECT m.conversation_id
		FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
		WHERE m.status IN ('queued','failed') AND m.attempts<3
		  AND m.available_at<=NOW() AND c.state<>'PAUSED'
		  AND m.telegram_account_id=$1
		ORDER BY m.created_at,m.id LIMIT 1
	`, accountID).Scan(&conversation)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	claimConvLock, err := c.marketDB.ConversationLock(callCtx, conversation)
	if err != nil {
		return err
	}

	var id uuid.UUID
	var seller, generation int64
	var text string
	claimed := false
	func() {
		tx, txErr := c.marketDB.Pool.Begin(callCtx)
		if txErr != nil {
			err = txErr
			return
		}
		defer tx.Rollback(callCtx)
		txErr = tx.QueryRow(callCtx, `
			SELECT m.id,m.seller_id,m.text,m.claim_generation
			FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
			WHERE m.conversation_id=$2 AND m.status IN ('queued','failed') AND m.attempts<3
			  AND m.available_at<=NOW() AND c.state<>'PAUSED'
			  AND m.telegram_account_id=$1
			ORDER BY m.created_at,m.id FOR UPDATE OF c,m SKIP LOCKED LIMIT 1
		`, accountID, conversation).Scan(&id, &seller, &text, &generation)
		if errors.Is(txErr, pgx.ErrNoRows) {
			err = tx.Commit(callCtx)
			return
		}
		if txErr != nil {
			err = txErr
			return
		}
		preAllowed, preApproval, prePrompt, preContent, preAuthority, preActionType, preTerms, preErr := c.outboundAllowed(callCtx, tx, id, generation, accountID, seller, false)
		if preErr != nil {
			err = preErr
			return
		}
		preAllowed = preAllowed && c.outboundBindingValid(preActionType, text, preApproval, prePrompt, preContent, preAuthority, preTerms, id)
		if !preAllowed {
			_, txErr = tx.Exec(callCtx, `UPDATE outbound_messages
				SET status='cancelled',cancel_reason='claim_invalidated',claimed_at=NULL,
				    last_error='Outreach no longer eligible'
				WHERE id=$1 AND status IN ('queued','failed') AND claim_generation=$2`, id, generation)
			if txErr != nil {
				err = txErr
				return
			}
			err = tx.Commit(callCtx)
			return
		}
		var activeOutbound uuid.UUID
		txErr = tx.QueryRow(callCtx, `
			SELECT outbound_id FROM outbound_exchanges
			WHERE telegram_account_id=$1 AND peer_id=$2 AND state IN ('sending','sent')
			FOR UPDATE
		`, accountID, seller).Scan(&activeOutbound)
		if txErr != nil && !errors.Is(txErr, pgx.ErrNoRows) {
			err = txErr
			return
		}
		if activeOutbound != uuid.Nil && activeOutbound != id {
			_, _ = tx.Exec(callCtx, `UPDATE outbound_messages SET available_at=NOW()+INTERVAL '30 seconds' WHERE id=$1`, id)
			err = tx.Commit(callCtx)
			return
		}
		if txErr = tx.QueryRow(callCtx, `
			UPDATE outbound_messages SET status='sending',claimed_at=NOW(),send_started_at=NULL,
			  claim_generation=claim_generation+1,cancel_reason=NULL
			WHERE id=$1 AND telegram_account_id=$2 AND status IN ('queued','failed')
			RETURNING claim_generation
		`, id, accountID).Scan(&generation); txErr != nil {
			err = txErr
			return
		}
		if _, txErr = tx.Exec(callCtx, `
			INSERT INTO outbound_exchanges(id,telegram_account_id,peer_id,outbound_id,state,generation,lease_until)
			VALUES($1,$2,$3,$4,'sending',$5,NOW()+INTERVAL '6 seconds')
			ON CONFLICT (outbound_id) DO UPDATE SET state='sending',
			  telegram_account_id=EXCLUDED.telegram_account_id,peer_id=EXCLUDED.peer_id,
			  generation=EXCLUDED.generation,lease_until=EXCLUDED.lease_until,updated_at=NOW()
		`, uuid.New(), accountID, seller, id, generation); txErr != nil {
			err = txErr
			return
		}
		err = tx.Commit(callCtx)
		claimed = err == nil
	}()
	claimConvLock.Release()
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}
	stopHeartbeat := c.startClaimLeaseHeartbeat(context.WithoutCancel(ctx), id, generation)
	defer stopHeartbeat()

	// The claim transaction is closed. A pause/cancel can now observe the
	// provably-unsent claim before we acquire the transport boundary.
	releasePeer, err := c.marketDB.PeerLock(callCtx, accountID, seller)
	if err != nil {
		return c.requeueUnsent(ctx, id, generation, "send coordination unavailable")
	}
	defer releasePeer.Release()
	releaseBoundary, err := c.marketDB.SendBoundaryLock(callCtx, false)
	if err != nil {
		return c.requeueUnsent(ctx, id, generation, "send boundary unavailable")
	}
	defer releaseBoundary.Release()
	conversationLock, err := c.marketDB.ConversationLock(callCtx, conversation)
	if err != nil {
		return c.requeueUnsent(ctx, id, generation, "conversation lock unavailable")
	}
	defer conversationLock.Release()

	for _, lock := range []*postgres.AdvisoryLock{releasePeer, releaseBoundary, conversationLock} {
		if verifyErr := lock.Verify(callCtx); verifyErr != nil {
			return c.requeueUnsent(context.WithoutCancel(ctx), id, generation, "lock ownership lost")
		}
	}

	allowed, approvalID, promptDigest, contentDigest, authorityDigest, actionType, termsRaw, err := c.outboundAllowed(callCtx, c.marketDB.Pool, id, generation, accountID, seller, true)
	if err == nil && !c.outboundBindingValid(actionType, text, approvalID, promptDigest, contentDigest, authorityDigest, termsRaw, id) {
		allowed = false
	}
	if err != nil {
		return err
	}
	if allowed && actionType == "contact" {
		allowed, err = c.outboundPolicyAllows(callCtx, id)
		if err != nil {
			return c.requeueUnsent(context.WithoutCancel(ctx), id, generation, "policy check unavailable")
		}
	}
	if !allowed {
		return c.abortUnsentClaim(context.WithoutCancel(ctx), id, generation, "claim_invalidated")
	}
	if c.mockClient == nil {
		var contactable bool
		if err = c.marketDB.Pool.QueryRow(callCtx, `SELECT EXISTS(
			SELECT 1 FROM telegram_peer_cache WHERE peer_id=$1 AND access_hash<>0
			  AND telegram_account_id=$2)`, seller, accountID).Scan(&contactable); err != nil {
			return c.requeueUnsent(context.WithoutCancel(ctx), id, generation, "peer lookup unavailable")
		}
		if !contactable {
			return c.abortUnsentClaim(context.WithoutCancel(ctx), id, generation, "peer_not_contactable")
		}
	}

	// The durable send-start marker is written only after every lock and the
	// exact approval/content binding have been verified. A crash before this
	// marker is provably unsent; a crash after it is reviewed uncertainty.
	tag, err := c.marketDB.Pool.Exec(callCtx, `UPDATE outbound_messages
		SET send_started_at=NOW()
		WHERE id=$1 AND status='sending' AND claim_generation=$2 AND send_started_at IS NULL`, id, generation)
	if err != nil {
		return c.requeueUnsent(context.WithoutCancel(ctx), id, generation, "start marker unavailable")
	}
	if tag.RowsAffected() != 1 {
		return c.requeueUnsent(context.WithoutCancel(ctx), id, generation, "claim changed before start")
	}
	for _, lock := range []*postgres.AdvisoryLock{releasePeer, releaseBoundary, conversationLock} {
		if verifyErr := lock.Verify(callCtx); verifyErr != nil {
			return c.rollbackUnsentStart(context.WithoutCancel(ctx), id, generation, "lock ownership lost before transport")
		}
	}
	// No SQL transaction or conversation lock is held during transport. Pause
	// and cancel can proceed immediately and observe the durable start marker;
	// authority mutations remain excluded by the shared send boundary.
	conversationLock.Release()

	telegramID, sendErr := c.sendPrompt(callCtx, accountID, seller, text, id)
	recordCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer done()
	if sendErr != nil {
		return c.recordDispatchFailure(recordCtx, id, generation, sendErr)
	}
	if telegramID == 0 {
		return c.recordUncertain(recordCtx, id, generation, 0, "provider returned no message id")
	}
	return c.recordDispatchSent(recordCtx, id, generation, telegramID)
}

// startClaimLeaseHeartbeat keeps a live dispatch's exchange lease fresh while
// transport is slow. Process death stops the heartbeat, so replacement recovery
// observes an expired lease within a bounded interval instead of waiting for an
// arbitrarily old claim.
func (c *Collector) startClaimLeaseHeartbeat(ctx context.Context, id uuid.UUID, generation int64) func() {
	loopCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-loopCtx.Done():
				return
			case <-ticker.C:
				beatCtx, beatCancel := context.WithTimeout(loopCtx, 2*time.Second)
				_, _ = c.marketDB.Pool.Exec(beatCtx, `UPDATE outbound_exchanges
					SET lease_until=NOW()+INTERVAL '6 seconds',updated_at=NOW()
					WHERE outbound_id=$1 AND generation=$2 AND state='sending'`, id, generation)
				beatCancel()
			}
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

func (c *Collector) sendPrompt(ctx context.Context, accountID, seller int64, text string, id uuid.UUID) (int64, error) {
	if c.mockClient != nil {
		return c.mockClient.SendActionMessageWithID(ctx, id.String(), seller, text)
	}
	var hash int64
	if err := c.marketDB.Pool.QueryRow(ctx,
		`SELECT access_hash FROM telegram_peer_cache WHERE peer_id=$1 AND telegram_account_id=$2 AND access_hash<>0`,
		seller, accountID).Scan(&hash); err != nil {
		return 0, fmt.Errorf("peer access hash unavailable for this account: %w", err)
	}
	c.mu.Lock()
	client := c.tgClient
	c.mu.Unlock()
	if client == nil {
		return 0, ErrResolverUnavailable
	}
	updates, err := client.API().MessagesSendMessage(ctx, &tg.MessagesSendMessageRequest{
		Peer:     &tg.InputPeerUser{UserID: seller, AccessHash: hash},
		Message:  text,
		RandomID: int64(binary.BigEndian.Uint64(id[:8]) & 0x7fffffffffffffff),
	})
	if err != nil {
		return 0, err
	}
	switch u := updates.(type) {
	case *tg.UpdateShortSentMessage:
		return int64(u.ID), nil
	case *tg.Updates:
		for _, update := range u.Updates {
			if msg, ok := update.(*tg.UpdateMessageID); ok {
				return int64(msg.ID), nil
			}
		}
	}
	return 0, nil
}

func (c *Collector) recordDispatchSent(ctx context.Context, id uuid.UUID, generation, telegramID int64) error {
	tx, err := c.marketDB.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	tag, err := tx.Exec(ctx, `
		UPDATE outbound_messages SET status='sent',attempts=attempts+1,last_error=NULL,
		  telegram_message_id=$2,sent_at=NOW(),uncertain_reason=NULL
		WHERE id=$1 AND status='sending' AND claim_generation=$3`, id, telegramID, generation)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		// Pause/cancel or lease recovery may have flipped this generation's row to
		// uncertain while the transport call was in flight. The provider returned
		// an explicit success, so record the delivered fact without resending. If
		// the row was cancelled or resolved elsewhere, preserve uncertainty.
		var status, convState string
		var currentGen int64
		var uncertainReason *string
		err = tx.QueryRow(ctx, `
			SELECT m.status,m.claim_generation,m.uncertain_reason,c.state
			FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
			WHERE m.id=$1 FOR UPDATE OF m`, id).Scan(&status, &currentGen, &uncertainReason, &convState)
		if err != nil {
			return err
		}
		reason := ""
		if uncertainReason != nil {
			reason = *uncertainReason
		}
		inFlightOutcome := reason == "paused_after_claim" || reason == "cancelled_after_claim" ||
			reason == "claim_lease_expired" || reason == "sent_after_claim_lost" ||
			reason == "permission_revoked_during_send" || reason == "emergency_halt_during_send" ||
			reason == "seller_stop_during_send"
		recoverable := currentGen == generation && status == "uncertain" && inFlightOutcome
		if recoverable {
			if _, err = tx.Exec(ctx, `
				UPDATE outbound_messages SET status='sent',attempts=attempts+1,last_error=NULL,
				  telegram_message_id=$2,sent_at=NOW(),uncertain_reason=NULL
				WHERE id=$1 AND status='uncertain' AND claim_generation=$3`, id, telegramID, generation); err != nil {
				return err
			}
			// Preserve an authority/operator closure recorded while the RPC was
			// in flight; otherwise the successful prompt becomes the active
			// exchange target. Pause leaves the exchange active as sent so the
			// delivered prompt remains the exact reply target after resume.
			if _, err = tx.Exec(ctx, `
				UPDATE outbound_exchanges
				SET state=CASE
				  WHEN state IN ('stopped','expired') THEN state
				  WHEN $3 IN ('CANCELLED','OPTED_OUT') THEN 'stopped'
				  ELSE 'sent'
				END,prompt_message_id=$2,lease_until=NULL,updated_at=NOW()
				WHERE outbound_id=$1`, id, telegramID, convState); err != nil {
				return err
			}
			return tx.Commit(ctx)
		}
		if status != "sent" {
			if _, err = tx.Exec(ctx, `
				UPDATE outbound_messages SET status='uncertain',attempts=attempts+1,telegram_message_id=$2,
				  uncertain_reason='sent_after_claim_lost',last_error='Delivery outcome requires review'
				WHERE id=$1 AND status<>'sent'`, id, telegramID); err != nil {
				return err
			}
			if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='uncertain',prompt_message_id=$2,lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, id, telegramID); err != nil {
				return err
			}
		}
		return tx.Commit(ctx)
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='sent',prompt_message_id=$2,lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, id, telegramID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// abortUnsentClaim releases a claim that failed the pre-RPC eligibility fence.
// The generation guard proves this process still owns the row, and no transport
// call has started, so it is safe to revive the prompt after a pause.
func (c *Collector) abortUnsentClaim(ctx context.Context, id uuid.UUID, generation int64, reason string) error {
	record, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	tx, err := c.marketDB.Pool.Begin(record)
	if err != nil {
		return err
	}
	defer tx.Rollback(record)
	var state string
	err = tx.QueryRow(record, `SELECT c.state FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
		WHERE m.id=$1 AND m.status='sending' AND m.claim_generation=$2 AND m.send_started_at IS NULL
		FOR UPDATE OF m`, id, generation).Scan(&state)
	if errors.Is(err, pgx.ErrNoRows) {
		return tx.Commit(record)
	}
	if err != nil {
		return err
	}
	if state == "PAUSED" {
		reason = "paused"
	}
	if _, err = tx.Exec(record, `UPDATE outbound_messages
		SET status='cancelled',cancel_reason=$3,claimed_at=NULL,send_started_at=NULL,
		    last_error='Outreach no longer eligible'
		WHERE id=$1 AND status='sending' AND claim_generation=$2 AND send_started_at IS NULL`,
		id, generation, reason); err != nil {
		return err
	}
	if _, err = tx.Exec(record, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, id); err != nil {
		return err
	}
	return tx.Commit(record)
}

// requeueUnsent reverts a claim that never passed the durable send-start
// marker. It is generation-fenced, so a stale worker can never overwrite a
// newer claim or a paused/cancelled row.
func (c *Collector) requeueUnsent(ctx context.Context, id uuid.UUID, generation int64, reason string) error {
	record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	tx, err := c.marketDB.Pool.Begin(record)
	if err != nil {
		return err
	}
	defer tx.Rollback(record)
	tag, err := tx.Exec(record, `UPDATE outbound_messages
		SET status='queued',claimed_at=NULL,send_started_at=NULL,cancel_reason=NULL,
		    available_at=NOW()+INTERVAL '5 seconds',last_error=$3
		WHERE id=$1 AND status='sending' AND claim_generation=$2 AND send_started_at IS NULL`, id, generation, reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		if _, err = tx.Exec(record, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, id); err != nil {
			return err
		}
	}
	return tx.Commit(record)
}

// rollbackUnsentStart clears a start marker written by this process when a
// final lock ownership verification fails before the transport call. The
// caller guarantees no transport request was started.
func (c *Collector) rollbackUnsentStart(ctx context.Context, id uuid.UUID, generation int64, reason string) error {
	record, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	tx, err := c.marketDB.Pool.Begin(record)
	if err != nil {
		return err
	}
	defer tx.Rollback(record)
	tag, err := tx.Exec(record, `UPDATE outbound_messages
		SET status='queued',claimed_at=NULL,send_started_at=NULL,cancel_reason=NULL,
		    available_at=NOW()+INTERVAL '1 second',last_error=$3
		WHERE id=$1 AND status='sending' AND claim_generation=$2`, id, generation, reason)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 1 {
		if _, err = tx.Exec(record, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, id); err != nil {
			return err
		}
	}
	return tx.Commit(record)
}

func (c *Collector) recordUncertain(ctx context.Context, id uuid.UUID, generation, telegramID int64, reason string) error {
	tx, err := c.marketDB.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err = tx.Exec(ctx, `
		UPDATE outbound_messages SET status='uncertain',attempts=attempts+1,last_error='Delivery outcome requires review',
		  uncertain_reason=$4,telegram_message_id=NULLIF($3,0)
		WHERE id=$1 AND status='sending' AND claim_generation=$2`, id, generation, telegramID, reason); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='uncertain',lease_until=NULL,updated_at=NOW()
		WHERE outbound_id=$1 AND state IN ('sending','failed')
		AND EXISTS(SELECT 1 FROM outbound_messages m WHERE m.id=$1 AND m.status='uncertain')`, id); err != nil {
		return err
	}
	// An ambiguous delivery must become visible review work, not a silently
	// waiting conversation. Resuming will not resend this prompt because only
	// provably unsent cancelled rows are revived.
	if _, err = tx.Exec(ctx, `UPDATE conversations SET state='PAUSED',
		notes=COALESCE(notes,'')||' | Delivery outcome requires review',version=version+1,updated_at=NOW()
		WHERE id=(SELECT conversation_id FROM outbound_messages WHERE id=$1 AND status='uncertain')
		  AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED','PAUSED')`, id); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func (c *Collector) recordDispatchFailure(ctx context.Context, id uuid.UUID, generation int64, sendErr error) error {
	// Only a rate-limit refusal is known not to have delivered. Every other
	// transport error is ambiguous and must not be retried automatically.
	delay := 0
	if match := floodWaitRegex.FindStringSubmatch(sendErr.Error()); len(match) == 2 {
		if seconds, parseErr := strconv.Atoi(match[1]); parseErr == nil && seconds > delay {
			delay = seconds
		}
	}
	if delay == 0 {
		return c.recordUncertain(ctx, id, generation, 0, "transport outcome unknown")
	}
	tx, err := c.marketDB.Pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var attempts int
	if err = tx.QueryRow(ctx, `UPDATE outbound_messages SET status=CASE WHEN attempts+1>=3 THEN 'exhausted' ELSE 'failed' END,
		attempts=attempts+1,last_error='Telegram rate limit; retry scheduled',available_at=NOW()+($2*INTERVAL '1 second'),
		claimed_at=NULL,send_started_at=NULL
		WHERE id=$1 AND status='sending' AND claim_generation=$3 RETURNING attempts`, id, delay, generation).Scan(&attempts); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return tx.Commit(ctx)
		}
		return err
	}
	if _, err = tx.Exec(ctx, `UPDATE outbound_exchanges SET state='failed',lease_until=NULL,updated_at=NOW() WHERE outbound_id=$1`, id); err != nil {
		return err
	}
	if attempts >= 3 {
		if _, err = tx.Exec(ctx, `UPDATE conversations SET state='PAUSED',
			notes=COALESCE(notes,'')||' | Delivery retries exhausted',version=version+1,updated_at=NOW()
			WHERE id=(SELECT conversation_id FROM outbound_messages WHERE id=$1)
			  AND state NOT IN ('COMPLETED','DECLINED','OPTED_OUT','CANCELLED','PAUSED')`, id); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}
