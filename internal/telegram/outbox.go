package telegram

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/jackc/pgx/v5"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/policy"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"log/slog"
	"strconv"
	"time"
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
		if _, err := c.marketDB.Pool.Exec(ctx, `INSERT INTO telegram_peer_cache(peer_id,access_hash) VALUES($1,$2) ON CONFLICT(peer_id) DO UPDATE SET access_hash=EXCLUDED.access_hash,updated_at=NOW()`, id, user.AccessHash); err != nil {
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
func (c *Collector) dispatchOne(ctx context.Context) error {
	if c.cfg.DemoAuthEnabled || (c.cfg.TelegramMockMode && c.mockClient == nil) {
		return fmt.Errorf("outbound delivery is disabled in demo or unconfigured mock mode")
	}
	// Serialize eligibility and send against pause/opt-out transitions. The
	// transaction has a bounded lifetime; RandomID is stable across redelivery.
	if c.cfg.InQuietHours(time.Now()) {
		return nil
	}
	callCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	tx, err := c.marketDB.Pool.Begin(callCtx)
	if err != nil {
		return err
	}
	defer tx.Rollback(callCtx)
	var id, conversation uuid.UUID
	var seller int64
	var text string
	// Claim the conversation before its queue row, as cancellation does.
	err = tx.QueryRow(callCtx, `
		SELECT m.id,m.conversation_id,m.seller_id,m.text
		FROM outbound_messages m JOIN conversations c ON c.id=m.conversation_id
		WHERE m.status IN ('queued','failed') AND m.attempts<3
		  AND m.available_at<=NOW() AND c.state<>'PAUSED'
		ORDER BY m.created_at,m.id FOR UPDATE OF c SKIP LOCKED LIMIT 1
	`).Scan(&id, &conversation, &seller, &text)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var ready bool
	err = tx.QueryRow(callCtx, `
		SELECT status IN ('queued','failed') AND attempts<3 AND available_at<=NOW()
		FROM outbound_messages WHERE id=$1 FOR UPDATE
	`, id).Scan(&ready)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && !ready) {
		return nil
	}
	if err != nil {
		return err
	}
	var eligible bool
	err = tx.QueryRow(callCtx, `SELECT c.state IN ('AWAITING_CONSENT','WAITING_FOR_REPLY','ACTIVE') AND c.approved_at IS NOT NULL
 AND NOT COALESCE(sp.opted_out,false) AND (sp.cooldown_until IS NULL OR sp.cooldown_until<=NOW())
 AND EXISTS(SELECT 1 FROM users u WHERE u.id=c.owner_id AND u.active=true AND u.role='buyer')
 AND EXISTS(SELECT 1 FROM interests i WHERE i.user_id=c.owner_id AND i.product_id=c.product_id AND i.buy_enabled=true)
 AND EXISTS(
   SELECT 1 FROM offers o
   JOIN telegram_sources ts ON ts.id=o.source_id AND ts.workspace_id=o.workspace_id
   JOIN source_assignments sa ON sa.workspace_id=o.workspace_id AND sa.source_id=o.source_id AND sa.buyer_id=c.owner_id
   WHERE o.id=c.offer_id AND o.seller_id=c.seller_id AND o.source_revision_at<=c.approved_at
     AND o.listing_status='active' AND (o.expiration_date IS NULL OR o.expiration_date>NOW())
     AND (o.listing_expires_at IS NULL OR o.listing_expires_at>NOW()) AND ts.is_active=true AND ts.deleted_at IS NULL AND ts.ingestion_status='active'
 )
 FROM conversations c LEFT JOIN seller_profiles sp ON sp.seller_id=c.seller_id WHERE c.id=$1 FOR UPDATE OF c`, conversation).Scan(&eligible)
	if err != nil {
		return err
	}
	if eligible {
		var interest domain.Interest
		var offer domain.Offer
		err = tx.QueryRow(callCtx, `
			SELECT i.buy_enabled,i.max_price_amount,i.min_quantity,COALESCE(i.preferred_city,''),i.required_attributes,
			       o.price_amount,o.price_currency,COALESCE(o.quantity,0),COALESCE(o.seller_city,''),
			       COALESCE(o.brand,''),COALESCE(o.model,''),COALESCE(o.manufacturer,''),COALESCE(o.condition,'')
			FROM conversations c
			JOIN interests i ON i.user_id=c.owner_id AND i.product_id=c.product_id
			JOIN offers o ON o.id=c.offer_id
			WHERE c.id=$1 FOR SHARE OF i,o
		`, conversation).Scan(
			&interest.BuyEnabled, &interest.MaxPriceAmount, &interest.MinQuantity, &interest.PreferredCity, &interest.RequiredAttributes,
			&offer.PriceAmount, &offer.PriceCurrency, &offer.Quantity, &offer.SellerCity,
			&offer.Brand, &offer.Model, &offer.Manufacturer, &offer.Condition)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		eligible = err == nil && policy.InterestMatchesOffer(interest, &offer)
	}
	if !eligible {
		_, err = tx.Exec(callCtx, `UPDATE outbound_messages SET status='cancelled',last_error='Outreach no longer eligible' WHERE id=$1`, id)
		if err != nil {
			return err
		}
		return tx.Commit(callCtx)
	}
	var telegramID int64
	if c.mockClient != nil {
		err = c.mockClient.SendMessage(callCtx, seller, text)
	} else {
		var hash int64
		err = tx.QueryRow(callCtx, `SELECT access_hash FROM telegram_peer_cache WHERE peer_id=$1`, seller).Scan(&hash)
		if err == nil {
			c.mu.Lock()
			client := c.tgClient
			c.mu.Unlock()
			if client == nil {
				return ErrResolverUnavailable
			}
			var updates tg.UpdatesClass
			updates, err = client.API().MessagesSendMessage(callCtx, &tg.MessagesSendMessageRequest{Peer: &tg.InputPeerUser{UserID: seller, AccessHash: hash}, Message: text, RandomID: int64(binary.BigEndian.Uint64(id[:8]) & 0x7fffffffffffffff)})
			if err == nil {
				switch u := updates.(type) {
				case *tg.UpdateShortSentMessage:
					telegramID = int64(u.ID)
				case *tg.Updates:
					for _, update := range u.Updates {
						if msg, ok := update.(*tg.UpdateMessageID); ok {
							telegramID = int64(msg.ID)
						}
					}
				}
			}
		}
	}
	if err != nil {
		// The RPC deadline may already have expired. Persist failure with a fresh
		// bounded context, so timeouts cannot reset attempts and spin forever.
		_ = tx.Rollback(context.WithoutCancel(ctx))
		recordCtx, done := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer done()
		delay := 60
		if match := floodWaitRegex.FindStringSubmatch(err.Error()); len(match) == 2 {
			if seconds, parseErr := strconv.Atoi(match[1]); parseErr == nil && seconds > delay {
				delay = seconds
			}
		}
		_, recordErr := c.marketDB.Pool.Exec(recordCtx, `UPDATE outbound_messages SET status='failed',attempts=attempts+1,last_error='Telegram send failed; retry scheduled',available_at=NOW()+($2*INTERVAL '1 second') WHERE id=$1 AND status IN('queued','failed')`, id, delay)
		if recordErr != nil {
			return recordErr
		}
		return fmt.Errorf("outbound %s failed", id)
	}

	if _, err = tx.Exec(callCtx, `UPDATE outbound_messages SET status='sent',attempts=attempts+1,last_error=NULL,telegram_message_id=$2,sent_at=NOW() WHERE id=$1`, id, telegramID); err != nil {
		return err
	}
	return tx.Commit(callCtx)
}

func (c *Collector) maintainRetention(ctx context.Context) {
	if c.cfg.RetentionDays <= 0 {
		return
	}
	ticker := time.NewTicker(time.Hour)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if c.retentionHandler != nil {
				if err := c.retentionHandler(ctx); err != nil {
					slog.Error("message retention", "error", err)
				}
			}
			if c.marketDB != nil {
				cutoff := time.Now().Add(-time.Duration(c.cfg.RetentionDays) * 24 * time.Hour)
				for _, query := range []string{`DELETE FROM inbound_receipts WHERE processed_at<$1 AND conversation_id IN(SELECT id FROM conversations WHERE state IN('COMPLETED','DECLINED','OPTED_OUT'))`, `DELETE FROM outbound_messages WHERE created_at<$1 AND conversation_id IN(SELECT id FROM conversations WHERE state IN('COMPLETED','DECLINED','OPTED_OUT'))`, `DELETE FROM audit_logs WHERE created_at<$1`} {
					if _, err := c.marketDB.Pool.Exec(ctx, query, cutoff); err != nil {
						slog.Error("history retention", "error", err)
					}
				}
			}
		}
	}
}
