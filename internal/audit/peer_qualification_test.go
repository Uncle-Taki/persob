//go:build audit

package audit_test

import (
	"context"
	"testing"
	"time"

	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/conversation"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/matching"
	"github.com/perso/perso-mind/internal/queue"
	"github.com/perso/perso-mind/internal/storage/mongodb"
	"github.com/perso/perso-mind/internal/storage/postgres"
	"github.com/perso/perso-mind/internal/worker"
)

// A readable listing does not imply a contactable seller. Only an authorized
// user peer with a usable access hash for the authenticated account and a live
// contact grant may produce an outreach draft.
func TestOnlyQualifiedPeersProduceOutreachDrafts(t *testing.T) {
	cases := []struct {
		name         string
		senderType   string
		accessHash   int64
		cache        bool
		cacheAcct    int64
		unboundCache bool
		wantDraft    bool
	}{
		{name: "channel identity", senderType: "channel", wantDraft: false},
		{name: "anonymous sender", senderType: "anonymous", wantDraft: false},
		{name: "user without access hash", senderType: "user", wantDraft: false},
		{name: "user with zero hash", senderType: "user", cache: true, wantDraft: false},
		{name: "hash bound to another account", senderType: "user", cache: true, accessHash: 42, cacheAcct: 7002, wantDraft: false},
		{name: "hash bound to unbound legacy row", senderType: "user", cache: true, accessHash: 42, unboundCache: true, wantDraft: false},
		{name: "qualified synthetic user", senderType: "user", cache: true, accessHash: 42, cacheAcct: 7001, wantDraft: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			db := database(t, true)
			mongo := mongoFixture(t)
			p := product(t, db, "iPhone 15 Pro")
			if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='buyer',active=true WHERE id=$1`, buyerID); err != nil {
				t.Fatal(err)
			}
			source := &domain.TelegramSource{OwnerID: buyerID, TelegramPeerID: -1008801,
				Title: "peer qualification fixture", SourceType: domain.TelegramSourceTypeSupergroup,
				DetectedType: domain.TelegramSourceTypeSupergroup, IsActive: true,
				IngestionStatus: domain.IngestionStatusActive}
			if err := postgres.NewTelegramSourceRepo(db).Create(ctx, source); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Pool.Exec(ctx, `INSERT INTO source_assignments(source_id,buyer_id) VALUES($1,$2)`, source.ID, buyerID); err != nil {
				t.Fatal(err)
			}
			if err := postgres.NewInterestRepo(db).Create(ctx, &domain.Interest{UserID: buyerID, ProductID: p.ID, BuyEnabled: true}); err != nil {
				t.Fatal(err)
			}
			grantContact(t, db, source.ID, buyerID)
			const seller, account = int64(5150), int64(7001)
			if tc.cache {
				acct := tc.cacheAcct
				if acct == 0 && !tc.unboundCache {
					acct = account
				}
				if _, err := db.Pool.Exec(ctx, `INSERT INTO telegram_peer_cache(peer_id,access_hash,telegram_account_id) VALUES($1,$2,$3)`, seller, tc.accessHash, acct); err != nil {
					t.Fatal(err)
				}
			}
			messages := mongodb.NewMessagesRepo(mongo)
			cfg := &config.Config{OperatorUserID: buyerID.String(), TelegramAccountID: account,
				OutreachEnabled: true, ConversationMaxQuestions: 3}
			repo := postgres.NewConversationRepo(db)
			manager := conversation.NewManager(cfg, repo, nil, nil, nil, nil)
			proc := worker.NewMessageProcessor(cfg, messages, mongodb.NewExtractionRepo(mongo), nil, nil,
				matching.NewMatcher(postgres.NewProductRepo(db)), postgres.NewOfferRepo(db),
				postgres.NewProductRepo(db), postgres.NewInterestRepo(db),
				postgres.NewSellerProfileRepo(db), postgres.NewMatchResultRepo(db), manager, nil, nil)
			proc.SetSourcePermissionRepo(postgres.NewSourcePermissionRepo(db))
			proc.SetSourceRepo(postgres.NewTelegramSourceRepo(db))
			msg := &domain.TelegramMessage{TelegramChatID: source.TelegramPeerID, TelegramMessageID: 9,
				SenderID: seller, SenderType: tc.senderType, SourceID: source.ID.String(),
				MessageDate: time.Now().UTC().Truncate(time.Second),
				MessageText: "فروش آیفون ۱۵ پرو ۲۵۶ گیگ قیمت ۹۸ میلیون تومان تهران"}
			if err := messages.UpsertMessage(ctx, msg); err != nil {
				t.Fatal(err)
			}
			if err := proc.ProcessStreamMessage(ctx, "peer-qualification", &queue.StreamPayload{Message: msg}); err != nil {
				t.Fatal(err)
			}
			var drafts int
			if err := db.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM conversations WHERE owner_id=$1`, buyerID).Scan(&drafts); err != nil {
				t.Fatal(err)
			}
			if (drafts > 0) != tc.wantDraft {
				t.Fatalf("drafts=%d want=%v", drafts, tc.wantDraft)
			}
			if tc.wantDraft {
				var state string
				if err := db.Pool.QueryRow(ctx, `SELECT state FROM conversations WHERE owner_id=$1`, buyerID).Scan(&state); err != nil {
					t.Fatal(err)
				}
				if state != string(domain.ConvStateAwaitingApproval) {
					t.Fatalf("draft state=%q, must require explicit approval", state)
				}
			}
		})
	}
}
