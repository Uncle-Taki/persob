package conversation

import (
	"context"
	"errors"
	"fmt"

	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

// InboundRouter owns private-message routing. It exists outside cmd so the
// quarantine, stop and exact-prompt rules are exercised by the same code that
// runs in production.
type InboundRouter struct {
	conversations *postgres.ConversationRepo
	manager       *Manager
	sellers       *postgres.SellerProfileRepo
	quarantine    *postgres.InboundQuarantineRepo
}

func NewInboundRouter(conversations *postgres.ConversationRepo, manager *Manager, sellers *postgres.SellerProfileRepo, quarantine *postgres.InboundQuarantineRepo) *InboundRouter {
	return &InboundRouter{conversations: conversations, manager: manager, sellers: sellers, quarantine: quarantine}
}

// HandlePrivateMessage routes one authenticated private update. Ambiguous input
// is quarantined by metadata and payload digest only; it never reaches a
// conversation. A recognized stop is durable before any thread lookup.
func (r *InboundRouter) HandlePrivateMessage(ctx context.Context, accountID int64, msg *tg.Message) error {
	peer, ok := msg.PeerID.(*tg.PeerUser)
	if !ok || msg.Out || peer.UserID <= 0 {
		return nil
	}
	if accountID <= 0 {
		return fmt.Errorf("private message routing requires an authenticated Telegram account")
	}
	seller := peer.UserID
	header, _ := msg.ReplyTo.(*tg.MessageReplyHeader)
	var replyTo *int64
	if header != nil && header.ReplyToMsgID > 0 {
		id := int64(header.ReplyToMsgID)
		replyTo = &id
	}
	quarantine := func(reason string) error {
		return r.quarantine.Record(ctx, accountID, seller, int64(msg.ID), replyTo, reason, msg.Message)
	}
	// A spoofed sender is never routed, whatever its body says.
	if msg.FromID != nil {
		sender, ok := msg.FromID.(*tg.PeerUser)
		if !ok || sender.UserID != seller {
			return quarantine("sender_mismatch")
		}
	}
	// A recognized stop is recorded before any thread lookup, so paused and
	// closed threads cannot hide it. Missing FromID is accepted only for this
	// conservative suppression path.
	if IsSellerStop(msg.Message) {
		return r.sellers.RecordPeerStop(ctx, accountID, seller, "explicit_stop")
	}
	// Answers require a verified sender and an exact reply-to prompt.
	if msg.FromID == nil {
		return quarantine("unverified_sender")
	}
	if header == nil || header.ReplyToMsgID <= 0 {
		return quarantine("missing_reply_header")
	}
	if header.ReplyToPeerID != nil {
		peerRef, ok := header.ReplyToPeerID.(*tg.PeerUser)
		if !ok || peerRef.UserID != seller {
			return quarantine("reply_peer_mismatch")
		}
	}
	replyID := int64(header.ReplyToMsgID)
	conv, err := r.conversations.FindBySentPrompt(ctx, accountID, seller, replyID)
	if err != nil {
		return err
	}
	if conv == nil {
		return quarantine("unmatched_sent_prompt")
	}
	_, err = r.manager.HandleIncomingSellerMessage(postgres.WithPromptReply(ctx, accountID, seller, int64(msg.ID), replyID, msg.Message), conv.ID, msg.Message)
	if errors.Is(err, postgres.ErrPromptReplyUnmatched) {
		return quarantine("stale_or_replayed_reply")
	}
	return err
}
