package telegram

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/domain"
)

// syncSources bounds each scan, preserves overlap for edits and resumes only from
// a fully processed history page. The cursor is not advanced by live callbacks.
func (c *Collector) syncSources(ctx context.Context) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		if c.cfg.TelegramBackfillLimit > 0 && c.telegramSourceRepo != nil {
			sources, err := c.telegramSourceRepo.ListActiveSources(ctx)
			if err != nil {
				slog.Error("source sync list", "error", err)
			} else {
				for _, s := range sources {
					if err = c.syncSource(ctx, s); err != nil {
						slog.Warn("source sync failed", "source_id", s.ID, "error", err)
					}
				}
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (c *Collector) syncSource(ctx context.Context, s *domain.TelegramSource) error {
	c.mu.Lock()
	client := c.tgClient
	c.mu.Unlock()
	if client == nil && c.historyFn == nil {
		return ErrResolverUnavailable
	}
	peer := sourceInputPeer(s)
	store := c.historyScan
	if store == nil {
		store = c.telegramSourceRepo
	}
	scan, err := store.LoadHistoryScan(ctx, s.ID)
	if err != nil {
		return err
	}
	checkpoint := scan.Checkpoint
	offset := scan.Offset
	seen := 0
	newest := max(checkpoint, scan.Newest)
	complete := false
	for seen < c.cfg.TelegramBackfillLimit {
		batch, err := c.getHistory(ctx, &tg.MessagesGetHistoryRequest{Peer: peer, OffsetID: offset, Limit: min(100, c.cfg.TelegramBackfillLimit-seen)})
		if err != nil {
			if handled, waitErr := HandleFloodWait(ctx, err); handled && waitErr == nil {
				continue
			}
			return fmt.Errorf("history unavailable")
		}
		data, ok := batch.(interface {
			GetMessages() []tg.MessageClass
			GetUsers() []tg.UserClass
			GetChats() []tg.ChatClass
		})
		if !ok {
			return fmt.Errorf("unexpected history response")
		}
		entities := tg.Entities{Users: map[int64]*tg.User{}, Chats: map[int64]*tg.Chat{}, Channels: map[int64]*tg.Channel{}}
		for _, u := range data.GetUsers() {
			if v, ok := u.(*tg.User); ok {
				entities.Users[v.ID] = v
			}
		}
		for _, chat := range data.GetChats() {
			switch v := chat.(type) {
			case *tg.Chat:
				entities.Chats[v.ID] = v
			case *tg.Channel:
				entities.Channels[v.ID] = v
			}
		}
		list := data.GetMessages()
		if len(list) == 0 {
			complete = true
			break
		}
		for i := len(list) - 1; i >= 0; i-- {
			if msg, ok := list[i].(*tg.Message); ok {
				if int64(msg.ID) > newest {
					newest = int64(msg.ID)
				}
				if c.historyMessages != nil {
					err = c.historyMessages(ctx, entities, msg, msg.EditDate != 0)
				} else {
					err = c.handleTelegramMessageClass(ctx, entities, msg, msg.EditDate != 0)
				}
				if err != nil {
					return err
				}
			}
		}
		nextOffset := offset
		for _, message := range list {
			id := message.GetID()
			if id > 0 && (nextOffset == 0 || id < nextOffset) {
				nextOffset = id
			}
		}
		if nextOffset == 0 || nextOffset == offset {
			return fmt.Errorf("history page did not advance; cursor preserved")
		}
		offset = nextOffset
		seen += len(list)
		if checkpoint > 0 && int64(offset) <= checkpoint {
			complete = true
			break
		}
	}
	// A fresh source has no checkpoint yet. Keep the resumable offset until the
	// scan exhausts accessible history or reaches the declared boundary.
	// Marking completion after one page would turn that page's oldest id into a
	// permanent horizon and silently skip the middle of the source.
	return store.SaveHistoryScan(ctx, s.ID, scan, offset, newest, complete)
}
