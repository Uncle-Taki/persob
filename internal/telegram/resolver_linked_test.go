package telegram

import (
	"testing"

	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/domain"
)

func TestLinkedDiscussionFromFullRequiresAuthorizedPeerHash(t *testing.T) {
	linked := &tg.ChannelFull{}
	linked.SetLinkedChatID(222)
	full := &tg.MessagesChatFull{
		FullChat: linked,
		Chats:    []tg.ChatClass{&tg.Channel{ID: 222, AccessHash: 333}},
	}
	peer, hash, err := linkedDiscussionFromFull(full)
	if err != nil || peer == nil || *peer != -1000000000222 || hash != 333 {
		t.Fatalf("linked discussion identity: peer=%v hash=%d err=%v", peer, hash, err)
	}

	full.Chats = []tg.ChatClass{&tg.Channel{ID: 222}}
	if _, _, err = linkedDiscussionFromFull(full); err == nil {
		t.Fatal("missing linked access hash was accepted")
	}

	full.FullChat = &tg.ChannelFull{}
	peer, hash, err = linkedDiscussionFromFull(full)
	if err != nil || peer != nil || hash != 0 {
		t.Fatalf("unlinked channel: peer=%v hash=%d err=%v", peer, hash, err)
	}
}

func TestLinkedInputPeerUsesNormalizedChannelAndHash(t *testing.T) {
	linked := int64(-1000000000222)
	peer, err := linkedInputPeer(&domain.TelegramSource{LinkedDiscussionPeerID: &linked, LinkedDiscussionAccessHash: 333})
	if err != nil {
		t.Fatal(err)
	}
	channel, ok := peer.(*tg.InputPeerChannel)
	if !ok || channel.ChannelID != 222 || channel.AccessHash != 333 {
		t.Fatalf("linked input peer: %#v", peer)
	}
	if _, err = linkedInputPeer(&domain.TelegramSource{LinkedDiscussionPeerID: &linked}); err == nil {
		t.Fatal("linked peer without access hash was accepted")
	}
}
