package telegram

import (
	"testing"

	"github.com/gotd/td/tg"
)

func TestOutgoingSourceMessagesDevelopmentOnly(t *testing.T) {
	for _, environment := range []string{"development", "production", "test", ""} {
		for _, tc := range []struct {
			name   string
			peer   tg.PeerClass
			source bool
		}{
			{"group", &tg.PeerChat{ChatID: 1}, true},
			{"channel", &tg.PeerChannel{ChannelID: 1}, true},
			{"private", &tg.PeerUser{UserID: 1}, false},
			{"missing", nil, false},
		} {
			t.Run(environment+"/"+tc.name, func(t *testing.T) {
				want := environment == "development" && tc.source
				if got := allowOutgoingSourceMessage(environment, tc.peer); got != want {
					t.Fatalf("outgoing source message allowed = %v, want %v", got, want)
				}
			})
		}
	}
}
