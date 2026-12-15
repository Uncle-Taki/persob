package domain

import (
	"crypto/sha256"
	"fmt"
)

// RevisionKey identifies the immutable source content being dispatched.
func RevisionKey(msg *TelegramMessage) string {
	content := fmt.Sprintf("%d:%d:%v:%s", msg.TelegramChatID, msg.TelegramMessageID, msg.EditedDate, msg.MessageText)
	// Keep existing live-message keys stable while ensuring a deletion cannot
	// acknowledge or suppress a non-deleted revision with the same timestamp.
	if msg.Deleted {
		content += ":deleted"
	}
	return fmt.Sprintf("%x", sha256.Sum256([]byte(content)))
}

// IngestOutcome describes the atomic result of storing a Telegram delivery.
type IngestOutcome string

const (
	IngestInserted  IngestOutcome = "inserted"
	IngestUpdated   IngestOutcome = "updated"
	IngestUnchanged IngestOutcome = "unchanged"
	IngestStale     IngestOutcome = "stale"
)
