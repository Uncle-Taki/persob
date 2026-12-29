package domain

import (
	"errors"
	"time"
	_ "time/tzdata"

	"github.com/google/uuid"
)

// SourceCrawl is a durable, independently checkpointed collection of source history.
type SourceCrawl struct {
	ID             uuid.UUID  `json:"id"`
	WorkspaceID    uuid.UUID  `json:"workspace_id"`
	SourceID       uuid.UUID  `json:"source_id"`
	RequestedBy    uuid.UUID  `json:"requested_by"`
	StartAt        time.Time  `json:"start_at"`
	EndAt          time.Time  `json:"end_at"`
	Status         string     `json:"status"`
	OffsetID       int        `json:"offset_id"`
	LinkedOffsetID int        `json:"linked_offset_id"`
	ParentComplete bool       `json:"parent_complete"`
	LinkedComplete bool       `json:"linked_complete"`
	Scanned        int64      `json:"scanned"`
	NewCount       int64      `json:"new_count"`
	UpdatedCount   int64      `json:"updated_count"`
	SkippedCount   int64      `json:"skipped_count"`
	OldestAt       *time.Time `json:"oldest_at"`
	Attempts       int        `json:"attempts"`
	AvailableAt    time.Time  `json:"available_at"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	LastError      string     `json:"last_error"`
	ClaimToken     *uuid.UUID `json:"-"`
	LeaseUntil     *time.Time `json:"-"`
	// ObservedMessageIDs is page-local evidence persisted by CommitPage. It is
	// never scanned from the crawl row.
	ObservedMessageIDs []string `json:"-"`
}

type CrawlProgress struct {
	Scanned, NewCount, UpdatedCount, SkippedCount int64
	OldestAt                                      *time.Time
}

var ErrCrawlDate = errors.New("start_date must be a valid YYYY-MM-DD date no later than today in Asia/Tehran")

// CrawlStartDate interprets a Gregorian date in Tehran, independent of server/browser timezone.
func CrawlStartDate(value string, now time.Time) (time.Time, error) {
	loc, err := time.LoadLocation("Asia/Tehran")
	if err != nil {
		return time.Time{}, err
	}
	start, err := time.ParseInLocation("2006-01-02", value, loc)
	if err != nil || len(value) != 10 || start.Year() < 1 || start.Format("2006-01-02") != value || start.After(now) {
		return time.Time{}, ErrCrawlDate
	}
	return start.UTC(), nil
}

func CrawlTransition(status, action string) (string, bool) {
	switch action {
	case "pause":
		if status == "queued" || status == "running" || status == "waiting" {
			return "paused", true
		}
	case "resume":
		if status == "paused" {
			return "queued", true
		}
	case "cancel":
		if status == "queued" || status == "running" || status == "waiting" || status == "paused" || status == "failed" {
			return "cancelled", true
		}
	case "retry":
		if status == "failed" {
			return "queued", true
		}
	}
	return "", false
}
