package domain

import (
	"testing"
	"time"
)

func TestCrawlStartDateTehranBoundary(t *testing.T) {
	// Tehran is already November 27 while UTC and western browsers are on the 26th.
	now := time.Date(2026, 11, 26, 20, 30, 0, 0, time.UTC)
	for _, zone := range []*time.Location{time.UTC, time.FixedZone("west", -8*3600), time.FixedZone("east", 9*3600)} {
		got, err := CrawlStartDate("2026-11-27", now.In(zone))
		if err != nil || !got.Equal(now) {
			t.Fatalf("zone %s: %v %v", zone, got, err)
		}
	}
	if _, err := CrawlStartDate("2026-11-27", now.Add(-time.Nanosecond)); err == nil {
		t.Fatal("tomorrow accepted")
	}
	for _, invalid := range []string{"", "0000-01-01", "2026-11-28", "2026-02-29", "2026-1-01", "2026-11-27T00:00:00Z", " 2026-11-27", "2026-13-01"} {
		if _, err := CrawlStartDate(invalid, now); err == nil {
			t.Errorf("accepted %q", invalid)
		}
	}
}

func TestCrawlTransition(t *testing.T) {
	for _, tc := range []struct{ status, action, want string }{
		{"queued", "pause", "paused"}, {"running", "pause", "paused"}, {"waiting", "pause", "paused"},
		{"paused", "resume", "queued"}, {"failed", "retry", "queued"}, {"paused", "cancel", "cancelled"},
		{"completed", "retry", ""}, {"running", "retry", ""}, {"cancelled", "resume", ""}, {"paused", "pause", ""},
	} {
		got, ok := CrawlTransition(tc.status, tc.action)
		if got != tc.want || ok != (tc.want != "") {
			t.Errorf("%s %s: %s %v", tc.status, tc.action, got, ok)
		}
	}
}
