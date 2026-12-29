package mongodb

import (
	"testing"

	"go.mongodb.org/mongo-driver/bson"
)

func TestRetentionFilterKeepsUnprocessedMessages(t *testing.T) {
	filter := retentionFilter("telegram_messages")
	if _, ok := filter["expires_at"]; !ok {
		t.Fatal("retention filter must only target documents without an expiry")
	}
	status, ok := filter["processing_status"].(bson.M)
	if !ok {
		t.Fatalf("processing status filter type = %T", filter["processing_status"])
	}
	excluded, ok := status["$nin"].([]string)
	if !ok {
		t.Fatalf("processing status exclusion type = %T", status["$nin"])
	}
	wantExcluded := map[string]bool{"pending": true, "processing": true, "failed": true}
	if len(excluded) != len(wantExcluded) {
		t.Fatalf("processing status exclusions = %#v", excluded)
	}
	for _, value := range excluded {
		if !wantExcluded[value] {
			t.Fatalf("unexpected processing status exclusion %q", value)
		}
		delete(wantExcluded, value)
	}
	if len(wantExcluded) != 0 {
		t.Fatalf("missing processing status exclusions: %#v", wantExcluded)
	}
	dispatch, ok := filter["dispatch_pending"].(bson.M)
	if !ok {
		t.Fatalf("dispatch filter type = %T", filter["dispatch_pending"])
	}
	if _, ok := dispatch["$ne"]; !ok {
		t.Fatal("dispatch-pending exclusion is missing")
	}
	exhausted, ok := filter["reconcile_exhausted"].(bson.M)
	if !ok {
		t.Fatalf("reconcile exhausted filter type = %T", filter["reconcile_exhausted"])
	}
	if _, ok := exhausted["$ne"]; !ok {
		t.Fatal("reconcile-exhausted exclusion is missing")
	}
}

func TestRetentionProtectedFilterCoversRecoveryNeeds(t *testing.T) {
	filter := retentionProtectedFilter("telegram_messages")
	branches, ok := filter["$or"].(bson.A)
	if !ok {
		t.Fatalf("protected filter $or type = %T", filter["$or"])
	}
	statusFound, dispatchFound, exhaustedFound := false, false, false
	for _, raw := range branches {
		branch, ok := raw.(bson.M)
		if !ok {
			t.Fatalf("protected branch type = %T", raw)
		}
		if status, ok := branch["processing_status"].(bson.M); ok {
			values, ok := status["$in"].([]string)
			if !ok {
				t.Fatalf("protected status values type = %T", status["$in"])
			}
			for _, value := range values {
				if value == "failed" {
					statusFound = true
				}
			}
		}
		if branch["dispatch_pending"] == true {
			dispatchFound = true
		}
		if branch["reconcile_exhausted"] == true {
			exhaustedFound = true
		}
	}
	if !statusFound || !dispatchFound || !exhaustedFound {
		t.Fatalf("protected filter missing branches: status=%v dispatch=%v exhausted=%v", statusFound, dispatchFound, exhaustedFound)
	}
}

func TestRetentionProtectedFilterMatchesNoDerivedRecord(t *testing.T) {
	filter := retentionProtectedFilter("extracted_messages")
	if len(filter) != 1 {
		t.Fatalf("derived protected filter = %#v", filter)
	}
}

func TestRetentionFilterForDerivedRecordsOnlyChecksExpiry(t *testing.T) {
	filter := retentionFilter("extracted_messages")
	if len(filter) != 1 {
		t.Fatalf("derived retention filter = %#v", filter)
	}
}
