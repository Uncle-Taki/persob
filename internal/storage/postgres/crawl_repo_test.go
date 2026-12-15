package postgres_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

func TestCrawlConcurrentStartAndControls(t *testing.T) {
	db := covDB(t, true)
	ctx := context.Background()
	s := covTelegramSource(t, db, uuid.New(), covBuyerID, -861, "crawl")
	repo := postgres.NewCrawlRepo(db)
	if j, err := repo.Latest(ctx, s.ID); err != nil || j != nil {
		t.Fatalf("empty latest: %v %v", j, err)
	}
	var wg sync.WaitGroup
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := repo.Create(ctx, s.ID, covBuyerID, "2026-01-01", time.Now())
			results <- err
		}()
	}
	wg.Wait()
	close(results)
	ok, conflicts := 0, 0
	for err := range results {
		if err == nil {
			ok++
		} else if errors.Is(err, postgres.ErrCrawlConflict) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	if ok != 1 || conflicts != 1 {
		t.Fatalf("success %d conflict %d", ok, conflicts)
	}
	j, err := repo.Claim(ctx)
	if err != nil || j == nil {
		t.Fatalf("claim %v %v", j, err)
	}
	paused, err := repo.Control(ctx, s.ID, j.ID, "pause")
	if err != nil || paused.Status != "paused" {
		t.Fatalf("pause %v %v", paused, err)
	}
	if ok, err := repo.CommitPage(ctx, j, 42, domain.CrawlProgress{Scanned: 10}, false); err != nil || ok {
		t.Fatalf("paused claim committed: %v %v", ok, err)
	}
	if _, err := repo.Create(ctx, s.ID, covBuyerID, "2026-01-01", time.Now()); !errors.Is(err, postgres.ErrCrawlConflict) {
		t.Fatalf("paused duplicate: %v", err)
	}
	if _, err := repo.Control(ctx, s.ID, j.ID, "resume"); err != nil {
		t.Fatal(err)
	}
	claimed, err := repo.Claim(ctx)
	if err != nil || claimed == nil {
		t.Fatalf("resume claim %v %v", claimed, err)
	}
	if *claimed.ClaimToken == *j.ClaimToken {
		t.Fatal("claim token reused")
	}
	if ok, err := repo.Renew(ctx, j); err != nil || ok {
		t.Fatalf("stale claim renewed %v %v", ok, err)
	}
	oldest := time.Now().Add(-time.Hour)
	if ok, err := repo.CommitPage(ctx, claimed, 100, domain.CrawlProgress{Scanned: 100, NewCount: 60, UpdatedCount: 10, SkippedCount: 30, OldestAt: &oldest}, false); err != nil || !ok {
		t.Fatalf("commit %v %v", ok, err)
	}
	j, err = repo.Claim(ctx)
	if err != nil || j == nil {
		t.Fatalf("claim %v %v", j, err)
	}
	if ok, err := repo.Fail(ctx, j, "Telegram access is unavailable"); err != nil || !ok {
		t.Fatalf("fail %v %v", ok, err)
	}
	retried, err := repo.Control(ctx, s.ID, j.ID, "retry")
	if err != nil {
		t.Fatal(err)
	}
	if !retried.StartAt.Equal(j.StartAt) || !retried.EndAt.Equal(j.EndAt) || retried.OffsetID != 100 || retried.Scanned != 100 || retried.NewCount != 60 {
		t.Fatalf("retry lost progress: %+v", retried)
	}
	if _, err := repo.Control(ctx, s.ID, j.ID, "cancel"); err != nil {
		t.Fatal(err)
	}
	if _, err := repo.Control(ctx, s.ID, j.ID, "resume"); !errors.Is(err, postgres.ErrCrawlConflict) {
		t.Fatalf("resumed cancelled: %v", err)
	}
	if _, err := repo.Create(ctx, s.ID, covBuyerID, "2026-01-01", time.Now()); err != nil {
		t.Fatal(err)
	}
	// A job cannot be controlled under another source identifier.
	s2 := covTelegramSource(t, db, uuid.New(), covBuyerID, -862, "other")
	if _, err := repo.Control(ctx, s2.ID, j.ID, "retry"); !errors.Is(err, postgres.ErrCrawlNotFound) {
		t.Fatalf("cross source control: %v", err)
	}
}

func TestCrawlLeaseRecoveryFairnessAndDeferredRetry(t *testing.T) {
	db := covDB(t, true)
	ctx := context.Background()
	repo := postgres.NewCrawlRepo(db)
	s1 := covTelegramSource(t, db, uuid.New(), covBuyerID, -863, "first")
	s2 := covTelegramSource(t, db, uuid.New(), covBuyerID, -864, "second")
	for _, s := range []*domain.TelegramSource{s1, s2} {
		if _, err := repo.Create(ctx, s.ID, covBuyerID, "2026-01-01", time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	j, err := repo.Claim(ctx)
	if err != nil || j == nil {
		t.Fatalf("claim %v %v", j, err)
	}
	if _, err := db.Pool.Exec(ctx, `UPDATE source_crawls SET lease_until=NOW()-INTERVAL '1 second' WHERE id=$1`, j.ID); err != nil {
		t.Fatal(err)
	}
	recovered, err := repo.Claim(ctx)
	if err != nil || recovered == nil || recovered.ID != j.ID {
		t.Fatalf("recovery %v %v", recovered, err)
	}
	if ok, err := repo.CommitPage(ctx, j, 1, domain.CrawlProgress{}, false); ok || err != nil {
		t.Fatalf("expired claim committed %v %v", ok, err)
	}
	if ok, err := repo.CommitPage(ctx, recovered, 200, domain.CrawlProgress{Scanned: 100}, false); !ok || err != nil {
		t.Fatalf("recovered commit %v %v", ok, err)
	}
	other, err := repo.Claim(ctx)
	if err != nil || other == nil || other.SourceID != s2.ID {
		t.Fatalf("starved other source %v %v", other, err)
	}
	if ok, err := repo.Defer(ctx, other, time.Hour, "Telegram requested a wait"); !ok || err != nil {
		t.Fatalf("defer %v %v", ok, err)
	}
	latest, err := repo.Latest(ctx, s2.ID)
	if err != nil || latest.Status != "waiting" || latest.Attempts != 1 {
		t.Fatalf("defer state %v %v", latest, err)
	}
	first, err := repo.Claim(ctx)
	if err != nil || first == nil || first.ID != j.ID {
		t.Fatalf("eligible first %v %v", first, err)
	}
	if ok, err := repo.CommitPage(ctx, first, 201, domain.CrawlProgress{Scanned: 1}, true); !ok || err != nil {
		t.Fatalf("complete %v %v", ok, err)
	}
	if next, err := repo.Claim(ctx); err != nil || next != nil {
		t.Fatalf("claimed early %v %v", next, err)
	}
}

func TestCrawlSourcePauseResumeDelete(t *testing.T) {
	db := covDB(t, true)
	ctx := context.Background()
	repo := postgres.NewCrawlRepo(db)
	sources := postgres.NewTelegramSourceRepo(db)
	s := covTelegramSource(t, db, uuid.New(), covBuyerID, -865, "source lifecycle")
	if _, err := repo.Create(ctx, s.ID, covBuyerID, "2026-01-01", time.Now()); err != nil {
		t.Fatal(err)
	}
	j, err := repo.Claim(ctx)
	if err != nil || j == nil {
		t.Fatalf("claim %v %v", j, err)
	}
	if err := sources.UpdateStatus(ctx, s.ID, domain.IngestionStatusPaused, nil); err != nil {
		t.Fatal(err)
	}
	latest, err := repo.Latest(ctx, s.ID)
	if err != nil || latest.Status != "paused" {
		t.Fatalf("source pause %v %v", latest, err)
	}
	if _, err := repo.Control(ctx, s.ID, j.ID, "resume"); !errors.Is(err, postgres.ErrCrawlConflict) {
		t.Fatalf("inactive resume %v", err)
	}
	if ok, err := repo.Renew(ctx, j); ok || err != nil {
		t.Fatalf("paused renew %v %v", ok, err)
	}
	if err := sources.UpdateStatus(ctx, s.ID, domain.IngestionStatusActive, nil); err != nil {
		t.Fatal(err)
	}
	if next, err := repo.Claim(ctx); next != nil || err != nil {
		t.Fatalf("source resume silently resumed crawl %v %v", next, err)
	}
	if _, err := repo.Control(ctx, s.ID, j.ID, "resume"); err != nil {
		t.Fatal(err)
	}
	// DeleteWorkspace checks the live administrator role.
	if _, err := db.Pool.Exec(ctx, `UPDATE users SET role='admin',active=true WHERE id=$1`, covBuyerID); err != nil {
		t.Fatal(err)
	}
	if err := sources.DeleteWorkspace(ctx, s.ID, covBuyerID); err != nil {
		t.Fatal(err)
	}
	var status string
	if err := db.Pool.QueryRow(ctx, `SELECT status FROM source_crawls WHERE id=$1`, j.ID).Scan(&status); err != nil || status != "cancelled" {
		t.Fatalf("delete state %s %v", status, err)
	}
	if _, err := repo.Latest(ctx, s.ID); !errors.Is(err, postgres.ErrCrawlNotFound) {
		t.Fatalf("deleted source visible %v", err)
	}
}
