package telegram

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gotd/td/tg"
	"github.com/gotd/td/tgerr"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
	"github.com/perso/perso-mind/internal/storage/postgres"
)

type historySave struct {
	previous postgres.HistoryScan
	offset   int
	newest   int64
	complete bool
}

type fakeHistoryStore struct {
	scans map[uuid.UUID]postgres.HistoryScan
	saves []historySave
}

func newFakeHistoryStore() *fakeHistoryStore {
	return &fakeHistoryStore{scans: map[uuid.UUID]postgres.HistoryScan{}}
}

func (f *fakeHistoryStore) LoadHistoryScan(_ context.Context, id uuid.UUID) (postgres.HistoryScan, error) {
	return f.scans[id], nil
}

func (f *fakeHistoryStore) SaveHistoryScan(_ context.Context, id uuid.UUID, previous postgres.HistoryScan, offset int, newest int64, complete bool) error {
	f.saves = append(f.saves, historySave{previous: previous, offset: offset, newest: newest, complete: complete})
	scan := f.scans[id]
	if complete {
		if newest > scan.Checkpoint {
			scan.Checkpoint = newest
		}
		scan.Offset = 0
		scan.Newest = 0
	} else {
		scan.Offset = offset
		scan.Newest = newest
	}
	f.scans[id] = scan
	return nil
}

type fakeHistory struct {
	total    int
	pageSize int
	calls    int
	offsets  []int
	failAt   map[int]error
}

func (f *fakeHistory) get(_ context.Context, req *tg.MessagesGetHistoryRequest) (tg.MessagesMessagesClass, error) {
	f.calls++
	f.offsets = append(f.offsets, req.OffsetID)
	if err, ok := f.failAt[f.calls]; ok {
		return nil, err
	}
	limit := req.Limit
	if f.pageSize > 0 {
		limit = min(limit, f.pageSize)
	}
	start := f.total
	if req.OffsetID > 0 {
		start = min(f.total, req.OffsetID-1)
	}
	messages := make([]tg.MessageClass, 0, limit)
	for id := start; id >= 1 && len(messages) < limit; id-- {
		messages = append(messages, &tg.Message{ID: id, PeerID: &tg.PeerChannel{ChannelID: 42}, Date: 1})
	}
	return &tg.MessagesMessages{Messages: messages}, nil
}

func newSyncCollector(store *fakeHistoryStore, history *fakeHistory, seen *[]int) *Collector {
	return &Collector{
		cfg:         &config.Config{TelegramBackfillLimit: 50},
		historyScan: store,
		historyFn:   history.get,
		historyMessages: func(_ context.Context, _ tg.Entities, msg *tg.Message, _ bool) error {
			*seen = append(*seen, msg.ID)
			return nil
		},
	}
}

func runSync(t *testing.T, c *Collector, source *domain.TelegramSource, limit int) *fakeHistoryStore {
	t.Helper()
	store := c.historyScan.(*fakeHistoryStore)
	for i := 0; i < limit; i++ {
		if err := c.syncSource(context.Background(), source); err != nil {
			t.Fatalf("sync %d: %v", i, err)
		}
		if n := len(store.saves); n > 0 && store.saves[n-1].complete {
			return store
		}
	}
	t.Fatalf("history scan did not complete in %d runs", limit)
	return nil
}

func assertCovered(t *testing.T, seen []int, total int) {
	t.Helper()
	slices.Sort(seen)
	for i := 1; i <= total; i++ {
		if !slices.Contains(seen, i) {
			t.Fatalf("message %d was skipped; covered %d of %d", i, len(seen), total)
		}
	}
	if len(seen) != total {
		t.Fatalf("processed %d messages, want %d unique", len(seen), total)
	}
}

func TestHistorySyncCoversPageBoundariesWithoutSkipping(t *testing.T) {
	for _, total := range []int{0, 1, 50, 100, 150} {
		t.Run(string(rune('0'+total/50))+"_"+itoa(total), func(t *testing.T) {
			store := newFakeHistoryStore()
			history := &fakeHistory{total: total}
			var seen []int
			c := newSyncCollector(store, history, &seen)
			source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
			runSync(t, c, source, 20)
			assertCovered(t, seen, total)
			if total > 0 && store.scans[source.ID].Checkpoint != int64(total) {
				t.Fatalf("checkpoint = %d, want %d", store.scans[source.ID].Checkpoint, total)
			}
			if len(store.saves) == 0 || !store.saves[len(store.saves)-1].complete {
				t.Fatalf("final save did not declare exhaustion: %+v", store.saves)
			}
		})
	}
}

func TestHistorySyncResumesFromCheckpointInsteadOfNewestPage(t *testing.T) {
	const total = 160
	store := newFakeHistoryStore()
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	store.scans[source.ID] = postgres.HistoryScan{Checkpoint: 10}
	history := &fakeHistory{total: total}
	var seen []int
	c := newSyncCollector(store, history, &seen)
	runSync(t, c, source, 20)
	assertCovered(t, seen, total)
	var nonFinal []int
	for _, save := range store.saves {
		if !save.complete {
			nonFinal = append(nonFinal, save.offset)
		}
	}
	if !slices.Equal(nonFinal, []int{111, 61, 11}) {
		t.Fatalf("resumable offsets = %v, want [111 61 11]", nonFinal)
	}
	if history.offsets[0] != 0 {
		t.Fatalf("first fetch offset = %d, want newest page", history.offsets[0])
	}
}

func TestHistorySyncRestartKeepsContiguousOffset(t *testing.T) {
	const total = 160
	store := newFakeHistoryStore()
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	history := &fakeHistory{total: total}
	var seen []int
	first := newSyncCollector(store, history, &seen)
	if err := first.syncSource(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	if got := store.scans[source.ID]; got.Checkpoint != 0 || got.Offset != 111 {
		t.Fatalf("interrupted scan = %+v, want offset 111 without a checkpoint", got)
	}
	// A process restart builds a new collector over the persisted boundary.
	restarted := newSyncCollector(store, history, &seen)
	if err := restarted.syncSource(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	if got := history.offsets[len(history.offsets)-1]; got != 111 {
		t.Fatalf("restart fetched from offset %d, want the persisted 111: %v", got, history.offsets)
	}
	runSync(t, restarted, source, 20)
	assertCovered(t, seen, total)
}

func TestHistorySyncShortPagesStillProgress(t *testing.T) {
	store := newFakeHistoryStore()
	history := &fakeHistory{total: 100, pageSize: 20}
	var seen []int
	c := newSyncCollector(store, history, &seen)
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	if err := c.syncSource(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	// A 20-message reply is not proof of exhaustion; the same run must ask for
	// older history until its budget is spent.
	if len(history.offsets) != 3 {
		t.Fatalf("short-page run fetched %v, want three pages within budget", history.offsets)
	}
	if got := store.scans[source.ID]; got.Checkpoint != 0 || got.Offset != 51 {
		t.Fatalf("short-page boundary = %+v, want offset 51", got)
	}
}

func TestHistorySyncAdvancesAcrossServiceOnlyPage(t *testing.T) {
	store := newFakeHistoryStore()
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	var seen []int
	calls := 0
	c := &Collector{
		cfg:         &config.Config{TelegramBackfillLimit: 50},
		historyScan: store,
		historyFn: func(context.Context, *tg.MessagesGetHistoryRequest) (tg.MessagesMessagesClass, error) {
			calls++
			if calls == 1 {
				return &tg.MessagesMessages{Messages: []tg.MessageClass{
					&tg.MessageService{ID: 9, PeerID: &tg.PeerChannel{ChannelID: 42}},
					&tg.MessageService{ID: 8, PeerID: &tg.PeerChannel{ChannelID: 42}},
				}}, nil
			}
			return &tg.MessagesMessages{Messages: []tg.MessageClass{}}, nil
		},
		historyMessages: func(_ context.Context, _ tg.Entities, msg *tg.Message, _ bool) error {
			seen = append(seen, msg.ID)
			return nil
		},
	}
	if err := c.syncSource(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	if calls < 2 || store.saves[0].offset != 8 || !store.saves[len(store.saves)-1].complete {
		t.Fatalf("service-only page handling calls=%d saves=%+v", calls, store.saves)
	}
	if len(seen) != 0 {
		t.Fatalf("service messages reached the marketplace handler: %v", seen)
	}
}

func TestHistorySyncFailurePreservesCursor(t *testing.T) {
	store := newFakeHistoryStore()
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	history := &fakeHistory{total: 100, failAt: map[int]error{1: errors.New("registry unavailable")}}
	var seen []int
	c := newSyncCollector(store, history, &seen)
	if err := c.syncSource(context.Background(), source); err == nil {
		t.Fatal("storage failure was reported as a successful scan")
	}
	if len(store.saves) != 0 || store.scans[source.ID] != (postgres.HistoryScan{}) {
		t.Fatalf("failed scan advanced the cursor: %+v", store.saves)
	}
}

func TestHistorySyncHandlerFailureDoesNotCommitPage(t *testing.T) {
	store := newFakeHistoryStore()
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	history := &fakeHistory{total: 100}
	var seen []int
	fail := true
	c := &Collector{
		cfg:         &config.Config{TelegramBackfillLimit: 50},
		historyScan: store,
		historyFn:   history.get,
		historyMessages: func(_ context.Context, _ tg.Entities, msg *tg.Message, _ bool) error {
			if fail && msg.ID == 60 {
				return errors.New("durable write unavailable")
			}
			seen = append(seen, msg.ID)
			return nil
		},
	}
	if err := c.syncSource(context.Background(), source); err == nil {
		t.Fatal("mid-page handler failure was acknowledged")
	}
	if len(store.saves) != 0 {
		t.Fatalf("failed page committed a cursor: %+v", store.saves)
	}
	// The page is replayed from its start; idempotent storage absorbs duplicates
	// while no message beyond the failed page is acknowledged.
	fail = false
	seen = nil
	runSync(t, c, source, 20)
	assertCovered(t, seen, 100)
}

func TestHistorySyncRetriesFloodWait(t *testing.T) {
	store := newFakeHistoryStore()
	source := &domain.TelegramSource{ID: uuid.New(), TelegramPeerID: 42}
	history := &fakeHistory{total: 3, failAt: map[int]error{1: tgerr.New(420, "FLOOD_WAIT_1")}}
	var seen []int
	c := newSyncCollector(store, history, &seen)
	start := time.Now()
	if err := c.syncSource(context.Background(), source); err != nil {
		t.Fatal(err)
	}
	if history.calls < 2 {
		t.Fatalf("flood wait was not retried: %d call(s)", history.calls)
	}
	if time.Since(start) < time.Second {
		t.Fatal("flood wait was not honored")
	}
	assertCovered(t, seen, 3)
}

func itoa(v int) string {
	if v == 0 {
		return "0"
	}
	var buf [8]byte
	i := len(buf)
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	return string(buf[i:])
}
