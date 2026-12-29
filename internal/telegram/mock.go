package telegram

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/perso/perso-mind/internal/domain"
)

type MockClient struct {
	handler       MessageHandler
	connected     bool
	sentMsgs      []SentRecord
	nextMessageID int64
	// sendStarted and sendRelease let race tests hold the fake transport at
	// the exact boundary between claim and send without touching production
	// delivery code.
	sendStarted chan struct{}
	sendRelease chan struct{}
	// sendErr makes the fake transport fail like a provider refusal without
	// touching production delivery code.
	sendErr error
	// syntheticDelegate is audit-only test infrastructure that records durable
	// fake-transport effects and injects process/response boundaries.
	syntheticDelegate mockTransportDelegate
	mu                sync.RWMutex
}

type mockTransportDelegate interface {
	SendAction(ctx context.Context, client *MockClient, actionID string, peerID int64, text string) (int64, error)
}

type SentRecord struct {
	PeerID            int64
	Text              string
	SentAt            time.Time
	TelegramMessageID int64
}

func NewMockClient() *MockClient {
	return &MockClient{
		connected: false,
		sentMsgs:  make([]SentRecord, 0),
	}
}

func (m *MockClient) Start(ctx context.Context) error {
	m.mu.Lock()
	m.connected = true
	m.mu.Unlock()
	slog.Info("mock telegram client started")
	return nil
}

func (m *MockClient) Stop() error {
	m.mu.Lock()
	m.connected = false
	m.mu.Unlock()
	slog.Info("mock telegram client stopped")
	return nil
}

func (m *MockClient) SetMessageHandler(handler MessageHandler) {
	m.mu.Lock()
	m.handler = handler
	m.mu.Unlock()
}

func (m *MockClient) SendMessage(ctx context.Context, peerID int64, text string) error {
	_, err := m.SendMessageWithID(ctx, peerID, text)
	return err
}

// SetSendBlocker installs a one-shot gate around the fake send. started is
// closed when the transport has been entered; the call proceeds after release
// is closed or the context is cancelled.
func (m *MockClient) SetSendBlocker(started, release chan struct{}) {
	m.mu.Lock()
	m.sendStarted = started
	m.sendRelease = release
	m.mu.Unlock()
}

// SetSendError installs a synthetic transport failure. A nil error restores
// normal fake delivery.
func (m *MockClient) SetSendError(err error) {
	m.mu.Lock()
	m.sendErr = err
	m.mu.Unlock()
}

// SendMessageWithID returns a synthetic Telegram message ID so the fake
// transport exercises the same prompt-correlation path as MTProto.
func (m *MockClient) SendMessageWithID(ctx context.Context, peerID int64, text string) (int64, error) {
	return m.SendActionMessageWithID(ctx, "", peerID, text)
}

// SendActionMessageWithID passes the stable logical outbound action identity to
// the optional audit transport delegate. Normal mock/demo behavior is unchanged.
func (m *MockClient) SendActionMessageWithID(ctx context.Context, actionID string, peerID int64, text string) (int64, error) {
	m.mu.RLock()
	delegate := m.syntheticDelegate
	m.mu.RUnlock()
	if delegate != nil {
		return delegate.SendAction(ctx, m, actionID, peerID, text)
	}
	return m.baseSendMessage(ctx, peerID, text)
}

func (m *MockClient) baseSendMessage(ctx context.Context, peerID int64, text string) (int64, error) {
	m.mu.Lock()
	started, release := m.sendStarted, m.sendRelease
	m.mu.Unlock()
	if started != nil {
		close(started)
	}
	if release != nil {
		select {
		case <-release:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.sendErr != nil {
		return 0, m.sendErr
	}
	m.nextMessageID++
	id := m.nextMessageID
	m.sentMsgs = append(m.sentMsgs, SentRecord{
		PeerID:            peerID,
		Text:              text,
		SentAt:            time.Now(),
		TelegramMessageID: id,
	})
	slog.Info("mock telegram message sent", "peer_id", peerID, "telegram_message_id", id)
	return id, nil
}

func (m *MockClient) GetChat(ctx context.Context, chatID int64) (*ChatInfo, error) {
	return &ChatInfo{
		ID:       chatID,
		Title:    fmt.Sprintf("Mock Chat %d", chatID),
		Username: "mock_marketplace",
		Type:     "channel",
	}, nil
}

func (m *MockClient) IsConnected() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.connected
}

// InjectMessage simulates receiving an incoming Telegram message
func (m *MockClient) InjectMessage(ctx context.Context, msg *domain.TelegramMessage) error {
	m.mu.RLock()
	h := m.handler
	m.mu.RUnlock()

	if h != nil {
		return h(ctx, msg)
	}
	return nil
}

func (m *MockClient) GetSentMessages() []SentRecord {
	m.mu.RLock()
	defer m.mu.RUnlock()
	copied := make([]SentRecord, len(m.sentMsgs))
	copy(copied, m.sentMsgs)
	return copied
}
