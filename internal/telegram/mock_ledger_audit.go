//go:build audit

package telegram

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"time"
)

// Synthetic transport fault modes used by audit child-process crash tests.
const (
	SyntheticFaultNormal               = "normal"
	SyntheticFaultStartedNotAccepted   = "started_not_accepted"
	SyntheticFaultAcceptedLostResponse = "accepted_lost_response"
	SyntheticFaultBlockBeforeRequest   = "block_before_request"
	SyntheticFaultBlockAfterRequest    = "block_after_request"
	SyntheticFaultBlockAfterAccepted   = "block_after_accepted"
	SyntheticFaultBlockAfterResponse   = "block_after_response"
)

// SyntheticTransportConfig configures the durable fake transport ledger and
// deterministic process barriers. It exists only in audit builds; production
// Telegram transport is never touched.
type SyntheticTransportConfig struct {
	LedgerPath  string
	Fault       string
	SignalPath  string
	BarrierPath string
}

type syntheticLedgerEntry struct {
	State     string `json:"state"`
	ActionID  string `json:"action_id,omitempty"`
	PeerID    int64  `json:"peer_id,omitempty"`
	Text      string `json:"text,omitempty"`
	MessageID int64  `json:"message_id,omitempty"`
	Error     string `json:"error,omitempty"`
	PID       int    `json:"pid"`
	Timestamp string `json:"timestamp"`
}

type syntheticSignalEntry struct {
	Event    string `json:"event"`
	ActionID string `json:"action_id"`
	PID      int    `json:"pid"`
}

type ledgerMockTransport struct {
	cfg SyntheticTransportConfig
}

func (t *ledgerMockTransport) SendAction(ctx context.Context, m *MockClient, actionID string, peerID int64, text string) (int64, error) {
	fault := t.cfg.Fault
	if fault == "" {
		fault = SyntheticFaultNormal
	}
	if fault == SyntheticFaultBlockBeforeRequest {
		if err := t.signal("before_request", actionID); err != nil {
			return 0, err
		}
		if err := t.waitBarrier(ctx); err != nil {
			return 0, err
		}
	}
	if err := t.append(syntheticLedgerEntry{State: "request_started", ActionID: actionID, PeerID: peerID, Text: text, PID: os.Getpid()}); err != nil {
		return 0, err
	}
	if fault == SyntheticFaultBlockAfterRequest {
		if err := t.signal("after_request", actionID); err != nil {
			return 0, err
		}
		if err := t.waitBarrier(ctx); err != nil {
			return 0, err
		}
	}
	if fault == SyntheticFaultStartedNotAccepted {
		err := errors.New("synthetic transport did not accept request")
		_ = t.append(syntheticLedgerEntry{State: "not_accepted", ActionID: actionID, Error: err.Error(), PID: os.Getpid()})
		return 0, err
	}
	id, err := m.baseSendMessage(ctx, peerID, text)
	if err != nil {
		_ = t.append(syntheticLedgerEntry{State: "not_accepted", ActionID: actionID, Error: err.Error(), PID: os.Getpid()})
		return 0, err
	}
	if err := t.append(syntheticLedgerEntry{State: "accepted", ActionID: actionID, PeerID: peerID, MessageID: id, PID: os.Getpid()}); err != nil {
		return 0, err
	}
	switch fault {
	case SyntheticFaultAcceptedLostResponse:
		err := errors.New("synthetic transport response lost after acceptance")
		_ = t.append(syntheticLedgerEntry{State: "response_lost", ActionID: actionID, MessageID: id, Error: err.Error(), PID: os.Getpid()})
		return 0, err
	case SyntheticFaultBlockAfterAccepted:
		if err := t.signal("after_accepted", actionID); err != nil {
			return 0, err
		}
		if err := t.waitBarrier(ctx); err != nil {
			return 0, err
		}
	case SyntheticFaultBlockAfterResponse:
		if err := t.append(syntheticLedgerEntry{State: "response_returned", ActionID: actionID, MessageID: id, PID: os.Getpid()}); err != nil {
			return 0, err
		}
		if err := t.signal("after_response", actionID); err != nil {
			return 0, err
		}
		if err := t.waitBarrier(ctx); err != nil {
			return 0, err
		}
		return id, nil
	}
	if err := t.append(syntheticLedgerEntry{State: "response_returned", ActionID: actionID, MessageID: id, PID: os.Getpid()}); err != nil {
		return 0, err
	}
	return id, nil
}

func (t *ledgerMockTransport) append(entry syntheticLedgerEntry) error {
	if t.cfg.LedgerPath == "" {
		return fmt.Errorf("synthetic ledger path is empty")
	}
	entry.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
	raw, err := json.Marshal(entry)
	if err != nil {
		return err
	}
	file, err := os.OpenFile(t.cfg.LedgerPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err = file.Write(append(raw, '\n')); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func (t *ledgerMockTransport) signal(event, actionID string) error {
	if t.cfg.SignalPath == "" {
		return fmt.Errorf("synthetic signal path is empty")
	}
	raw, err := json.Marshal(syntheticSignalEntry{Event: event, ActionID: actionID, PID: os.Getpid()})
	if err != nil {
		return err
	}
	file, err := os.OpenFile(t.cfg.SignalPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	if _, err = file.Write(append(raw, '\n')); err != nil {
		_ = file.Close()
		return err
	}
	if err = file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func (t *ledgerMockTransport) waitBarrier(ctx context.Context) error {
	if t.cfg.BarrierPath == "" {
		return fmt.Errorf("synthetic barrier path is empty")
	}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		if _, err := os.Stat(t.cfg.BarrierPath); err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

func (m *MockClient) configureSyntheticTransport(cfg SyntheticTransportConfig) error {
	if cfg.LedgerPath == "" {
		return fmt.Errorf("synthetic ledger path is required")
	}
	switch cfg.Fault {
	case "", SyntheticFaultNormal, SyntheticFaultStartedNotAccepted, SyntheticFaultAcceptedLostResponse,
		SyntheticFaultBlockBeforeRequest, SyntheticFaultBlockAfterRequest,
		SyntheticFaultBlockAfterAccepted, SyntheticFaultBlockAfterResponse:
	default:
		return fmt.Errorf("unsupported synthetic transport fault %q", cfg.Fault)
	}
	m.mu.Lock()
	m.syntheticDelegate = &ledgerMockTransport{cfg: cfg}
	m.mu.Unlock()
	return nil
}
