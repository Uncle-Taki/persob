package worker

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/perso/perso-mind/internal/config"
	"github.com/perso/perso-mind/internal/domain"
)

type fakeWorkspaceGate struct {
	workspaceAllowed bool
	source           *uuid.UUID
	workspaceErr     error
	sourceErr        error
	reserveAllowed   bool
	reserveErr       error
	reserveCalls     int
}

func (f *fakeWorkspaceGate) AllowWorkspaceExternalProcessing(context.Context, int64) (bool, error) {
	return f.workspaceAllowed, f.workspaceErr
}

func (f *fakeWorkspaceGate) SourceForPeer(context.Context, int64) (*uuid.UUID, error) {
	return f.source, f.sourceErr
}

func (f *fakeWorkspaceGate) ReserveLLMRequest(context.Context, int) (bool, error) {
	f.reserveCalls++
	return f.reserveAllowed, f.reserveErr
}

type fakePermissionGate struct {
	allowed           bool
	retention         int
	retentionExplicit bool
	retentionErr      error
	err               error
	calls             int
}

func (f *fakePermissionGate) Allows(context.Context, uuid.UUID, string) (bool, error) {
	f.calls++
	return f.allowed, f.err
}

func (f *fakePermissionGate) Retention(context.Context, uuid.UUID, string) (int, error) {
	if !f.retentionExplicit {
		return 30, f.retentionErr
	}
	return f.retention, f.retentionErr
}

func TestExternalProcessingGateFailsClosed(t *testing.T) {
	sourceID := uuid.New()
	thirty, ten, zero := 30, 10, 0
	cases := []struct {
		name             string
		llmEnabled       bool
		workspace        *fakeWorkspaceGate
		permission       *fakePermissionGate
		configuredRetain *int
		permissionRetain *int
		retentionErr     error
		want             bool
		wantErr          bool
		wantReserve      int
	}{
		{name: "llm disabled", llmEnabled: false, workspace: &fakeWorkspaceGate{workspaceAllowed: true}, permission: &fakePermissionGate{allowed: true}},
		{name: "workspace denied", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: false}, permission: &fakePermissionGate{allowed: true}},
		{name: "unknown source", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true}, permission: &fakePermissionGate{allowed: true}},
		{name: "missing permission register", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID}},
		{name: "revoked permission", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID}, permission: &fakePermissionGate{allowed: false}},
		{name: "missing retention approval", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID}, permission: &fakePermissionGate{allowed: true}, permissionRetain: &zero},
		{name: "persist forever configured", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID}, permission: &fakePermissionGate{allowed: true}, permissionRetain: &thirty, configuredRetain: &zero},
		{name: "configured retention exceeds approval", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID}, permission: &fakePermissionGate{allowed: true}, permissionRetain: &ten, configuredRetain: &thirty},
		{name: "retention read error", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID}, permission: &fakePermissionGate{allowed: true}, retentionErr: errors.New("permission store unavailable"), wantErr: true},
		{name: "reservation exhausted", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID, reserveAllowed: false}, permission: &fakePermissionGate{allowed: true}, wantReserve: 1},
		{name: "allowed", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID, reserveAllowed: true}, permission: &fakePermissionGate{allowed: true}, want: true, wantReserve: 1},
		{name: "allowed within approved retention", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID, reserveAllowed: true}, permission: &fakePermissionGate{allowed: true}, permissionRetain: &thirty, configuredRetain: &ten, want: true, wantReserve: 1},
		{name: "workspace error", llmEnabled: true, workspace: &fakeWorkspaceGate{workspaceErr: errors.New("db unavailable")}, permission: &fakePermissionGate{allowed: true}, wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			retentionDays := 30
			if tc.configuredRetain != nil {
				retentionDays = *tc.configuredRetain
			}
			p := &MessageProcessor{cfg: &config.Config{LLMEnabled: tc.llmEnabled, RetentionDays: retentionDays}}
			if tc.workspace != nil {
				p.sourceRepo = tc.workspace
			}
			if tc.permission != nil {
				if tc.permissionRetain != nil {
					tc.permission.retention = *tc.permissionRetain
					tc.permission.retentionExplicit = true
				}
				if tc.retentionErr != nil {
					tc.permission.retentionErr = tc.retentionErr
				}
				p.sourcePermissionRepo = tc.permission
			}
			got, err := p.externalProcessingAllowed(context.Background(), &domain.TelegramMessage{TelegramChatID: -1, MessageText: "synthetic seller text"})
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
			if got != tc.want {
				t.Fatalf("allowed = %v, want %v", got, tc.want)
			}
			if tc.workspace != nil && tc.workspace.reserveCalls != tc.wantReserve {
				t.Fatalf("reserve calls = %d, want %d", tc.workspace.reserveCalls, tc.wantReserve)
			}
			if tc.permission != nil {
				wantPermissionCalls := 0
				if tc.workspace != nil && tc.workspace.workspaceAllowed && tc.workspace.source != nil && tc.workspace.workspaceErr == nil && tc.workspace.sourceErr == nil {
					wantPermissionCalls = 1
				}
				if tc.permission.calls != wantPermissionCalls {
					t.Fatalf("permission checks = %d, want %d", tc.permission.calls, wantPermissionCalls)
				}
			}
		})
	}
}

func TestRetentionDenialDoesNotLogSellerText(t *testing.T) {
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	sourceID := uuid.New()
	approved, configured := 10, 30
	permission := &fakePermissionGate{allowed: true, retention: approved, retentionExplicit: true}
	p := &MessageProcessor{
		cfg:                  &config.Config{LLMEnabled: true, RetentionDays: configured},
		sourceRepo:           &fakeWorkspaceGate{workspaceAllowed: true, source: &sourceID, reserveAllowed: true},
		sourcePermissionRepo: permission,
	}
	const privateBody = "synthetic-private-body-marker-123"
	allowed, err := p.externalProcessingAllowed(context.Background(), &domain.TelegramMessage{TelegramChatID: -1, MessageText: privateBody})
	if err != nil || allowed {
		t.Fatalf("retention breach allowed=%v err=%v", allowed, err)
	}
	if strings.Contains(logs.String(), privateBody) {
		t.Fatalf("seller text leaked into logs: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "retention") {
		t.Fatalf("denial was not auditable: %s", logs.String())
	}
}
