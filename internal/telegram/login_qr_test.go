package telegram

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/config"
)

func TestNormalizePhoneNumber(t *testing.T) {
	tests := []struct {
		input string
		want  string
	}{
		{input: "+989123456789", want: "989123456789"},
		{input: "00989123456789", want: "989123456789"},
		{input: "989123456789", want: "989123456789"},
		{input: "+98 912 345 6789", want: "989123456789"},
		{input: "+1 (555) 012-3456", want: "15550123456"},
		{input: "0015550123456", want: "15550123456"},
		{input: "", want: ""},
		{input: "   ", want: ""},
		{input: "+", want: ""},
		{input: "00", want: ""},
		{input: "++--()", want: ""},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			got := NormalizePhoneNumber(tc.input)
			if got != tc.want {
				t.Errorf("NormalizePhoneNumber(%q) = %q, want %q", tc.input, got, tc.want)
			}
		})
	}
}

func TestTerminalQRRendering(t *testing.T) {
	rawToken := []byte("super-secret-login-token-bytes")
	token := qrlogin.NewToken(rawToken, int(time.Now().Add(60*time.Second).Unix()))

	var buf bytes.Buffer
	err := renderTerminalQR(&buf, token)
	if err != nil {
		t.Fatalf("renderTerminalQR failed: %v", err)
	}

	output := buf.String()
	if len(output) == 0 {
		t.Fatal("expected non-empty rendered QR output")
	}

	// Verify required ANSI codes and Unicode half-block are present
	if !strings.Contains(output, "\033[40m") {
		t.Error("missing black ANSI background in QR output")
	}
	if !strings.Contains(output, "\033[47m") {
		t.Error("missing white ANSI background in QR output")
	}
	if !strings.Contains(output, "▀") {
		t.Error("missing Unicode half-block in QR output")
	}

	// Verify secrets are NOT leaked in plain text
	if strings.Contains(output, string(rawToken)) {
		t.Error("raw token was leaked in QR terminal output")
	}
	if strings.Contains(output, "tg://login") {
		t.Error("login URL was leaked in QR terminal output")
	}

	// Verify quiet zone on first and last line
	lines := strings.Split(strings.TrimSuffix(output, "\n"), "\n")
	if len(lines) < 15 {
		t.Errorf("expected at least 15 lines of QR output, got %d", len(lines))
	}
	// First line is top quiet zone: should only contain white spaces
	if strings.Contains(lines[0], "\033[40m") || strings.Contains(lines[0], "▀") {
		t.Error("top quiet zone line contains dark modules")
	}
}

func TestPrompt2FAPassword(t *testing.T) {
	input := "my-secret-2fa-password\n"
	in := strings.NewReader(input)
	var out bytes.Buffer

	got, err := prompt2FAPassword(in, &out)
	if err != nil {
		t.Fatalf("prompt2FAPassword failed: %v", err)
	}
	if got != "my-secret-2fa-password" {
		t.Errorf("got password %q, want %q", got, "my-secret-2fa-password")
	}
	if !strings.Contains(out.String(), "Telegram 2FA password: ") {
		t.Errorf("prompt missing in output: %q", out.String())
	}
}

func TestLoginQR_Validation(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_val_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	ctx := context.Background()

	// Missing AppID
	cfg := &config.Config{
		TelegramAppID:             0,
		TelegramAppHash:           "hash",
		TelegramSessionStorageKey: "secret-key",
		TelegramSessionDir:        tempDir,
	}
	if err := loginQRWithIO(ctx, cfg, nil, &bytes.Buffer{}, nil); err == nil {
		t.Error("expected error for missing AppID, got nil")
	}

	// Missing AppHash
	cfg.TelegramAppID = 12345
	cfg.TelegramAppHash = ""
	if err := loginQRWithIO(ctx, cfg, nil, &bytes.Buffer{}, nil); err == nil {
		t.Error("expected error for missing AppHash, got nil")
	}

	// Missing StorageKey
	cfg.TelegramAppHash = "hash"
	cfg.TelegramSessionStorageKey = ""
	if err := loginQRWithIO(ctx, cfg, nil, &bytes.Buffer{}, nil); err == nil {
		t.Error("expected error for missing StorageKey, got nil")
	}
}

func TestLoginQR_LockConflict(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_lock_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	storage, err := NewEncryptedSessionStorage(tempDir, "perso_session.dat", secretKey)
	if err != nil {
		t.Fatal(err)
	}
	if err := storage.LockSession(); err != nil {
		t.Fatal(err)
	}
	defer storage.UnlockSession()

	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	err = loginQRWithIO(context.Background(), cfg, nil, &bytes.Buffer{}, nil)
	if err == nil {
		t.Fatal("expected lock conflict error, got nil")
	}
	if !strings.Contains(err.Error(), "already locked") {
		t.Errorf("expected 'already locked' in error, got: %v", err)
	}
}

type fakeAuthClient struct {
	statusFunc func(ctx context.Context) (*auth.Status, error)
	selfFunc   func(ctx context.Context) (*tg.User, error)
	qrAuthFunc func(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error)
}

func (f *fakeAuthClient) AuthStatus(ctx context.Context) (*auth.Status, error) {
	if f.statusFunc != nil {
		return f.statusFunc(ctx)
	}
	return &auth.Status{Authorized: false}, nil
}

func (f *fakeAuthClient) Self(ctx context.Context) (*tg.User, error) {
	if f.selfFunc != nil {
		return f.selfFunc(ctx)
	}
	return nil, nil
}

func (f *fakeAuthClient) RunQRAuth(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error) {
	if f.qrAuthFunc != nil {
		return f.qrAuthFunc(ctx, show, password)
	}
	return nil, nil
}

func fakeRunner(client qrAuthClient) clientRunnerFunc {
	return func(
		ctx context.Context,
		cfg *config.Config,
		storage *EncryptedSessionStorage,
		in io.Reader,
		out io.Writer,
		action func(runCtx context.Context, authClient qrAuthClient) error,
	) error {
		return action(ctx, client)
	}
}

func TestLoginQR_AlreadyAuthorized_Match(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_already_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramPhoneNumber:       "+989123456789",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	fake := &fakeAuthClient{
		statusFunc: func(ctx context.Context) (*auth.Status, error) {
			return &auth.Status{
				Authorized: true,
				User:       &tg.User{Phone: "989123456789"},
			}, nil
		},
	}

	var out bytes.Buffer
	err = loginQRWithIO(context.Background(), cfg, nil, &out, fakeRunner(fake))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out.String(), "already authorized") {
		t.Errorf("expected 'already authorized' message, got: %q", out.String())
	}
}

func TestLoginQR_AlreadyAuthorized_Mismatch(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_already_mismatch_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramPhoneNumber:       "+989123456789",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	fake := &fakeAuthClient{
		statusFunc: func(ctx context.Context) (*auth.Status, error) {
			return &auth.Status{
				Authorized: true,
				User:       &tg.User{Phone: "989999999999"},
			}, nil
		},
	}

	var out bytes.Buffer
	err = loginQRWithIO(context.Background(), cfg, nil, &out, fakeRunner(fake))
	if err == nil {
		t.Fatal("expected error for already-authorized account mismatch, got nil")
	}
	if !errors.Is(err, ErrAccountMismatch) {
		t.Errorf("expected ErrAccountMismatch, got: %v", err)
	}
}

func TestLoginQR_Success(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_success_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramPhoneNumber:       "+989123456789",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	showCalled := false
	fake := &fakeAuthClient{
		statusFunc: func(ctx context.Context) (*auth.Status, error) {
			return &auth.Status{Authorized: false}, nil
		},
		qrAuthFunc: func(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error) {
			showCalled = true
			token := qrlogin.NewToken([]byte("token1"), int(time.Now().Add(60*time.Second).Unix()))
			if err := show(ctx, token); err != nil {
				return nil, err
			}
			return &tg.AuthAuthorization{
				User: &tg.User{Phone: "989123456789"},
			}, nil
		},
	}

	var out bytes.Buffer
	err = loginQRWithIO(context.Background(), cfg, nil, &out, fakeRunner(fake))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !showCalled {
		t.Error("show callback was not called")
	}
	if !strings.Contains(out.String(), "Link Desktop Device") {
		t.Error("missing scanning instruction in output")
	}
	if !strings.Contains(out.String(), "Telegram QR login successful") {
		t.Error("missing success message in output")
	}
}

func TestLoginQR_RenewalNotice(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_renewal_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramPhoneNumber:       "+989123456789",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	fake := &fakeAuthClient{
		statusFunc: func(ctx context.Context) (*auth.Status, error) {
			return &auth.Status{Authorized: false}, nil
		},
		qrAuthFunc: func(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error) {
			token1 := qrlogin.NewToken([]byte("token1"), int(time.Now().Add(60*time.Second).Unix()))
			if err := show(ctx, token1); err != nil {
				return nil, err
			}
			// Simulate expiration and renewal
			token2 := qrlogin.NewToken([]byte("token2"), int(time.Now().Add(60*time.Second).Unix()))
			if err := show(ctx, token2); err != nil {
				return nil, err
			}
			return &tg.AuthAuthorization{
				User: &tg.User{Phone: "989123456789"},
			}, nil
		},
	}

	var out bytes.Buffer
	err = loginQRWithIO(context.Background(), cfg, nil, &out, fakeRunner(fake))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !strings.Contains(out.String(), "QR code refreshed (previous token expired)") {
		t.Error("missing renewal notice after second token export")
	}
}

func TestLoginQR_AccountMismatch_Rollback(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_mismatch_rollback_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	sessionPath := filepath.Join(tempDir, "perso_session.dat")
	unrelatedPath := filepath.Join(tempDir, "other_file.txt")

	// Pre-create existing valid session file and unrelated file
	priorData := []byte("original-valid-session-data")
	if err := os.WriteFile(sessionPath, priorData, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(unrelatedPath, []byte("preserve-me"), 0600); err != nil {
		t.Fatal(err)
	}

	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramPhoneNumber:       "+989123456789",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	// Runner simulates gotd writing new (wrong account) data to session file
	runnerWithFileWrite := func(
		ctx context.Context,
		c *config.Config,
		storage *EncryptedSessionStorage,
		in io.Reader,
		out io.Writer,
		action func(runCtx context.Context, authClient qrAuthClient) error,
	) error {
		fake := &fakeAuthClient{
			statusFunc: func(ctx context.Context) (*auth.Status, error) {
				return &auth.Status{Authorized: false}, nil
			},
			qrAuthFunc: func(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error) {
				// Overwrite session file as gotd would during QR auth
				_ = os.WriteFile(sessionPath, []byte("wrong-account-overwritten-session"), 0600)
				return &tg.AuthAuthorization{
					User: &tg.User{Phone: "989999999999"}, // Mismatch!
				}, nil
			},
		}
		return action(ctx, fake)
	}

	var out bytes.Buffer
	err = loginQRWithIO(context.Background(), cfg, nil, &out, runnerWithFileWrite)
	if err == nil {
		t.Fatal("expected mismatch error, got nil")
	}
	if !strings.Contains(err.Error(), "does not match configured TELEGRAM_PHONE_NUMBER") {
		t.Errorf("unexpected error message: %v", err)
	}

	// Verify session file was restored to original content
	restored, err := os.ReadFile(sessionPath)
	if err != nil {
		t.Fatalf("session file missing after rollback: %v", err)
	}
	if string(restored) != string(priorData) {
		t.Errorf("session file content = %q, want %q", string(restored), string(priorData))
	}

	// Verify unrelated file was preserved
	unrelated, err := os.ReadFile(unrelatedPath)
	if err != nil {
		t.Fatalf("unrelated file was deleted! %v", err)
	}
	if string(unrelated) != "preserve-me" {
		t.Errorf("unrelated file content corrupted: %q", string(unrelated))
	}
}

func TestLoginQR_AccountMismatch_NoPriorSession_CleansUp(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_mismatch_clean_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	sessionPath := filepath.Join(tempDir, "perso_session.dat")

	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramPhoneNumber:       "+989123456789",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	// Runner simulates gotd creating session file for the first time
	runnerWithFileWrite := func(
		ctx context.Context,
		c *config.Config,
		storage *EncryptedSessionStorage,
		in io.Reader,
		out io.Writer,
		action func(runCtx context.Context, authClient qrAuthClient) error,
	) error {
		fake := &fakeAuthClient{
			statusFunc: func(ctx context.Context) (*auth.Status, error) {
				return &auth.Status{Authorized: false}, nil
			},
			qrAuthFunc: func(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error) {
				_ = os.WriteFile(sessionPath, []byte("wrong-account-session-file"), 0600)
				return &tg.AuthAuthorization{
					User: &tg.User{Phone: "989999999999"}, // Mismatch!
				}, nil
			},
		}
		return action(ctx, fake)
	}

	var out bytes.Buffer
	err = loginQRWithIO(context.Background(), cfg, nil, &out, runnerWithFileWrite)
	if err == nil {
		t.Fatal("expected mismatch error, got nil")
	}

	// Verify session file was removed so gateway won't silently use wrong account
	if _, err := os.Stat(sessionPath); !os.IsNotExist(err) {
		t.Errorf("expected session file to be removed on mismatch when no prior session existed, but it exists: %v", err)
	}
}

func TestLoginQR_Cancellation(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "login_qr_cancel_test")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(tempDir)

	secretKey := "test-secret-key-32-bytes-long!"
	cfg := &config.Config{
		TelegramAppID:             12345,
		TelegramAppHash:           "app-hash",
		TelegramSessionStorageKey: secretKey,
		TelegramSessionDir:        tempDir,
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Cancel before running

	fake := &fakeAuthClient{
		statusFunc: func(ctx context.Context) (*auth.Status, error) {
			return nil, ctx.Err()
		},
	}

	err = loginQRWithIO(ctx, cfg, nil, &bytes.Buffer{}, fakeRunner(fake))
	if err == nil {
		t.Fatal("expected context canceled error, got nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("expected context.Canceled, got: %v", err)
	}
}
