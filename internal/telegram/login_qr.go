package telegram

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/telegram/auth/qrlogin"
	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/config"
	"golang.org/x/term"
	"rsc.io/qr"
)

var (
	// ErrAccountMismatch indicates the authorized Telegram account does not match
	// the configured TELEGRAM_PHONE_NUMBER.
	ErrAccountMismatch = errors.New("authorized Telegram account does not match configured TELEGRAM_PHONE_NUMBER")
)

// NormalizePhoneNumber normalizes an international phone number for safe comparison.
// It extracts all ASCII digits and strips any leading international call prefix "00".
func NormalizePhoneNumber(phone string) string {
	var b strings.Builder
	for _, r := range phone {
		if r >= '0' && r <= '9' {
			b.WriteRune(r)
		}
	}
	s := b.String()
	s = strings.TrimPrefix(s, "00")
	return s
}

func getUserPhone(user tg.UserClass) string {
	if user == nil {
		return ""
	}
	if u, ok := user.(*tg.User); ok {
		return u.Phone
	}
	return ""
}

func prompt2FAPassword(in io.Reader, out io.Writer) (string, error) {
	fmt.Fprint(out, "Telegram 2FA password: ")
	if f, ok := in.(*os.File); ok && term.IsTerminal(int(f.Fd())) {
		secret, err := term.ReadPassword(int(f.Fd()))
		fmt.Fprintln(out)
		return string(secret), err
	}

	reader := bufio.NewReader(in)
	line, err := reader.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	fmt.Fprintln(out)
	return strings.TrimSpace(line), nil
}

// renderTerminalQR renders a Telegram login token URL as a scannable QR code
// directly to the specified terminal writer using Unicode half-blocks and ANSI colors.
// The raw token and login URL are never printed to output or logs.
func renderTerminalQR(w io.Writer, token qrlogin.Token) error {
	code, err := qr.Encode(token.URL(), qr.M)
	if err != nil {
		return fmt.Errorf("encode QR code: %w", err)
	}
	renderTerminalCode(w, code, 4)
	return nil
}

func renderTerminalCode(w io.Writer, code *qr.Code, quietZone int) {
	if quietZone < 1 {
		quietZone = 2
	}
	minX := -quietZone
	maxX := code.Size + quietZone
	minY := -quietZone
	maxY := code.Size + quietZone

	if (maxY-minY)%2 != 0 {
		maxY++
	}

	for y := minY; y < maxY; y += 2 {
		for x := minX; x < maxX; x++ {
			top := code.Black(x, y)
			bottom := code.Black(x, y+1)
			switch {
			case top && bottom:
				fmt.Fprint(w, "\033[40m \033[0m")
			case !top && !bottom:
				fmt.Fprint(w, "\033[47m \033[0m")
			case top && !bottom:
				fmt.Fprint(w, "\033[30;47m▀\033[0m")
			case !top && bottom:
				fmt.Fprint(w, "\033[37;40m▀\033[0m")
			}
		}
		fmt.Fprintln(w)
	}
}

// qrAuthClient decouples QR authorization operations for unit testing.
type qrAuthClient interface {
	AuthStatus(ctx context.Context) (*auth.Status, error)
	Self(ctx context.Context) (*tg.User, error)
	RunQRAuth(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error)
}

type realQRAuthClient struct {
	client   *telegram.Client
	appID    int
	appHash  string
	loggedIn qrlogin.LoggedIn
}

func (r *realQRAuthClient) AuthStatus(ctx context.Context) (*auth.Status, error) {
	return r.client.Auth().Status(ctx)
}

func (r *realQRAuthClient) Self(ctx context.Context) (*tg.User, error) {
	return r.client.Self(ctx)
}

func (r *realQRAuthClient) RunQRAuth(ctx context.Context, show func(ctx context.Context, token qrlogin.Token) error, password func(ctx context.Context) (string, error)) (*tg.AuthAuthorization, error) {
	qr := qrlogin.NewQR(r.client.API(), r.appID, r.appHash, qrlogin.Options{
		Migrate:  r.client.MigrateTo,
		Password: password,
	})
	return qr.Auth(ctx, r.loggedIn, show)
}

type clientRunnerFunc func(
	ctx context.Context,
	cfg *config.Config,
	storage *EncryptedSessionStorage,
	in io.Reader,
	out io.Writer,
	action func(runCtx context.Context, authClient qrAuthClient) error,
) error

func defaultClientRunner(
	ctx context.Context,
	cfg *config.Config,
	storage *EncryptedSessionStorage,
	in io.Reader,
	out io.Writer,
	action func(runCtx context.Context, authClient qrAuthClient) error,
) error {
	dispatcher := tg.NewUpdateDispatcher()
	loggedIn := qrlogin.OnLoginToken(dispatcher)
	resolver, err := telegramProxyResolver(cfg.TelegramProxyURL)
	if err != nil {
		return err
	}
	client := telegram.NewClient(cfg.TelegramAppID, cfg.TelegramAppHash, telegram.Options{
		Resolver:       resolver,
		SessionStorage: storage,
		UpdateHandler:  dispatcher,
	})
	return client.Run(ctx, func(runCtx context.Context) error {
		authClient := &realQRAuthClient{
			client:   client,
			appID:    cfg.TelegramAppID,
			appHash:  cfg.TelegramAppHash,
			loggedIn: loggedIn,
		}
		return action(runCtx, authClient)
	})
}

// LoginQR executes interactive Telegram QR code login.
// It acquires the same exclusive session lock as the gateway and phone-code login.
func LoginQR(ctx context.Context, cfg *config.Config) error {
	return loginQRWithIO(ctx, cfg, os.Stdin, os.Stderr, nil)
}

func loginQRWithIO(
	ctx context.Context,
	cfg *config.Config,
	in io.Reader,
	out io.Writer,
	runner clientRunnerFunc,
) error {
	if cfg.TelegramAppID <= 0 || cfg.TelegramAppHash == "" {
		return fmt.Errorf("Telegram app ID and app hash are required")
	}
	if cfg.TelegramSessionStorageKey == "" {
		return fmt.Errorf("Telegram session storage key is required")
	}

	sessionDir := cfg.TelegramSessionDir
	if sessionDir == "" {
		sessionDir = "./sessions"
	}

	storage, err := NewEncryptedSessionStorage(sessionDir, "perso_session.dat", cfg.TelegramSessionStorageKey)
	if err != nil {
		return fmt.Errorf("init session storage: %w", err)
	}

	if err = storage.LockSession(); err != nil {
		return err
	}
	defer storage.UnlockSession()

	sessionPath := filepath.Join(sessionDir, "perso_session.dat")
	priorBytes, priorErr := os.ReadFile(sessionPath)
	hadPriorSession := (priorErr == nil && len(priorBytes) > 0)

	if runner == nil {
		runner = defaultClientRunner
	}

	action := func(runCtx context.Context, authClient qrAuthClient) error {
		if err := runCtx.Err(); err != nil {
			return err
		}

		// 1. Check if session is already authorized
		status, err := authClient.AuthStatus(runCtx)
		if err != nil {
			return err
		}
		if status.Authorized {
			userPhone := getUserPhone(status.User)
			if userPhone == "" {
				if self, selfErr := authClient.Self(runCtx); selfErr == nil && self != nil {
					userPhone = getUserPhone(self)
				}
			}
			if cfg.TelegramPhoneNumber != "" {
				normConfigured := NormalizePhoneNumber(cfg.TelegramPhoneNumber)
				normUser := NormalizePhoneNumber(userPhone)
				if normConfigured != "" && normUser != normConfigured {
					return fmt.Errorf("%w: existing session belongs to a different account", ErrAccountMismatch)
				}
			}
			fmt.Fprintln(out, "Existing Telegram session is already authorized.")
			return nil
		}

		// 2. Perform QR authentication flow
		showCount := 0
		authResult, err := authClient.RunQRAuth(
			runCtx,
			func(showCtx context.Context, token qrlogin.Token) error {
				showCount++
				if showCount > 1 {
					fmt.Fprintln(out)
					fmt.Fprintln(out, "--- QR code refreshed (previous token expired) ---")
				}
				fmt.Fprintln(out)
				fmt.Fprintln(out, "Scan this QR code from the intended account in the official Telegram app:")
				fmt.Fprintln(out, "Settings → Devices → Link Desktop Device")
				fmt.Fprintln(out)
				return renderTerminalQR(out, token)
			},
			func(pwCtx context.Context) (string, error) {
				return prompt2FAPassword(in, out)
			},
		)
		if err != nil {
			return err
		}

		// 3. Verify authorized account matches TELEGRAM_PHONE_NUMBER when configured
		var userPhone string
		if authResult != nil && authResult.User != nil {
			userPhone = getUserPhone(authResult.User)
		}
		if userPhone == "" {
			if self, selfErr := authClient.Self(runCtx); selfErr == nil && self != nil {
				userPhone = getUserPhone(self)
			}
		}

		if cfg.TelegramPhoneNumber != "" {
			normConfigured := NormalizePhoneNumber(cfg.TelegramPhoneNumber)
			normUser := NormalizePhoneNumber(userPhone)
			if normConfigured != "" && normUser != normConfigured {
				return fmt.Errorf("%w: authorized account phone does not match configured TELEGRAM_PHONE_NUMBER", ErrAccountMismatch)
			}
		}

		fmt.Fprintln(out, "Telegram QR login successful. Session saved.")
		return nil
	}

	runErr := runner(ctx, cfg, storage, in, out, action)
	if errors.Is(runErr, ErrAccountMismatch) {
		// Prevent gateway from using the wrong account by rolling back to prior state
		if hadPriorSession {
			_ = os.WriteFile(sessionPath, priorBytes, 0600)
		} else {
			_ = os.Remove(sessionPath)
		}
		return fmt.Errorf("%w; session was not saved for the gateway", ErrAccountMismatch)
	}
	if runErr != nil {
		if hadPriorSession {
			_ = os.WriteFile(sessionPath, priorBytes, 0600)
		} else {
			_ = os.Remove(sessionPath)
		}
		return runErr
	}

	return nil
}
