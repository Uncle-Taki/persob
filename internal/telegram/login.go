package telegram

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/gotd/td/telegram"
	"github.com/gotd/td/telegram/auth"
	"github.com/gotd/td/tg"
	"github.com/perso/perso-mind/internal/config"
	"golang.org/x/term"
)

type terminalLogin struct {
	phone  string
	reader *bufio.Reader
}

func (t terminalLogin) Phone(context.Context) (string, error) { return t.phone, nil }
func (t terminalLogin) Code(_ context.Context, sent *tg.AuthSentCode) (string, error) {
	printCodeDelivery(os.Stderr, sent)
	fmt.Fprint(os.Stderr, "Telegram sign-in code: ")
	text, err := t.reader.ReadString('\n')
	return strings.TrimSpace(text), err
}

// Print only delivery metadata: never format the full response, which contains
// a code hash and may contain an email address or a private delivery URL.
func printCodeDelivery(w io.Writer, sent *tg.AuthSentCode) {
	if sent == nil || sent.Type == nil {
		fmt.Fprintln(w, "Telegram did not report a code delivery method.")
		return
	}
	fmt.Fprintf(w, "Telegram reported code delivery method: %s\n", sent.Type.TypeName())
	switch sent.Type.(type) {
	case *tg.AuthSentCodeTypeApp:
		fmt.Fprintln(w, "Check the verified Telegram service chat on your other logged-in devices for this account.")
	case *tg.AuthSentCodeTypeSMS, *tg.AuthSentCodeTypeSMSWord, *tg.AuthSentCodeTypeSMSPhrase:
		fmt.Fprintln(w, "Check SMS messages on the phone number configured for this account.")
	case *tg.AuthSentCodeTypeEmailCode:
		fmt.Fprintln(w, "Check the login email configured for this Telegram account, including spam.")
	case *tg.AuthSentCodeTypeCall, *tg.AuthSentCodeTypeFlashCall, *tg.AuthSentCodeTypeMissedCall:
		fmt.Fprintln(w, "Telegram selected phone-call verification.")
	default:
		fmt.Fprintln(w, "This terminal login may not support the selected delivery method; do not enter an unrelated code.")
	}
	if timeout, ok := sent.GetTimeout(); ok {
		fmt.Fprintf(w, "Telegram retry timeout: %d seconds.\n", timeout)
	}
	if next, ok := sent.GetNextType(); ok && next != nil {
		fmt.Fprintf(w, "Telegram offered next delivery method: %s\n", next.TypeName())
	}
	fmt.Fprintln(w, "This command does not automatically resend codes. Keep this attempt open while checking for delivery.")
}
func (t terminalLogin) Password(context.Context) (string, error) {
	fmt.Fprint(os.Stderr, "Telegram 2FA password: ")
	secret, err := term.ReadPassword(int(os.Stdin.Fd()))
	fmt.Fprintln(os.Stderr)
	return string(secret), err
}
func (t terminalLogin) AcceptTermsOfService(context.Context, tg.HelpTermsOfService) error {
	return fmt.Errorf("create the Telegram account in the official app first")
}
func (t terminalLogin) SignUp(context.Context) (auth.UserInfo, error) {
	return auth.UserInfo{}, fmt.Errorf("account sign-up is not supported")
}

// Login owns the same exclusive session lock as the gateway. Stop the gateway
// first; phone codes and passwords are never stored in configuration or logs.
func Login(ctx context.Context, cfg *config.Config) error {
	if cfg.TelegramAppID <= 0 || cfg.TelegramAppHash == "" || cfg.TelegramPhoneNumber == "" {
		return fmt.Errorf("Telegram app ID, app hash and phone number are required")
	}
	storage, err := NewEncryptedSessionStorage(cfg.TelegramSessionDir, "perso_session.dat", cfg.TelegramSessionStorageKey)
	if err != nil {
		return err
	}
	if err = storage.LockSession(); err != nil {
		return err
	}
	defer storage.UnlockSession()
	resolver, err := telegramProxyResolver(cfg.TelegramProxyURL)
	if err != nil {
		return err
	}
	client := telegram.NewClient(cfg.TelegramAppID, cfg.TelegramAppHash, telegram.Options{SessionStorage: storage, Resolver: resolver})
	return client.Run(ctx, func(ctx context.Context) error {
		return client.Auth().IfNecessary(ctx, auth.NewFlow(terminalLogin{phone: cfg.TelegramPhoneNumber, reader: bufio.NewReader(os.Stdin)}, auth.SendCodeOptions{}))
	})
}
