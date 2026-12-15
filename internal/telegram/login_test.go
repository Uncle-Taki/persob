package telegram

import (
	"bytes"
	"strings"
	"testing"

	"github.com/gotd/td/tg"
)

func TestPrintCodeDelivery(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method tg.AuthSentCodeTypeClass
		want   string
	}{
		{"app", &tg.AuthSentCodeTypeApp{}, "verified Telegram service chat"},
		{"sms", &tg.AuthSentCodeTypeSMS{}, "Check SMS"},
		{"email", &tg.AuthSentCodeTypeEmailCode{EmailPattern: "private@example.com"}, "Check the login email"},
		{"unsupported", &tg.AuthSentCodeTypeFragmentSMS{URL: "https://private.example/secret"}, "may not support"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sent := &tg.AuthSentCode{Type: tc.method, PhoneCodeHash: "private-code-hash"}
			sent.SetTimeout(60)
			sent.SetNextType(&tg.AuthCodeTypeSMS{})
			var output bytes.Buffer
			printCodeDelivery(&output, sent)
			for _, want := range []string{tc.want, "60 seconds", "auth.codeTypeSms", "does not automatically resend"} {
				if !strings.Contains(output.String(), want) {
					t.Errorf("missing %q in %q", want, output.String())
				}
			}
			for _, secret := range []string{"private-code-hash", "private@example.com", "https://private.example/secret"} {
				if strings.Contains(output.String(), secret) {
					t.Error("delivery output leaked private response fields")
				}
			}
		})
	}
}
