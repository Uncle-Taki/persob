package identity

import (
	"golang.org/x/crypto/bcrypt"
	"strings"
	"testing"
)

func TestPasswordCharacterLimitsAndVerification(t *testing.T) {
	for _, character := range []string{"a", "ا", "🔑"} {
		for _, count := range []int{7, 8, 64, 65} {
			password := strings.Repeat(character, count)
			encoded, err := hashPassword(password)
			valid := count >= 8 && count <= 64
			if !valid {
				if err == nil {
					t.Fatalf("accepted %d characters", count)
				}
				continue
			}
			if err != nil {
				t.Fatal(err)
			}
			if !passwordMatches(encoded, password) {
				t.Fatalf("verification failed for %d %q characters", count, character)
			}
			if passwordMatches(encoded, password+"x") {
				t.Fatal("accepted incorrect password")
			}
		}
	}
	if _, err := hashPassword(string([]byte{0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8})); err == nil {
		t.Fatal("accepted invalid UTF-8")
	}
}

func TestLegacyBcryptPasswordsRemainValid(t *testing.T) {
	for _, password := range []string{strings.Repeat("a", 72), strings.Repeat("ا", 36)} {
		encoded, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.MinCost)
		if err != nil {
			t.Fatal(err)
		}
		if !passwordMatches(string(encoded), password) {
			t.Fatal("legacy password rejected")
		}
		if passwordMatches(string(encoded), password+"x") {
			t.Fatal("accepted incorrect legacy password")
		}
	}
}
