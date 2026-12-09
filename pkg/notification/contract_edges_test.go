package notification_test

// Unit coverage for the smallest exported contract members the acceptance
// suites do not name directly.

import (
	"testing"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// TestCredential__Reveal_returns_the_secret verifies the credential store's
// only secret-read path returns the value it holds (KOSD-C-14).
func TestCredential__Reveal_returns_the_secret(t *testing.T) {
	got := notification.NewCredential("secret-1").Reveal()
	if got != "secret-1" {
		t.Fatalf("Reveal = %q, want secret-1", got)
	}
}

// TestRejection__Error_returns_the_user_facing_reason verifies a refusal
// renders its reason, not a code.
func TestRejection__Error_returns_the_user_facing_reason(t *testing.T) {
	got := (&notification.Rejection{Code: "Forbidden", Reason: "角色 \"guest\" 不在 KOS 角色模型中"}).Error()
	if got != "角色 \"guest\" 不在 KOS 角色模型中" {
		t.Fatalf("Error = %q", got)
	}
}
