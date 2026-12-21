// The NOTIFY-TC-4 acceptance case, migrated into the product's native unit test
// package so it counts toward coverage (NOTIFY-AC-4).
package notification_test

import (
	"context"
	"errors"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"slices"
	"testing"
	"time"
)

// TestRetry__bounded_per_attempt_and_isolated_per_channel makes both
// subscriptions share one refusing channel and shows that each subscription
// keeps its own attempt sequence, retry bound and terminal reason, while the
// other channel and a channel without a credential stay isolated
// (NOTIFY-TC-4).
func TestRetry__bounded_per_attempt_and_isolated_per_channel(t *testing.T) {
	ctx := context.Background()
	const maxRounds = 20
	const channelSecret = "whsec-tc4-delivery-secret"
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	spec := notification.ChannelSpec{Type: notification.ChannelTypeWebhook}

	sends := newSender()
	appsFailures := []error{
		errors.New("apps first attempt answered 502"),
		errors.New("apps second attempt answered 503"),
		errors.New("apps third attempt answered 504"),
	}
	auditFailures := []error{
		errors.New("audit first attempt answered 501"),
		errors.New("audit second attempt answered 502"),
		errors.New("audit third attempt answered 503"),
	}
	eventUID := "event-uid:shop.17f0"
	appsTrigger := expectedTriggerUID(eventUID, "subscription-uid:apps")
	auditTrigger := expectedTriggerUID(eventUID, "subscription-uid:audit")
	sends.failTriggerChannelInOrder(appsTrigger, "broken", appsFailures...)
	sends.failTriggerChannelInOrder(auditTrigger, "broken", auditFailures...)

	controlPlane := harness.NewControlPlane()
	spec.Configuration.Endpoint = "https://hooks.example.test/kos"
	controlPlane.AddChannel("hooks", spec, channelSecret)
	spec.Configuration.Endpoint = "https://broken.example.test/kos"
	controlPlane.AddChannel("broken", spec, channelSecret)
	spec.Configuration.Endpoint = "https://bare.example.test/kos"
	controlPlane.AddChannel("bare", spec, "")
	// One subscription points at two channels, one of which refuses; the other
	// subscription points at the same refusing channel plus one without a
	// credential. The refusing channel is shared, so a delivery round that
	// spent one subscription's attempts on the other would be visible below.
	controlPlane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "broken"},
	}, createdAt)
	controlPlane.AddSubscription("audit", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"broken", "bare"},
	}, createdAt)
	controlPlane.AddEvent(notification.Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", CreationTimestamp: now.Add(-time.Minute),
	})

	controller := controlPlane.ControllerWithSender(now, sends)
	rounds := 0
	for rounds < maxRounds {
		before := len(controlPlane.StoredRecords())
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("delivery round %d: %v", rounds+1, err)
		}
		rounds++
		if len(controlPlane.StoredRecords()) == before {
			break
		}
	}
	if rounds >= maxRounds {
		t.Fatalf("the failed channels still retry after %d rounds", rounds)
	}
	// Reaching the bound takes one round per attempt plus the settling round;
	// a delivery that never retried would settle after the first round.
	if rounds < 3 {
		t.Fatalf("the failed channels settled after %d rounds, want at least one round per attempt", rounds)
	}

	// The reachable channel of the apps subscription delivered.
	delivered := recordsOf(t, controlPlane, "hooks", "apps", source)
	if len(delivered) != 1 {
		t.Fatalf("the reachable channel has %d records, want 1", len(delivered))
	}
	if delivered[0].Spec.Result != notification.ResultDelivered || delivered[0].Spec.Reason != "" {
		t.Fatalf("the reachable channel's record reads %q/%q, want a delivery",
			delivered[0].Spec.Result, delivered[0].Spec.Reason)
	}

	// Each subscription has its own retry budget and attempt sequence on the
	// shared channel, and its terminal record carries the last reason of that
	// subscription (NOTIFY-C-4). A shared budget would leave one subscription
	// short of the bound.
	wantAttempts := []int{1, 2, 3}
	for name, test := range map[string]struct {
		subscription string
		trigger      string
		failures     []error
	}{
		"apps":  {subscription: "apps", trigger: appsTrigger, failures: appsFailures},
		"audit": {subscription: "audit", trigger: auditTrigger, failures: auditFailures},
	} {
		records := recordsOf(t, controlPlane, "broken", test.subscription, source)
		if len(records) != len(wantAttempts) {
			t.Errorf("%s made %d attempts on the shared channel, want %d",
				name, len(records), len(wantAttempts))
			continue
		}
		if attempts := attemptNumbers(records); !slices.Equal(attempts, wantAttempts) {
			t.Errorf("%s reads the attempts %v on the shared channel, want %v", name, attempts, wantAttempts)
		}
		for index, record := range records {
			if record.Spec.Result != notification.ResultFailed {
				t.Errorf("%s attempt %d reads result %q", name, index+1, record.Spec.Result)
			}
			if want := test.failures[index].Error(); record.Spec.Reason != want {
				t.Errorf("%s attempt %d reason is %q, want that attempt's failure %q",
					name, index+1, record.Spec.Reason, want)
			}
		}
		terminal := terminalRecord(records)
		if last := test.failures[len(test.failures)-1].Error(); terminal.Spec.Reason != last {
			t.Errorf("%s terminal reason is %q, want the last failure %q", name, terminal.Spec.Reason, last)
		}
		sent := sends.attemptsForTriggerChannel(test.trigger, "broken")
		if len(sent) != len(wantAttempts) {
			t.Errorf("%s sent %d attempts to the shared channel, want %d", name, len(sent), len(wantAttempts))
		}
	}

	// A channel without a credential records its bounded failures without ever
	// reaching the sender, and its reason names the missing credential.
	bare := recordsOf(t, controlPlane, "bare", "audit", source)
	if len(bare) != len(wantAttempts) {
		t.Errorf("the channel without a credential has %d records, want %d", len(bare), len(wantAttempts))
	}
	for _, record := range bare {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != notification.ReasonChannelCredentialMissing {
			t.Errorf("the unauthenticated channel's attempt %d reads %q/%q",
				record.Spec.Attempt, record.Spec.Result, record.Spec.Reason)
		}
	}
	if got := len(sends.attemptsFor("bare")); got != 0 {
		t.Errorf("a channel without a credential reached the sender %d times", got)
	}

	// Retries stopped: further rounds add nothing to either subscription, and
	// the reachable channel received no duplicate delivery.
	settled := len(controlPlane.StoredRecords())
	settledSends := sends.Total()
	for range 3 {
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("replay a settled round: %v", err)
		}
	}
	if after := len(controlPlane.StoredRecords()); after != settled {
		t.Fatalf("settled deliveries retried %d more times", after-settled)
	}
	if after := sends.Total(); after != settledSends {
		t.Fatalf("settled deliveries made %d more send attempts", after-settledSends)
	}
	if hits := sends.Hits("hooks"); hits != 1 {
		t.Fatalf("the reachable channel received %d deliveries, want 1", hits)
	}
}
