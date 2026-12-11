// The NOTIFY-TC-9 activation bound as product unit tests: an event the backend
// never observed during its current activation is not replayed, an accepted but
// unfinished delivery resumes from its next attempt, and an event produced after
// the activation is delivered (KOSD-C-79, NOTIFY-C-9).
package notification_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
)

// TestDelivery__does_not_replay_an_event_from_before_the_activation dates one
// matching event before the activation and one after it, and checks that only
// the post-activation event is delivered and recorded.
func TestDelivery__does_not_replay_an_event_from_before_the_activation(t *testing.T) {
	createdAt := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	now := createdAt.Add(2 * time.Hour)
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	spec := notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos"}

	plane := harness.NewControlPlane()
	plane.AddChannel("hooks", spec, "grhkt-1s3o3n5a-4r2t-7m6e-5r4i0x-9p2k7d")
	plane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	// The first event happened while the previous activation was down; the
	// second is inside the current activation's observation set.
	plane.AddEvent(notification.Event{Name: "apps/fault", Source: source, Reason: "Failed", LastSeen: now.Add(-30 * time.Minute)})
	plane.AddEvent(notification.Event{Name: "apps/shop.2", Source: source, Reason: "Failed", LastSeen: now.Add(-5 * time.Minute)})

	sends := newSender()
	controller := plane.ControllerWithSender(now, sends)
	controller.ActivateAt(now.Add(-10 * time.Minute))

	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("run the round: %v", err)
	}
	records := plane.StoredRecords()
	if len(records) != 1 {
		t.Fatalf("the round wrote %d records, want the post-activation event only", len(records))
	}
	if records[0].Spec.Result != notification.ResultDelivered {
		t.Fatalf("the record reads %q, want a delivery", records[0].Spec.Result)
	}
	if attempts := sends.attemptsFor("hooks"); len(attempts) != 1 {
		t.Fatalf("the channel received %d attempts, want the post-activation event only", len(attempts))
	}

	// A repeated round reads the same events and adds nothing.
	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("repeat the round: %v", err)
	}
	if after := len(plane.StoredRecords()); after != 1 {
		t.Fatalf("the repeated round wrote %d records, want the same one", after)
	}
}

// TestDelivery__resumes_an_accepted_event_after_the_activation makes one
// attempt fail before a new activation, then checks that the same event resumes
// at the next attempt with a fresh grant and still stops at the bound.
func TestDelivery__resumes_an_accepted_event_after_the_activation(t *testing.T) {
	createdAt := time.Date(2026, 12, 10, 8, 0, 0, 0, time.UTC)
	now := createdAt.Add(2 * time.Hour)
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}
	spec := notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos"}

	plane := harness.NewControlPlane()
	plane.AddChannel("hooks", spec, "")
	plane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	plane.AddEvent(notification.Event{
		Name: "apps/retry", Source: source, Reason: "Failed", LastSeen: now.Add(-30 * time.Minute),
	})

	grants := &grantSource{}
	sends := &grantSender{}
	controller := plane.ControllerWithSender(now, sends)
	controller.Secrets = grants

	// The first attempt was accepted before the gap and failed.
	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("run the pre-activation attempt: %v", err)
	}
	if len(grants.issued) != 1 {
		t.Fatalf("the first round issued %d grants, want one", len(grants.issued))
	}

	// The next activation happened after the event. The accepted attempt must
	// resume, not be dropped as a historical event.
	controller.ActivateAt(now.Add(-10 * time.Minute))
	for round := 2; round <= notification.DefaultMaxAttempts; round++ {
		if _, err := controller.Sync(context.Background()); err != nil {
			t.Fatalf("run attempt %d: %v", round, err)
		}
	}
	if _, err := controller.Sync(context.Background()); err != nil {
		t.Fatalf("run the settled round: %v", err)
	}

	records := plane.StoredRecords()
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the delivery wrote %d records, want the bound %d", len(records), notification.DefaultMaxAttempts)
	}
	for index, record := range records {
		if record.Spec.Attempt != index+1 {
			t.Fatalf("record %d carries attempt %d, want the next sequence", index, record.Spec.Attempt)
		}
		if record.Spec.Result != notification.ResultFailed {
			t.Errorf("attempt %d reads %q, want a failure", record.Spec.Attempt, record.Spec.Result)
		}
	}
	if len(grants.issued) != notification.DefaultMaxAttempts {
		t.Fatalf("the delivery issued %d grants, want one per attempt", len(grants.issued))
	}
	for index, grant := range grants.issued {
		if want := fmt.Sprintf("grant-%d", index+1); grant != want {
			t.Fatalf("attempt %d used grant %q, want a fresh %q", index+1, grant, want)
		}
	}
	if len(sends.sent) != notification.DefaultMaxAttempts {
		t.Fatalf("the channel received %d attempts, want the bound %d", len(sends.sent), notification.DefaultMaxAttempts)
	}
}

// TestDelivery__activation_starts_at_the_round_clock pins the seam the backend
// calls when it becomes ready or resumes probing.
func TestDelivery__activation_starts_at_the_round_clock(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	plane := harness.NewControlPlane()
	controller := plane.ControllerWithSender(now, newSender())
	controller.Activate()
	if !controller.ActiveSince.Equal(now) {
		t.Fatalf("activation starts at %s, want the round clock %s", controller.ActiveSince, now)
	}
}

// grantSource issues one fresh grant per attempt.
type grantSource struct {
	issued []string
}

// Grant returns a fresh authorization for one attempt.
func (g *grantSource) Grant(_ context.Context, channel notification.Channel) (notification.CredentialGrant, bool, error) {
	g.issued = append(g.issued, fmt.Sprintf("grant-%d", len(g.issued)+1))
	return notification.CredentialGrant{
		Secret: g.issued[len(g.issued)-1], Destination: channel.Endpoint,
	}, true, nil
}

// Secret is never read through this source.
func (g *grantSource) Secret(context.Context, string) (string, bool, error) {
	return "", false, errors.New("the grant source is read through Grant")
}

// grantSender records the grant each attempt used and refuses the send.
type grantSender struct {
	sent []string
}

// Send is the plain path; the controller uses SendGrant.
func (s *grantSender) Send(context.Context, notification.Channel, string, notification.Message) error {
	return errors.New("the sender is read through SendGrant")
}

// SendGrant records the attempt's grant and refuses it.
func (s *grantSender) SendGrant(_ context.Context, _ notification.Channel, grant notification.CredentialGrant, _ notification.Message) error {
	s.sent = append(s.sent, grant.Secret)
	return errors.New("destination refused")
}
