// The NOTIFY-TC-1 acceptance case, migrated into the product's native unit test
// package so it counts toward coverage (NOTIFY-AC-1).
package notification_test

import (
	"context"
	"errors"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestSync__delivers_a_matching_event_and_records_each_attempt drives one
// matching event through the product's sender boundary and reads back the
// attempt's record (NOTIFY-TC-1).
func TestSync__delivers_a_matching_event_and_records_each_attempt(t *testing.T) {
	ctx := context.Background()
	const channelName = "hooks"
	const channelSecret = "whsec-tc1-delivery-secret"
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	eventAt := now.Add(-time.Minute)
	source := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}

	sends := newSender()
	controlPlane := harness.NewControlPlane()
	controlPlane.AddChannel(channelName, notification.ChannelSpec{
		Kind: notification.ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, channelSecret)
	controlPlane.AddSubscription("apps", notification.SubscriptionSpec{
		Source:   source,
		Reasons:  []string{"Failed"},
		Channels: []string{channelName},
	}, createdAt)
	controlPlane.AddEvent(notification.Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: eventAt,
	})

	controller := controlPlane.ControllerWithSender(now, sends)
	report, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("deliver the matching event: %v", err)
	}
	if report.Attempts != 1 || report.Delivered != 1 || report.Failed != 0 {
		t.Fatalf("the round reported %+v, want one delivered attempt", report)
	}
	if hits := sends.Hits(channelName); hits != 1 {
		t.Fatalf("the channel received %d deliveries, want 1", hits)
	}

	// The channel received the trigger's own identity, not another event's, and
	// the attempt used the channel's registered credential (NOTIFY-C-3).
	attempts := sends.attemptsFor(channelName)
	if len(attempts) != 1 {
		t.Fatalf("the channel has %d attempts, want 1", len(attempts))
	}
	message := attempts[0].Message
	if message.Subscription != "apps" || message.Channel != channelName {
		t.Errorf("the delivery names subscription %q channel %q, want apps/%q",
			message.Subscription, message.Channel, channelName)
	}
	if message.Source != source {
		t.Errorf("the delivery is about %+v, want %+v", message.Source, source)
	}
	if message.Kind != notification.TriggerKindEvent || message.Reason != "Failed" {
		t.Errorf("the delivery reads kind %q reason %q, want the event's Failed",
			message.Kind, message.Reason)
	}
	if !message.At.Equal(eventAt) {
		t.Errorf("the delivery happened at %s, want the event's %s", message.At, eventAt)
	}
	if attempts[0].Secret != channelSecret {
		t.Errorf("the sender received a credential other than the channel's registered one")
	}

	// The attempt left one record carrying every field the contract names.
	records := recordsOf(t, controlPlane, channelName, "apps", source)
	if len(records) != 1 {
		t.Fatalf("the channel has %d records after one attempt, want 1", len(records))
	}
	record := records[0]
	if record.Name == "" {
		t.Fatalf("the record carries no name")
	}
	if record.Spec.Channel != channelName {
		t.Errorf("the record's channel is %q, want %q", record.Spec.Channel, channelName)
	}
	if record.Spec.Subscription != "apps" {
		t.Errorf("the record's subscription is %q, want %q", record.Spec.Subscription, "apps")
	}
	if record.Spec.Source != source {
		t.Errorf("the record's source is %+v, want %+v", record.Spec.Source, source)
	}
	if record.Spec.Attempt != 1 {
		t.Errorf("the first attempt's record is numbered %d", record.Spec.Attempt)
	}
	if record.Spec.Result != notification.ResultDelivered {
		t.Errorf("the record's result is %q, want %q", record.Spec.Result, notification.ResultDelivered)
	}
	if record.Spec.Reason != "" {
		t.Errorf("a delivered record carries the failure reason %q", record.Spec.Reason)
	}
	if attempts := attemptNumbers(records); !slices.Equal(attempts, []int{1}) {
		t.Errorf("the record set reads the attempts %v, want [1]", attempts)
	}
	if terminal := terminalRecord(records); terminal.Spec.Result != notification.ResultDelivered {
		t.Errorf("the record set reads the terminal result %q, want %q",
			terminal.Spec.Result, notification.ResultDelivered)
	}

	// A second matching event is a second delivery: its own attempt numbering
	// starts over, and replaying a round adds no attempt (NOTIFY-C-2).
	secondAt := now.Add(-30 * time.Second)
	controlPlane.AddEvent(notification.Event{
		Name: "shop.17f1", Source: source, Reason: "Failed", LastSeen: secondAt,
	})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the second matching event: %v", err)
	}
	if hits := sends.Hits(channelName); hits != 2 {
		t.Fatalf("the channel received %d deliveries after two matches, want 2", hits)
	}
	attempts = sends.attemptsFor(channelName)
	if len(attempts) != 2 {
		t.Fatalf("the channel has %d attempts after two matches, want 2", len(attempts))
	}
	if !attempts[1].Message.At.Equal(secondAt) || attempts[1].Message.Reason != "Failed" {
		t.Errorf("the second delivery reads %s/%q, want the second event's %s/Failed",
			attempts[1].Message.At, attempts[1].Message.Reason, secondAt)
	}
	records = recordsOf(t, controlPlane, channelName, "apps", source)
	if len(records) != 2 {
		t.Fatalf("the two deliveries left %d records, want one per delivery", len(records))
	}
	if records[0].Name == records[1].Name {
		t.Fatalf("the two deliveries share the record name %q", records[0].Name)
	}
	for _, record := range records {
		if record.Spec.Attempt != 1 || record.Spec.Result != notification.ResultDelivered {
			t.Errorf("record %s reads attempt %d result %q", record.Name, record.Spec.Attempt, record.Spec.Result)
		}
	}
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("replay the round: %v", err)
	}
	if len(recordsOf(t, controlPlane, channelName, "apps", source)) != 2 {
		t.Fatalf("a replayed round added a record")
	}
	if hits := sends.Hits(channelName); hits != 2 {
		t.Fatalf("a replayed round delivered again: %d deliveries", hits)
	}

	// No user role writes the delivery record class, so a modification and a
	// deletion through the control-plane API are refused (NOTIFY-C-3).
	for _, role := range []notification.Role{notification.RoleOwner, notification.RoleMember, notification.RoleGuest} {
		err := notification.AllowWrite(notification.KindDeliveryRecord, role)
		rejection := &notification.Rejection{}
		if !errors.As(err, &rejection) || rejection.Code != notification.CodeForbidden {
			t.Errorf("%s could modify or delete a delivery record: %v", role, err)
			continue
		}
		if !strings.Contains(rejection.Reason, "投递控制器") {
			t.Errorf("%s rejection does not name the controller-only writer: %q", role, rejection.Reason)
		}
	}
	if writers := notification.DeclaredObjectRoles()[notification.KindDeliveryRecord]; len(writers) != 0 {
		t.Fatalf("the record class declares the user writers %v", writers)
	}
	for _, entry := range notification.WriteEntries() {
		if strings.Contains(entry.Path, notification.KindDeliveryRecord) ||
			strings.Contains(strings.ToLower(entry.Path), notification.ResourceDeliveryRecord) {
			t.Errorf("the page offers the user write entry %q on delivery records", entry.ID)
		}
	}
}
