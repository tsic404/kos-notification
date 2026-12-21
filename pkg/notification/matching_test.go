// The NOTIFY-TC-2 acceptance case, migrated into the product's native unit test
// package so it counts toward coverage (NOTIFY-AC-2).
package notification_test

import (
	"context"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"testing"
	"time"
)

// TestMatch__deduplicates_identical_attempts_and_keeps_transition_dedup
// delivers only the matching event and each state transition, and shows that
// the historical, non-matching and replayed inputs send nothing (NOTIFY-TC-2).
func TestMatch__deduplicates_identical_attempts_and_keeps_transition_dedup(t *testing.T) {
	ctx := context.Background()
	const reference = "oci://registry.kos.tsic.top/system/kos-notification:1.0.0"
	const channelSecret = "whsec-tc2-delivery-secret"
	createdAt := time.Date(2026, 11, 13, 10, 10, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	matchedAt := now.Add(-5 * time.Minute)
	source := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	other := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "blog"}

	sends := newSender()
	controlPlane := harness.NewControlPlane()
	controlPlane.AddChannel("hooks",
		notification.ChannelSpec{
			Type:          notification.ChannelTypeWebhook,
			Configuration: notification.ChannelConfiguration{Endpoint: "https://hooks.example.test/kos"},
		}, channelSecret)
	controlPlane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)

	// One event is older than the subscription, one is older than the read
	// window, one matches, one has another reason and one another source.
	controlPlane.AddEvent(notification.Event{
		Name: "before-subscription", Source: source, Reason: "Failed", CreationTimestamp: createdAt.Add(-5 * time.Minute),
	})
	controlPlane.AddEvent(notification.Event{
		Name: "outside-window", Source: source, Reason: "Failed", CreationTimestamp: now.Add(-2 * time.Hour),
	})
	controlPlane.AddEvent(notification.Event{
		Name: "matching", Source: source, Reason: "Failed", CreationTimestamp: matchedAt,
	})
	controlPlane.AddEvent(notification.Event{
		Name: "other-reason", Source: source, Reason: "Pulled", CreationTimestamp: now.Add(-4 * time.Minute),
	})
	controlPlane.AddEvent(notification.Event{
		Name: "other-source", Source: other, Reason: "Failed", CreationTimestamp: now.Add(-3 * time.Minute),
	})

	controller := controlPlane.ControllerWithSender(now, sends)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the matching event: %v", err)
	}
	if hits := sends.Hits("hooks"); hits != 1 {
		t.Fatalf("the channel received %d deliveries, want only the matching event", hits)
	}
	// The one delivery is the matching event itself: its trigger UID, source
	// UID and record identity exclude the historical, non-matching and
	// other-source events.
	attempts := sends.attemptsFor("hooks")
	if len(attempts) != 1 {
		t.Fatalf("the channel has %d attempts, want only the matching event", len(attempts))
	}
	matchTrigger := expectedTriggerUID("event-uid:matching", "subscription-uid:apps")
	if message := attempts[0].Message; message.TriggerUID != matchTrigger || message.SourceUID != "source-uid:shop" {
		t.Fatalf("the delivery reads %+v, want trigger %q of source-uid:shop", message, matchTrigger)
	}
	// The whole record set grew by exactly one: a record written for another
	// source or another event would show up here too.
	if total := len(controlPlane.StoredRecords()); total != 1 {
		t.Fatalf("the round left %d records in total, want only the matching event's", total)
	}
	if record := controlPlane.StoredRecords()[0]; record.Spec.SourceEventUID != "event-uid:matching" ||
		!record.Spec.At.Equal(matchedAt) || record.Spec.TriggerUID != matchTrigger {
		t.Fatalf("the matching record reads %+v", record.Spec)
	}

	// A condition that appears after the subscription is established triggers
	// once; reconciling the same observed state again adds nothing.
	firstStateAt := now.Add(-2 * time.Minute)
	controlPlane.SetObjectState(source, []notification.Condition{{
		Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: firstStateAt,
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the state transition: %v", err)
	}
	if total := len(controlPlane.StoredRecords()); total != 2 {
		t.Fatalf("the state transition left %d records in total, want 2", total)
	}
	attempts = sends.attemptsFor("hooks")
	if len(attempts) != 2 {
		t.Fatalf("the state transition left %d attempts in total, want 2", len(attempts))
	}
	stateTrigger := attempts[1].Message.TriggerUID
	if stateTrigger == "" || stateTrigger == matchTrigger || attempts[1].Message.SourceUID != "source-uid:shop" {
		t.Fatalf("the state delivery reads %+v, want its own trigger of source-uid:shop", attempts[1].Message)
	}
	records := controlPlane.StoredRecords()
	stateRecord := records[1]
	if stateRecord.Spec.TriggerUID != stateTrigger || stateRecord.Spec.SourceEventUID != "" ||
		len(stateRecord.Spec.TriggerChannelUIDs) != 0 || !stateRecord.Spec.At.Equal(firstStateAt) {
		t.Fatalf("the state record reads %+v, want a state trigger at %s with no event fields",
			stateRecord.Spec, firstStateAt)
	}
	for range 2 {
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("reconcile the same state: %v", err)
		}
	}
	if total := len(controlPlane.StoredRecords()); total != 2 {
		t.Fatalf("reconciling the same state added records: %d in total", total)
	}
	if hits := sends.Hits("hooks"); hits != 2 {
		t.Fatalf("reconciling the same state delivered again: %d deliveries", hits)
	}

	// A condition that changes value triggers once more; a transition back to
	// a previous value is a value change too.
	secondStateAt := now.Add(-time.Minute)
	controlPlane.SetObjectState(source, []notification.Condition{{
		Type: "Ready", Status: "False", Reason: "Failed", LastTransitionTime: secondStateAt,
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the changed condition: %v", err)
	}
	thirdStateAt := now
	controlPlane.SetObjectState(source, []notification.Condition{{
		Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: thirdStateAt,
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the condition transitioned back: %v", err)
	}
	attempts = sends.attemptsFor("hooks")
	if len(attempts) != 4 {
		t.Fatalf("the two value changes left %d attempts in total, want 4", len(attempts))
	}
	if attempts[2].Message.TriggerUID == attempts[1].Message.TriggerUID ||
		attempts[3].Message.TriggerUID == attempts[2].Message.TriggerUID ||
		attempts[3].Message.TriggerUID == attempts[1].Message.TriggerUID {
		t.Errorf("the value changes reused a trigger UID: %q, %q, %q",
			attempts[1].Message.TriggerUID, attempts[2].Message.TriggerUID, attempts[3].Message.TriggerUID)
	}
	byTrigger := map[string]notification.Record{}
	for _, record := range controlPlane.StoredRecords() {
		byTrigger[record.Spec.TriggerUID] = record
	}
	if !byTrigger[attempts[2].Message.TriggerUID].Spec.At.Equal(secondStateAt) ||
		!byTrigger[attempts[3].Message.TriggerUID].Spec.At.Equal(thirdStateAt) {
		t.Errorf("the value changes were recorded at %v and %v, want %s and %s",
			byTrigger[attempts[2].Message.TriggerUID].Spec.At,
			byTrigger[attempts[3].Message.TriggerUID].Spec.At, secondStateAt, thirdStateAt)
	}
	if total := len(controlPlane.StoredRecords()); total != 4 {
		t.Fatalf("the two value changes left %d records in total, want 4", total)
	}

	// A deleted subscription owes nothing new, whatever the events and states
	// that follow (NOTIFY-C-2).
	controlPlane.RemoveSubscription("apps")
	controlPlane.AddEvent(notification.Event{
		Name: "after-deletion", Source: source, Reason: "Failed", CreationTimestamp: now.Add(-30 * time.Second),
	})
	controlPlane.SetObjectState(source, []notification.Condition{{
		Type: "Ready", Status: "Unknown", Reason: "Unknown", LastTransitionTime: now.Add(30 * time.Second),
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("run a round after the subscription was deleted: %v", err)
	}
	if total := len(controlPlane.StoredRecords()); total != 4 {
		t.Fatalf("a deleted subscription produced %d new records", total-4)
	}
	if total := sends.Total(); total != 4 {
		t.Fatalf("a deleted subscription produced %d new attempts", total-4)
	}

	// Disabling the component withdraws the controller, so the declared surface
	// offers no round to run (KOSD-C-28).
	artifact, archive, err := notification.Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := harness.New()
	if err := cluster.Install(notification.Identifier, reference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}
	if err := cluster.Disable(notification.Identifier); err != nil {
		t.Fatalf("disable the component: %v", err)
	}
	if scopes := cluster.Surface().ControllerScope; len(scopes) != 0 {
		t.Fatalf("a disabled component still contributes its delivery controller: %v", scopes)
	}
}
