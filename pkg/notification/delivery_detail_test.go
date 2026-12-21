// The NOTIFY-TC-7 acceptance case, migrated into the product's native unit test
// package so it counts toward coverage (NOTIFY-AC-7).
package notification_test

import (
	"context"
	"errors"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestDeliveryRecords__keep_each_channel_attempt_and_declare_no_desktop_or_event_writer
// gives one trigger a succeeding and a terminal failing channel and shows the
// product's own record item: each channel's attempts stay distinguishable, the
// item is read-only, the product declares no desktop page, and the delivery
// rounds add no event (NOTIFY-TC-7). The narrow-window detail and the desktop
// center are kos-dashboard's acceptance (DASH-C-79), not this case's.
func TestDeliveryRecords__keep_each_channel_attempt_and_declare_no_desktop_or_event_writer(t *testing.T) {
	ctx := context.Background()
	const reference = "oci://registry.kos.tsic.top/system/kos-notification:1.0.0"
	const maxRounds = 20
	const channelSecret = "hykco-6wm-jqzpevta-misdo"
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	triggerAt := now.Add(-time.Minute)
	source := notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"}

	artifact, archive, err := notification.Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := harness.New()
	if err := cluster.Install(notification.Identifier, reference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	sends := newSender()
	sends.failChannel("broken", errors.New("channel answered 503 Service Unavailable"))

	controlPlane := harness.NewControlPlane()
	controlPlane.Served = cluster.Serves
	// The application names alice as a visible member; bob and the guest are
	// not admitted, so the read boundary can be observed (KOSD-C-59).
	controlPlane.AddSource(source, notification.Source{Members: []string{"alice"}})
	controlPlane.AddChannel("hooks", notification.ChannelSpec{
		Type:          notification.ChannelTypeWebhook,
		Configuration: notification.ChannelConfiguration{Endpoint: "https://hooks.example.test/kos"},
	}, channelSecret)
	controlPlane.AddChannel("broken", notification.ChannelSpec{
		Type:          notification.ChannelTypeWebhook,
		Configuration: notification.ChannelConfiguration{Endpoint: "https://broken.example.test/kos"},
	}, channelSecret)
	// One subscription, one trigger, two channels: the channels share the
	// trigger and nothing else (NOTIFY-C-8).
	controlPlane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "broken"},
	}, createdAt)
	controlPlane.AddEvent(notification.Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", CreationTimestamp: triggerAt,
	})

	// The desktop notification center reads the run kernel's recent events; a
	// delivery attempt must not enter that stream (NOTIFY-AC-7, DASH-C-79).
	eventsBefore, err := controlPlane.RecentEvents(ctx, []string{"apps"})
	if err != nil {
		t.Fatalf("read the recent events: %v", err)
	}

	controller := controlPlane.ControllerWithSender(now, sends)
	first, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if first.Delivered != 1 || first.Failed != 1 {
		t.Fatalf("the trigger's first round reports %+v, want one delivered and one failed channel", first)
	}
	rounds := 1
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
		t.Fatalf("the failed channel still retries after %d rounds", rounds)
	}

	// The reachable channel's terminal result is its own: it delivered once and
	// the other channel's retries did not deliver it again (NOTIFY-C-8).
	delivered := recordsOf(t, controlPlane, "hooks", "apps", source)
	if len(delivered) != 1 {
		t.Fatalf("the reachable channel has %d records, want 1", len(delivered))
	}
	if delivered[0].Spec.Result != notification.ResultDelivered || delivered[0].Spec.Reason != "" {
		t.Fatalf("the reachable channel's record reads %q/%q, want a delivery",
			delivered[0].Spec.Result, delivered[0].Spec.Reason)
	}
	if hits := sends.Hits("hooks"); hits != 1 {
		t.Fatalf("the reachable channel received %d deliveries, want 1", hits)
	}

	// The failed channel keeps one record per attempt up to the bound, every
	// reason readable, and its terminal record carries the last reason
	// (NOTIFY-C-4, NOTIFY-C-8).
	failed := recordsOf(t, controlPlane, "broken", "apps", source)
	if len(failed) != notification.DefaultMaxAttempts {
		t.Fatalf("the failed channel has %d records, want the bound of %d",
			len(failed), notification.DefaultMaxAttempts)
	}
	if attempts := attemptNumbers(failed); !slices.Equal(attempts, sequence(len(failed))) {
		t.Errorf("the failed channel reads the attempts %v, want one record per attempt", attempts)
	}
	for _, record := range failed {
		if record.Spec.Result != notification.ResultFailed {
			t.Errorf("the failed channel's attempt %d reads result %q", record.Spec.Attempt, record.Spec.Result)
		}
		if strings.TrimSpace(record.Spec.Reason) == "" {
			t.Errorf("the failed channel's attempt %d carries no failure reason", record.Spec.Attempt)
		}
		if record.Spec.Source != source || record.Spec.Subscription != "apps" {
			t.Errorf("the failed channel's attempt %d names %s/%q, want the trigger's source and subscription",
				record.Spec.Attempt, record.Spec.Source, record.Spec.Subscription)
		}
	}
	terminal := terminalRecord(failed)
	if terminal.Spec.Attempt != notification.DefaultMaxAttempts ||
		terminal.Spec.Result != notification.ResultFailed || terminal.Spec.Reason == "" {
		t.Fatalf("the failed channel's terminal record reads attempt %d result %q reason %q",
			terminal.Spec.Attempt, terminal.Spec.Result, terminal.Spec.Reason)
	}
	// Every attempt sent the same trigger, so the retries are that delivery's
	// attempts and not a second trigger's (NOTIFY-C-8).
	triggerUID := expectedTriggerUID("event-uid:shop.17f0", "subscription-uid:apps")
	attemptUIDs := map[string]bool{}
	for index, attempt := range sends.attemptsFor("broken") {
		if attempt.Message.TriggerUID != triggerUID || attempt.Message.SourceUID != "source-uid:shop" {
			t.Errorf("the failed channel's attempt %d sent %+v, want trigger %q of source-uid:shop",
				index+1, attempt.Message, triggerUID)
		}
	}
	if len(failed) != 0 {
		for _, record := range failed {
			if record.Spec.TriggerUID != triggerUID || record.Spec.SourceEventUID != "event-uid:shop.17f0" {
				t.Errorf("attempt %d names trigger %q event %q", record.Spec.Attempt, record.Spec.TriggerUID, record.Spec.SourceEventUID)
			}
			if record.Spec.AttemptUID == "" || attemptUIDs[record.Spec.AttemptUID] {
				t.Errorf("attempt %d has an empty or repeated attempt UID %q", record.Spec.Attempt, record.Spec.AttemptUID)
			}
			attemptUIDs[record.Spec.AttemptUID] = true
			if !record.Spec.At.Equal(triggerAt) {
				t.Errorf("attempt %d records time %s, want %s", record.Spec.Attempt, record.Spec.At, triggerAt)
			}
		}
	}

	// Each channel's terminal result is its own; reading the whole trigger
	// cannot turn the delivered channel into the failed one or the reverse
	// (NOTIFY-AC-7).
	for _, record := range controlPlane.StoredRecords() {
		switch record.Spec.Channel {
		case "hooks":
			if record.Spec.Result != notification.ResultDelivered {
				t.Errorf("a record of the reachable channel reads result %q", record.Spec.Result)
			}
		case "broken":
			if record.Spec.Result != notification.ResultFailed {
				t.Errorf("a record of the failed channel reads result %q", record.Spec.Result)
			}
		default:
			t.Errorf("a record names the unexpected channel %q", record.Spec.Channel)
		}
	}

	// The page's record item reads the whole stored list, and each channel's
	// attempts stay distinguishable by channel and attempt number
	// (NOTIFY-C-8). Grouping a narrow-window view is the dashboard's work and
	// is not asserted here.
	reporting := notification.Reporting{Records: controlPlane.StoredRecords()}
	value, ok := reporting.Read(notification.ItemDeliveryRecords)
	if !ok {
		t.Fatalf("the page's record item is not readable")
	}
	list, ok := value.([]notification.Record)
	if !ok {
		t.Fatalf("the page's record item reads %T, want the record list", value)
	}
	if len(list) != len(delivered)+len(failed) {
		t.Fatalf("the record item reads %d records, want %d", len(list), len(delivered)+len(failed))
	}
	for _, record := range list {
		if record.Spec.Source != source {
			t.Errorf("the record item loses the trigger's source: %s", record.Spec.Source)
		}
	}

	// The read path returns the same set to every identity that sees the
	// source, and it marks the source and the subscription as live
	// (NOTIFY-C-6).
	reader := notification.RecordReader{Records: controlPlane, Sources: controlPlane, Subscriptions: controlPlane}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	alice := notification.Session{Username: "alice", Role: notification.RoleMember}
	set, err := reader.Read(ctx, owner, source)
	if err != nil {
		t.Fatalf("the Owner reads the delivery results: %v", err)
	}
	if !set.SourceExists || len(set.Records) != len(delivered)+len(failed) {
		t.Fatalf("the Owner reads %d records with source exists %t, want %d",
			len(set.Records), set.SourceExists, len(delivered)+len(failed))
	}
	for _, view := range set.Records {
		if !view.SourceExists || !view.SubscriptionExists {
			t.Errorf("record %s reads source %t subscription %t", view.Record.Name, view.SourceExists, view.SubscriptionExists)
		}
	}
	if memberSet, err := reader.Read(ctx, alice, source); err != nil {
		t.Errorf("the Member named by the source reads the delivery results: %v", err)
	} else if !reflect.DeepEqual(set.Records, memberSet.Records) {
		t.Errorf("the Member reads other delivery results than the Owner")
	}

	// A source the identity cannot see is not an empty delivery result: the
	// read is refused with the missing visibility (NOTIFY-AC-7, NOTIFY-C-6).
	bob := notification.Session{Username: "bob", Role: notification.RoleMember}
	guest := notification.Session{Username: "guest", Role: notification.RoleGuest}
	for session, wanted := range map[notification.Session]string{
		bob:   "可见成员",
		guest: "访客可见",
	} {
		refused, err := reader.Read(ctx, session, source)
		rejection := rejectionOf(t, err)
		if rejection.Code != notification.CodeRecordNotVisible {
			t.Errorf("%s refusal code is %q, want %q", session.Role, rejection.Code, notification.CodeRecordNotVisible)
		}
		if !strings.Contains(rejection.Reason, wanted) {
			t.Errorf("%s refusal reason %q does not name the missing %q", session.Role, rejection.Reason, wanted)
		}
		if len(refused.Records) != 0 {
			t.Errorf("%s reads %d delivery results of a source it cannot see", session.Role, len(refused.Records))
		}
	}

	// The record item is read-only: no modification entry, the read-only
	// reason, no user writer and no declared write route (NOTIFY-C-3,
	// NOTIFY-C-8).
	pages := cluster.Pages()
	page := notificationPage(t, pages)
	item := pageItem(t, page, notification.ItemDeliveryRecords)
	if item.Action != "" {
		t.Errorf("the record item offers the modification entry %q", item.Action)
	}
	if item.Reason != notification.ReasonRecordsReadOnly {
		t.Errorf("the record item reason is %q, want %q", item.Reason, notification.ReasonRecordsReadOnly)
	}
	if item.Reference == "" {
		t.Errorf("the record item carries no reference for the detail")
	}
	for _, role := range []notification.Role{
		notification.RoleOwner, notification.RoleMember, notification.RoleGuest,
	} {
		err := notification.AllowWrite(notification.KindDeliveryRecord, role)
		rejection := &notification.Rejection{}
		if !errors.As(err, &rejection) || rejection.Code != notification.CodeForbidden {
			t.Errorf("%s may modify a delivery record: %v", role, err)
			continue
		}
		if !strings.Contains(rejection.Reason, "投递控制器") {
			t.Errorf("%s rejection does not name the controller-only writer: %q", role, rejection.Reason)
		}
	}
	if writers := notification.DeclaredObjectRoles()[notification.KindDeliveryRecord]; len(writers) != 0 {
		t.Errorf("the record class declares the user writers %v", writers)
	}
	for _, entry := range notification.WriteEntries() {
		if strings.Contains(entry.Path, notification.KindDeliveryRecord) ||
			strings.Contains(entry.Path, notification.ResourceDeliveryRecord) {
			t.Errorf("the page offers the user write entry %q on delivery records", entry.ID)
		}
	}

	// The delivery rounds added no event to the fixture's event stream: the
	// product declares no event writer, and the desktop center that reads the
	// stream is kos-dashboard's acceptance (DASH-C-79).
	eventsAfter, err := controlPlane.RecentEvents(ctx, []string{"apps"})
	if err != nil {
		t.Fatalf("read the recent events after the rounds: %v", err)
	}
	if !slices.Equal(eventsBefore, eventsAfter) {
		t.Fatalf("the delivery rounds changed the stream the notification center reads: %d events before, %d after",
			len(eventsBefore), len(eventsAfter))
	}
	if len(eventsAfter) != 1 {
		t.Fatalf("the notification center reads %d recent events, want the one object event", len(eventsAfter))
	}
	if event := eventsAfter[0]; event.Name != "shop.17f0" || event.Source != source || event.Reason != "Failed" {
		t.Fatalf("the notification center reads %+v, want the trigger's object event", event)
	}
	for _, event := range eventsAfter {
		if strings.HasPrefix(event.Name, "delivery-") {
			t.Errorf("the notification center reads the delivery attempt %q", event.Name)
		}
	}
	for _, record := range controlPlane.StoredRecords() {
		for _, event := range eventsAfter {
			if event.Name == record.Name || strings.Contains(event.Name, record.Spec.Channel) {
				t.Errorf("the delivery attempt %s appears in the notification center as %s", record.Name, event.Name)
			}
		}
	}
	// The declaration contributes no desktop page and a controller that
	// manages delivery records only, so it offers the center no event to read
	// (KOSD-C-20).
	if page.Location == "desktop" {
		t.Errorf("the notification page is declared at the desktop location %q", page.Location)
	}
	declaration, err := cluster.Manifest(notification.Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}
	delivery, ok := deliveryController(declaration)
	if !ok {
		t.Fatalf("the declaration has no %q controller", notification.ControllerDelivery)
	}
	if !slices.Equal(delivery.Scope.Groups, []string{notification.APIGroup}) {
		t.Errorf("the delivery controller writes the groups %v, want %q only",
			delivery.Scope.Groups, notification.APIGroup)
	}
	if len(delivery.Manages) != 1 || delivery.Manages[0].Kind != notification.KindDeliveryRecord {
		t.Errorf("the delivery controller manages %+v, want %q only",
			delivery.Manages, notification.KindDeliveryRecord)
	}
}
