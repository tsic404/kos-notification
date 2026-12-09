package notification

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestDeliveryAndRecord__writes_one_record_per_attempt verifies a matching
// event delivered to a configured channel leaves one record per attempt with
// every declared field readable, the record set exposes the attempt count and
// the terminal result (NOTIFY-AC-1, NOTIFY-TC-1).
func TestDeliveryAndRecord__writes_one_record_per_attempt(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}

	hooks := &webhook{}
	server := httptest.NewServer(hooks)
	defer server.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: server.URL}, "whsec-tc1-delivery-secret")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source:   source,
		Reasons:  []string{"Failed"},
		Channels: []string{"hooks"},
	}, createdAt)
	controlPlane.AddEvent(Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := controlPlane.Controller(now)
	report, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("deliver the matching event: %v", err)
	}
	if report.Attempts != 1 || report.Delivered != 1 || report.Failed != 0 {
		t.Fatalf("the round reported %+v, want one delivered attempt", report)
	}
	if hits := hooks.Hits(); hits != 1 {
		t.Fatalf("the channel received %d deliveries, want 1", hits)
	}

	records := recordsOf(t, controlPlane, "hooks", "apps", source)
	if len(records) != 1 {
		t.Fatalf("the channel has %d records after one attempt, want 1", len(records))
	}
	record := records[0]
	if record.Name == "" {
		t.Fatalf("the record carries no name")
	}
	if record.Spec.Channel != "hooks" {
		t.Errorf("the record's channel is %q, want %q", record.Spec.Channel, "hooks")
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
	if record.Spec.Result != ResultDelivered {
		t.Errorf("the record's result is %q, want %q", record.Spec.Result, ResultDelivered)
	}
	if record.Spec.Reason != "" {
		t.Errorf("a delivered record carries the failure reason %q", record.Spec.Reason)
	}
	if attempts := attemptNumbers(records); !slices.Equal(attempts, []int{1}) {
		t.Errorf("the record set reads the attempts %v, want [1]", attempts)
	}
	if terminal := terminalRecord(records); terminal.Spec.Result != ResultDelivered {
		t.Errorf("the record set reads the terminal result %q, want %q",
			terminal.Spec.Result, ResultDelivered)
	}
}

// TestDeliveryAndRecord__replays_add_no_record verifies a second matching event
// is a second delivery with its own attempt numbering, and replaying a round
// adds no attempt (NOTIFY-AC-1, NOTIFY-TC-1, NOTIFY-C-2).
func TestDeliveryAndRecord__replays_add_no_record(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}

	hooks := &webhook{}
	server := httptest.NewServer(hooks)
	defer server.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: server.URL}, "whsec-tc1-delivery-secret")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source:   source,
		Reasons:  []string{"Failed"},
		Channels: []string{"hooks"},
	}, createdAt)
	controlPlane.AddEvent(Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := controlPlane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the first matching event: %v", err)
	}

	controlPlane.AddEvent(Event{
		Name: "shop.17f1", Source: source, Reason: "Failed", LastSeen: now.Add(-30 * time.Second),
	})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the second matching event: %v", err)
	}
	if hits := hooks.Hits(); hits != 2 {
		t.Fatalf("the channel received %d deliveries after two matches, want 2", hits)
	}
	records := recordsOf(t, controlPlane, "hooks", "apps", source)
	if len(records) != 2 {
		t.Fatalf("the two deliveries left %d records, want one per delivery", len(records))
	}
	if records[0].Name == records[1].Name {
		t.Fatalf("the two deliveries share the record name %q", records[0].Name)
	}
	for _, record := range records {
		if record.Spec.Attempt != 1 || record.Spec.Result != ResultDelivered {
			t.Errorf("record %s reads attempt %d result %q", record.Name, record.Spec.Attempt, record.Spec.Result)
		}
	}
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("replay the round: %v", err)
	}
	if len(recordsOf(t, controlPlane, "hooks", "apps", source)) != 2 {
		t.Fatalf("a replayed round added a record")
	}
	if hits := hooks.Hits(); hits != 2 {
		t.Fatalf("a replayed round delivered again: %d deliveries", hits)
	}
}

// TestDeliveryAndRecord__no_user_role_writes_the_record verifies no user role
// may modify or delete a delivery record through the control-plane API
// (NOTIFY-AC-1, NOTIFY-TC-1, NOTIFY-C-3).
func TestDeliveryAndRecord__no_user_role_writes_the_record(t *testing.T) {
	for _, role := range []Role{RoleOwner, RoleMember, RoleGuest} {
		err := AllowWrite(KindDeliveryRecord, role)
		rejection := &Rejection{}
		if !errors.As(err, &rejection) || rejection.Code != CodeForbidden {
			t.Errorf("%s could modify or delete a delivery record: %v", role, err)
			continue
		}
		if !strings.Contains(rejection.Reason, "投递控制器") {
			t.Errorf("%s rejection does not name the controller-only writer: %q", role, rejection.Reason)
		}
	}
	if writers := DeclaredObjectRoles()[KindDeliveryRecord]; len(writers) != 0 {
		t.Fatalf("the record class declares the user writers %v", writers)
	}
	for _, entry := range WriteEntries() {
		if strings.Contains(entry.Path, KindDeliveryRecord) ||
			strings.Contains(strings.ToLower(entry.Path), ResourceDeliveryRecord) {
			t.Errorf("the page offers the user write entry %q on delivery records", entry.ID)
		}
	}
}

// TestMatchingAndTransitionDedup__matches_deliver_and_nonmatches_do_not
// verifies a matching event produces a delivery and a non-matching one does not,
// and events from before the subscription or outside the window are not
// backfilled (NOTIFY-AC-2, NOTIFY-TC-2).
func TestMatchingAndTransitionDedup__matches_deliver_and_nonmatches_do_not(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 10, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	other := ObjectRef{Kind: "Application", Namespace: "apps", Name: "blog"}

	hooks := &webhook{}
	server := httptest.NewServer(hooks)
	defer server.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: server.URL}, "whsec-tc2-delivery-secret")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)

	controlPlane.AddEvent(Event{
		Name: "before-subscription", Source: source, Reason: "Failed", LastSeen: createdAt.Add(-5 * time.Minute),
	})
	controlPlane.AddEvent(Event{
		Name: "outside-window", Source: source, Reason: "Failed", LastSeen: now.Add(-2 * time.Hour),
	})
	controlPlane.AddEvent(Event{
		Name: "matching", Source: source, Reason: "Failed", LastSeen: now.Add(-5 * time.Minute),
	})
	controlPlane.AddEvent(Event{
		Name: "other-reason", Source: source, Reason: "Pulled", LastSeen: now.Add(-4 * time.Minute),
	})
	controlPlane.AddEvent(Event{
		Name: "other-source", Source: other, Reason: "Failed", LastSeen: now.Add(-3 * time.Minute),
	})

	controller := controlPlane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the matching event: %v", err)
	}
	if hits := hooks.Hits(); hits != 1 {
		t.Fatalf("the channel received %d deliveries, want only the matching event", hits)
	}
	if records := storedRecords(t, controlPlane, source); len(records) != 1 {
		t.Fatalf("the matching event left %d records, want 1", len(records))
	}
}

// TestMatchingAndTransitionDedup__transitions_trigger_once_replays_do_not
// verifies a state condition that appears triggers once, reconciling the same
// observed state again adds nothing, and a value change or transition back
// triggers once more (NOTIFY-AC-2, NOTIFY-TC-2).
func TestMatchingAndTransitionDedup__transitions_trigger_once_replays_do_not(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 10, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}

	hooks := &webhook{}
	server := httptest.NewServer(hooks)
	defer server.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: server.URL}, "whsec-tc2-delivery-secret")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)

	controlPlane.SetObjectState(source, []Condition{{
		Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: now.Add(-2 * time.Minute),
	}})
	controller := controlPlane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the state transition: %v", err)
	}
	if records := storedRecords(t, controlPlane, source); len(records) != 1 {
		t.Fatalf("the state transition left %d records, want 1", len(records))
	}
	for range 2 {
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("reconcile the same state: %v", err)
		}
	}
	if records := storedRecords(t, controlPlane, source); len(records) != 1 {
		t.Fatalf("reconciling the same state added records: %d in total", len(records))
	}
	if hits := hooks.Hits(); hits != 1 {
		t.Fatalf("reconciling the same state delivered again: %d deliveries", hits)
	}

	controlPlane.SetObjectState(source, []Condition{{
		Type: "Ready", Status: "False", Reason: "Failed", LastTransitionTime: now.Add(-time.Minute),
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the changed condition: %v", err)
	}
	controlPlane.SetObjectState(source, []Condition{{
		Type: "Ready", Status: "True", Reason: "Succeeded", LastTransitionTime: now,
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the condition transitioned back: %v", err)
	}
	if records := storedRecords(t, controlPlane, source); len(records) != 3 {
		t.Fatalf("the two value changes left %d records in total, want 3", len(records))
	}
}

// TestMatchingAndTransitionDedup__deleted_subscription_owes_nothing verifies a
// deleted subscription accumulates no new record whatever events and states
// follow (NOTIFY-AC-2, NOTIFY-TC-2, NOTIFY-C-2).
func TestMatchingAndTransitionDedup__deleted_subscription_owes_nothing(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 10, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}

	hooks := &webhook{}
	server := httptest.NewServer(hooks)
	defer server.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: server.URL}, "whsec-tc2-delivery-secret")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, createdAt)
	controlPlane.AddEvent(Event{
		Name: "matching", Source: source, Reason: "Failed", LastSeen: now.Add(-5 * time.Minute),
	})

	controller := controlPlane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the matching event: %v", err)
	}
	if records := storedRecords(t, controlPlane, source); len(records) != 1 {
		t.Fatalf("the matching event left %d records, want 1", len(records))
	}

	controlPlane.RemoveSubscription("apps")
	controlPlane.AddEvent(Event{
		Name: "after-deletion", Source: source, Reason: "Failed", LastSeen: now.Add(-30 * time.Second),
	})
	controlPlane.SetObjectState(source, []Condition{{
		Type: "Ready", Status: "Unknown", Reason: "Unknown", LastTransitionTime: now.Add(30 * time.Second),
	}})
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("run a round after the subscription was deleted: %v", err)
	}
	if records := storedRecords(t, controlPlane, source); len(records) != 1 {
		t.Fatalf("a deleted subscription produced %d new records", len(records)-1)
	}
}

// TestBoundedRetryAndIsolation__failed_channels_stop_at_the_bound verifies a
// channel that cannot be reached and a channel without a credential both leave
// failed records with a readable reason, their retries stop at a bound, and
// each attempt is its own record (NOTIFY-AC-4, NOTIFY-TC-4).
func TestBoundedRetryAndIsolation__failed_channels_stop_at_the_bound(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}

	hooks := &webhook{}
	working := httptest.NewServer(hooks)
	defer working.Close()
	bare := &webhook{}
	unauthenticated := httptest.NewServer(bare)
	defer unauthenticated.Close()
	closed := httptest.NewServer(http.NotFoundHandler())
	unreachable := closed.URL
	closed.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: working.URL}, "whsec-tc4-delivery-secret")
	controlPlane.AddChannel("broken",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: unreachable}, "whsec-tc4-delivery-secret")
	controlPlane.AddChannel("bare",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: unauthenticated.URL}, "")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "broken"},
	}, createdAt)
	controlPlane.AddSubscription("audit", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"broken", "bare"},
	}, createdAt)
	controlPlane.AddEvent(Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := controlPlane.Controller(now)
	rounds := 0
	for rounds < 20 {
		before := len(controlPlane.StoredRecords())
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("delivery round %d: %v", rounds+1, err)
		}
		rounds++
		if len(controlPlane.StoredRecords()) == before {
			break
		}
	}
	if rounds >= 20 {
		t.Fatalf("the failed channels still retry after %d rounds", rounds)
	}

	for name, records := range map[string][]Record{
		"apps/broken":  recordsOf(t, controlPlane, "broken", "apps", source),
		"audit/broken": recordsOf(t, controlPlane, "broken", "audit", source),
		"audit/bare":   recordsOf(t, controlPlane, "bare", "audit", source),
	} {
		if len(records) < 2 {
			t.Errorf("%s made %d attempts; a failed delivery retries", name, len(records))
			continue
		}
		if attempts := attemptNumbers(records); !slices.Equal(attempts, sequence(len(records))) {
			t.Errorf("%s reads the attempts %v, want one record per attempt", name, attempts)
		}
		for _, record := range records {
			if record.Spec.Result != ResultFailed {
				t.Errorf("%s record %d reads result %q", name, record.Spec.Attempt, record.Spec.Result)
			}
			if strings.TrimSpace(record.Spec.Reason) == "" {
				t.Errorf("%s record %d carries no failure reason", name, record.Spec.Attempt)
			}
		}
		terminal := terminalRecord(records)
		if terminal.Spec.Result != ResultFailed || terminal.Spec.Reason == "" {
			t.Errorf("%s terminal record reads %q/%q, want a readable failure",
				name, terminal.Spec.Result, terminal.Spec.Reason)
		}
		if name == "audit/bare" && !strings.Contains(terminal.Spec.Reason, "凭据") {
			t.Errorf("%s failure reason does not name the missing credential: %q", name, terminal.Spec.Reason)
		}
	}

	settled := len(controlPlane.StoredRecords())
	for range 3 {
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("replay a settled round: %v", err)
		}
	}
	if after := len(controlPlane.StoredRecords()); after != settled {
		t.Fatalf("settled deliveries retried %d more times", after-settled)
	}
	if hits := hooks.Hits(); hits != 1 {
		t.Fatalf("the reachable channel received %d deliveries, want 1", hits)
	}
	if hits := bare.Hits(); hits != 0 {
		t.Fatalf("a channel without a credential received %d deliveries", hits)
	}
}

// TestDeliveryDetail__channels_of_one_trigger_end_independently verifies one
// trigger's delivery detail keeps the channels apart: a reachable and an
// unreachable channel of the same subscription end independently, the failed
// channel's attempts and last reason stay readable (NOTIFY-AC-7, NOTIFY-TC-7).
func TestDeliveryDetail__channels_of_one_trigger_end_independently(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}

	hooks := &webhook{}
	working := httptest.NewServer(hooks)
	defer working.Close()
	closed := httptest.NewServer(http.NotFoundHandler())
	unreachable := closed.URL
	closed.Close()

	controlPlane := NewControlPlane()
	controlPlane.AddChannel("hooks",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: working.URL}, "hykco-6wm-jqzpevta-misdo")
	controlPlane.AddChannel("broken",
		ChannelSpec{Kind: ChannelKindWebhook, Endpoint: unreachable}, "hykco-6wm-jqzpevta-misdo")
	controlPlane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "broken"},
	}, createdAt)
	controlPlane.AddEvent(Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	controller := controlPlane.Controller(now)
	first, err := controller.Sync(ctx)
	if err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	if first.Delivered != 1 || first.Failed != 1 {
		t.Fatalf("the trigger's first round reports %+v, want one delivered and one failed channel", first)
	}
	rounds := 1
	for rounds < 20 {
		before := len(controlPlane.StoredRecords())
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("delivery round %d: %v", rounds+1, err)
		}
		rounds++
		if len(controlPlane.StoredRecords()) == before {
			break
		}
	}
	if rounds >= 20 {
		t.Fatalf("the failed channel still retries after %d rounds", rounds)
	}

	delivered := recordsOf(t, controlPlane, "hooks", "apps", source)
	if len(delivered) != 1 {
		t.Fatalf("the reachable channel has %d records, want 1", len(delivered))
	}
	if delivered[0].Spec.Result != ResultDelivered || delivered[0].Spec.Reason != "" {
		t.Fatalf("the reachable channel's record reads %q/%q, want a delivery",
			delivered[0].Spec.Result, delivered[0].Spec.Reason)
	}
	if hits := hooks.Hits(); hits != 1 {
		t.Fatalf("the reachable channel received %d deliveries, want 1", hits)
	}

	failed := recordsOf(t, controlPlane, "broken", "apps", source)
	if len(failed) != DefaultMaxAttempts {
		t.Fatalf("the failed channel has %d records, want the bound of %d",
			len(failed), DefaultMaxAttempts)
	}
	if attempts := attemptNumbers(failed); !slices.Equal(attempts, sequence(len(failed))) {
		t.Errorf("the failed channel reads the attempts %v, want one record per attempt", attempts)
	}
	for _, record := range failed {
		if record.Spec.Result != ResultFailed {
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
	if terminal.Spec.Attempt != DefaultMaxAttempts ||
		terminal.Spec.Result != ResultFailed || terminal.Spec.Reason == "" {
		t.Fatalf("the failed channel's terminal record reads attempt %d result %q reason %q",
			terminal.Spec.Attempt, terminal.Spec.Result, terminal.Spec.Reason)
	}

	for _, record := range controlPlane.StoredRecords() {
		switch record.Spec.Channel {
		case "hooks":
			if record.Spec.Result != ResultDelivered {
				t.Errorf("a record of the reachable channel reads result %q", record.Spec.Result)
			}
		case "broken":
			if record.Spec.Result != ResultFailed {
				t.Errorf("a record of the failed channel reads result %q", record.Spec.Result)
			}
		default:
			t.Errorf("a record names the unexpected channel %q", record.Spec.Channel)
		}
	}
}

// storedRecords reads the records of one source object.
func storedRecords(t *testing.T, controlPlane *ControlPlane, source ObjectRef) []Record {
	t.Helper()
	records, err := controlPlane.Records(context.Background(), RecordQuery{
		Channel: "hooks", Subscription: "apps", Source: source,
	})
	if err != nil {
		t.Fatalf("read the delivery records: %v", err)
	}
	return records
}
