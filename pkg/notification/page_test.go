package notification

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestPage__items_carry_source_reference_and_entry verifies the page's three
// items carry a source, a reference, and either the modification entry or the
// read-only reason, and the modification entries address the right class route
// (NOTIFY-AC-3, NOTIFY-TC-3, NOTIFY-C-7, KOSD-C-12).
func TestPage__items_carry_source_reference_and_entry(t *testing.T) {
	page := Pages()[0]
	if page.ID != PageNotification {
		t.Fatalf("page id is %q", page.ID)
	}
	if page.Location != "panel" {
		t.Errorf("the notification page is declared at the location %q, want panel", page.Location)
	}
	if len(page.Items) != 3 {
		t.Fatalf("page declares %d items, want 3", len(page.Items))
	}
	actions := map[string]Action{}
	for _, action := range page.Actions {
		actions[action.ID] = action
	}
	items := map[string]PageItem{}
	for _, item := range page.Items {
		items[item.ID] = item
		if item.Source != SourceObject {
			t.Errorf("item %q source is %q, want %q", item.ID, item.Source, SourceObject)
		}
		if want := Identifier + "/" + item.ID; item.Reference != want {
			t.Errorf("item %q reference is %q, want %q", item.ID, item.Reference, want)
		}
	}
	for id, expected := range map[string]struct {
		action string
		kind   string
	}{
		ItemChannels:      {ActionEditChannel, KindChannel},
		ItemSubscriptions: {ActionEditSubscription, KindSubscription},
	} {
		item, ok := items[id]
		if !ok {
			t.Fatalf("page item %q is missing", id)
		}
		if item.Action != expected.action {
			t.Errorf("item %q action is %q, want %q", id, item.Action, expected.action)
		}
		if item.Reason != "" {
			t.Errorf("item %q carries a modification entry and a reason", id)
		}
		action, ok := actions[expected.action]
		if !ok {
			t.Errorf("item %q names an undeclared action %q", id, expected.action)
			continue
		}
		if action.RequiredRole != string(RoleOwner) {
			t.Errorf("action %q admits %q, want the Owner only", expected.action, action.RequiredRole)
		}
		if route := classRoute(expected.kind); !strings.HasPrefix(action.Path, route) {
			t.Errorf("action %q path %q is not the %s class route %q", expected.action, action.Path, expected.kind, route)
		}
	}
	records, ok := items[ItemDeliveryRecords]
	if !ok {
		t.Fatalf("the delivery record item is missing")
	}
	if records.Action != "" {
		t.Errorf("the delivery record item offers a modification entry %q", records.Action)
	}
	if records.Reason != ReasonRecordsReadOnly {
		t.Errorf("the delivery record item reason is %q, want %q", records.Reason, ReasonRecordsReadOnly)
	}
}

// TestPage__reporting_reads_each_item_projection verifies every declared item's
// value comes from the object projection, an empty projection reads as an
// empty list, and an undeclared item reads as false (NOTIFY-AC-3, NOTIFY-TC-3,
// NOTIFY-C-7, KOSD-C-53).
func TestPage__reporting_reads_each_item_projection(t *testing.T) {
	page := Pages()[0]
	channel := ProjectChannel("hooks", ChannelSpec{Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos"}, true)
	subscription := ProjectSubscription("apps", SubscriptionSpec{
		Source:   ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
		Reasons:  []string{"Failed"},
		Channels: []string{"hooks"},
	})
	record := Record{
		Name: "record-1",
		Spec: RecordSpec{
			Channel: "hooks", Subscription: "apps",
			Source:  ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
			Attempt: 1, Result: ResultFailed, Reason: "channel answered 500",
		},
	}
	reporting := Reporting{
		Channels:      []Channel{channel},
		Subscriptions: []Subscription{subscription},
		Records:       []Record{record},
	}
	for _, item := range page.Items {
		value, ok := reporting.Read(item.ID)
		if !ok {
			t.Errorf("item %q has no reader", item.ID)
			continue
		}
		if value == nil {
			t.Errorf("item %q reads no value", item.ID)
		}
	}

	empty := Reporting{}
	for _, item := range page.Items {
		value, ok := empty.Read(item.ID)
		if !ok {
			t.Errorf("item %q is undeclared once the projection is empty", item.ID)
			continue
		}
		if encoded, err := json.Marshal(value); err != nil || string(encoded) != "[]" {
			t.Errorf("item %q reads %s from an empty projection, want []", item.ID, encoded)
		}
	}
	if _, ok := empty.Read("undeclared"); ok {
		t.Errorf("an item this product does not declare reads as declared")
	}
}

// TestPage__record_item_is_read_only verifies the record item is read-only: no
// modification entry, the read-only reason, no user writer and no declared
// write route (NOTIFY-AC-7, NOTIFY-TC-7, NOTIFY-C-3, NOTIFY-C-8).
func TestPage__record_item_is_read_only(t *testing.T) {
	page := Pages()[0]
	item := pageItem(t, page, ItemDeliveryRecords)
	if item.Action != "" {
		t.Errorf("the record item offers the modification entry %q", item.Action)
	}
	if item.Reason != ReasonRecordsReadOnly {
		t.Errorf("the record item reason is %q, want %q", item.Reason, ReasonRecordsReadOnly)
	}
	if item.Reference == "" {
		t.Errorf("the record item carries no reference for the detail")
	}
	for _, role := range []Role{RoleOwner, RoleMember, RoleGuest} {
		err := AllowWrite(KindDeliveryRecord, role)
		rejection := &Rejection{}
		if !errorsAs(err, &rejection) || rejection.Code != CodeForbidden {
			t.Errorf("%s may modify a delivery record: %v", role, err)
			continue
		}
		if !strings.Contains(rejection.Reason, "投递控制器") {
			t.Errorf("%s rejection does not name the controller-only writer: %q", role, rejection.Reason)
		}
	}
	if writers := DeclaredObjectRoles()[KindDeliveryRecord]; len(writers) != 0 {
		t.Errorf("the record class declares the user writers %v", writers)
	}
	for _, entry := range WriteEntries() {
		if strings.Contains(entry.Path, KindDeliveryRecord) ||
			strings.Contains(entry.Path, ResourceDeliveryRecord) {
			t.Errorf("the page offers the user write entry %q on delivery records", entry.ID)
		}
	}
}

// TestPage__delivery_does_not_enter_the_desktop_event_stream verifies the
// delivery rounds add no event to the kernel event stream the desktop
// notification center reads, and the stream still holds only the trigger's
// object event (NOTIFY-AC-7, NOTIFY-TC-7, DASH-C-79).
func TestPage__delivery_does_not_enter_the_desktop_event_stream(t *testing.T) {
	ctx := context.Background()
	createdAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	now := createdAt.Add(10 * time.Minute)
	source := ObjectRef{Kind: KindApplication, Namespace: "apps", Name: "shop"}

	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	plane := NewControlPlane()
	plane.Served = cluster.Serves
	plane.AddSource(source, Source{Members: []string{"alice"}})
	plane.AddChannel("hooks", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://hooks.example.test/kos",
	}, "")
	plane.AddChannel("broken", ChannelSpec{
		Kind: ChannelKindWebhook, Endpoint: "https://closed.example.test/kos",
	}, "")
	plane.AddSubscription("apps", SubscriptionSpec{
		Source: source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "broken"},
	}, createdAt)
	plane.AddEvent(Event{
		Name: "shop.17f0", Source: source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})

	eventsBefore, err := plane.RecentEvents(ctx, []string{"apps"})
	if err != nil {
		t.Fatalf("read the recent events: %v", err)
	}

	controller := plane.Controller(now)
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("deliver the trigger: %v", err)
	}
	for range 5 {
		if _, err := controller.Sync(ctx); err != nil {
			t.Fatalf("delivery round: %v", err)
		}
	}

	eventsAfter, err := plane.RecentEvents(ctx, []string{"apps"})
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
	for _, record := range plane.StoredRecords() {
		for _, event := range eventsAfter {
			if event.Name == record.Name || strings.Contains(event.Name, record.Spec.Channel) {
				t.Errorf("the delivery attempt %s appears in the notification center as %s", record.Name, event.Name)
			}
		}
	}
	if page := Pages()[0]; page.Location == "desktop" {
		t.Errorf("the notification page is declared at the desktop location %q", page.Location)
	}
}

// pageItem reads one declared item of a page.
func pageItem(t *testing.T, page Page, item string) PageItem {
	t.Helper()
	for _, declared := range page.Items {
		if declared.ID == item {
			return declared
		}
	}
	t.Fatalf("the page declares no item %q", item)
	return PageItem{}
}

// classRoute is the control-plane route of one declared class (KOSD-C-12).
func classRoute(kind string) string {
	return "/api/v1/resources/" + kind + "?apiVersion=" + APIGroup + "/" + ObjectVersion
}

// errorsAs wraps errors.As for the rejection checks in this file.
func errorsAs(err error, target **Rejection) bool {
	return errors.As(err, target)
}
