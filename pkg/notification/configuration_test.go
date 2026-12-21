// The NOTIFY-TC-3 acceptance case, migrated into the product's native unit test
// package so it counts toward coverage (NOTIFY-AC-3).
package notification_test

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"github.com/tsic404/kos-sdk/manifest"
	"slices"
	"strings"
	"testing"
)

// NOTIFY-TC-3 (migrated into the product's native unit tests).
func TestConfigurationSurface__accepts_only_declared_channel_kinds_and_reads_three_items(t *testing.T) {
	artifact, archive, err := notification.Artifact()
	const reference = "oci://registry.kos.tsic.top/system/kos-notification:1.0.0"
	const webhookAddress = "https://hooks.example.test/kos"
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := harness.New()
	if err := cluster.Install(notification.Identifier, reference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}

	// The create entry lists the types the write accepts: one list feeds both.
	listed := listedChannelKinds(t)
	if !slices.Equal(listed, notification.SupportedChannelTypes()) {
		t.Fatalf("create entry lists %v, the write accepts %v", listed, notification.SupportedChannelTypes())
	}
	for _, kind := range listed {
		if err := (notification.ChannelSpec{
			Type:          kind,
			Configuration: notification.ChannelConfiguration{Endpoint: webhookAddress},
		}).Validate(); err != nil {
			t.Fatalf("a listed channel type %q is not accepted: %v", kind, err)
		}
	}

	objects := &objectRecorder{}
	writers := notification.Writers{Objects: objects, Credentials: notification.NewMemoryCredentials()}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}

	// An unsupported type is rejected with its reason and writes nothing.
	_, err = writers.WriteChannel(context.Background(), owner, notification.ChannelWrite{
		Name: "mail",
		Spec: notification.ChannelSpec{
			Type:          "email",
			Configuration: notification.ChannelConfiguration{Endpoint: webhookAddress},
		},
	})
	rejection := &notification.Rejection{}
	if !errors.As(err, &rejection) {
		t.Fatalf("an unsupported channel type was not rejected: %v", err)
	}
	if rejection.Code != notification.CodeChannelTypeUnsupported {
		t.Fatalf("rejection code is %q, want %q", rejection.Code, notification.CodeChannelTypeUnsupported)
	}
	if !strings.Contains(rejection.Reason, "不支持的渠道类型") {
		t.Fatalf("rejection carries no reason: %q", rejection.Reason)
	}
	if len(objects.written) != 0 {
		t.Fatalf("a rejected channel write stored %d objects", len(objects.written))
	}

	channel, err := writers.WriteChannel(context.Background(), owner, notification.ChannelWrite{
		Name: "hooks",
		Spec: notification.ChannelSpec{
			Type:          notification.ChannelTypeWebhook,
			Configuration: notification.ChannelConfiguration{Endpoint: webhookAddress},
		},
	})
	if err != nil {
		t.Fatalf("write a supported channel: %v", err)
	}
	if channel.CredentialSet {
		t.Fatalf("a channel written without a credential reports one set")
	}

	// A subscription's target channel set is readable, one subscription may
	// name several channels, and an empty set is valid.
	subscription, err := writers.WriteSubscription(context.Background(), owner, notification.SubscriptionWrite{
		Name: "apps",
		Spec: notification.SubscriptionSpec{
			Source:   notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
			Reasons:  []string{"Failed"},
			Channels: []string{"hooks", "audit"},
		},
	})
	if err != nil {
		t.Fatalf("write a subscription: %v", err)
	}
	if !slices.Equal(subscription.Channels, []string{"hooks", "audit"}) {
		t.Fatalf("subscription target channels read as %v", subscription.Channels)
	}
	written := len(objects.written)
	emptySubscription, err := writers.WriteSubscription(context.Background(), owner, notification.SubscriptionWrite{
		Name: "empty",
		Spec: notification.SubscriptionSpec{Source: notification.ObjectRef{Kind: "Application", Name: "shop"}},
	})
	if err != nil {
		t.Fatalf("a subscription with an empty channel set was rejected: %v", err)
	}
	if emptySubscription.Channels == nil || len(emptySubscription.Channels) != 0 {
		t.Fatalf("an empty channel set reads as %v, want an empty list", emptySubscription.Channels)
	}
	if len(objects.written) != written+1 {
		t.Fatalf("the empty subscription did not write its object")
	}

	// The page carries the three items with their sources, and each item has
	// either its modification entry or the read-only reason.
	page := notificationPage(t, cluster.Pages())
	if page.ID != notification.PageNotification {
		t.Fatalf("page id is %q", page.ID)
	}
	if len(page.Items) != 3 {
		t.Fatalf("page declares %d items, want 3", len(page.Items))
	}
	actions := map[string]notification.Action{}
	for _, action := range page.Actions {
		actions[action.ID] = action
	}
	items := map[string]notification.PageItem{}
	for _, item := range page.Items {
		items[item.ID] = item
		if item.Source != notification.SourceObject {
			t.Errorf("item %q source is %q, want %q", item.ID, item.Source, notification.SourceObject)
		}
		if want := notification.Identifier + "/" + item.ID; item.Reference != want {
			t.Errorf("item %q reference is %q, want %q", item.ID, item.Reference, want)
		}
	}
	for id, expected := range map[string]struct {
		action string
		kind   string
	}{
		notification.ItemChannels:      {notification.ActionEditChannel, notification.KindChannel},
		notification.ItemSubscriptions: {notification.ActionEditSubscription, notification.KindSubscription},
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
		if action.RequiredRole != string(notification.RoleOwner) {
			t.Errorf("action %q admits %q, want the Owner only", expected.action, action.RequiredRole)
		}
		if route := classRoute(expected.kind); !strings.HasPrefix(action.Path, route) {
			t.Errorf("action %q path %q is not the %s class route %q", expected.action, action.Path, expected.kind, route)
		}
	}
	records, ok := items[notification.ItemDeliveryRecords]
	if !ok {
		t.Fatalf("the delivery record item is missing")
	}
	if records.Action != "" {
		t.Errorf("the delivery record item offers a modification entry %q", records.Action)
	}
	if records.Reason != notification.ReasonRecordsReadOnly {
		t.Errorf("the delivery record item reason is %q", records.Reason)
	}

	// Every item's value comes from the object projection.
	reporting := notification.Reporting{
		Channels:      []notification.Channel{channel},
		Subscriptions: []notification.Subscription{subscription},
		Records: []notification.Record{{
			Name: "record-1",
			Spec: notification.RecordSpec{
				TriggerUID: "trigger-1", Channel: "hooks", ChannelUID: "channel-uid:hooks",
				Subscription: "apps", SubscriptionUID: "subscription-uid:apps",
				Source:    notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
				SourceUID: "source-uid:shop", AttemptUID: "attempt-1",
				Attempt: 1, Result: notification.ResultFailed, Reason: "channel answered 500",
			},
		}},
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

	// An empty projection is a current value, not an undeclared item: every
	// declared item reads as an empty list (NOTIFY-C-7, KOSD-C-53).
	empty := notification.Reporting{}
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

	// The product declares all three classes kept on uninstall. The component's
	// disable, enable and residual behavior belongs to kosd (KOSD-C-28,
	// KOSD-C-29) and is checked in the integration suite, not here.
	declaration, err := cluster.Manifest(notification.Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}
	for _, kind := range []string{
		notification.KindChannel, notification.KindSubscription, notification.KindDeliveryRecord,
	} {
		if !slices.ContainsFunc(declaration.Retention, func(entry manifest.Retention) bool {
			return entry.Resource == kind && entry.Keep
		}) {
			t.Errorf("the declaration does not keep %s on uninstall", kind)
		}
	}
}
