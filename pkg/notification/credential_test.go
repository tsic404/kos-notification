// The NOTIFY-TC-5 acceptance case, migrated into the product's native unit test
// package so it counts toward coverage (NOTIFY-AC-5).
package notification_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/notification"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// NOTIFY-TC-5 (migrated into the product's native unit tests).
func TestCredential__refuses_a_non_owner_write_and_never_reveals_the_secret(t *testing.T) {
	objects := &objectRecorder{}
	const channelAddress = "https://hooks.example.test/kos"
	const blockedSecret = "whsec-blocked-write-must-not-land"
	const channelSecret = "whsec-9f2c4d7a-8e41-4b9c-9d2e-6a7b8c9d0e1f"
	credentials := notification.NewMemoryCredentials()
	audit := &auditRecorder{}
	var logs bytes.Buffer
	writers := notification.Writers{
		Objects:     objects,
		Credentials: credentials,
		Audit:       audit,
		Log:         slog.New(slog.NewTextHandler(&logs, nil)),
	}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	ctx := context.Background()

	channel, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{
		Name: "hooks",
		Spec: notification.ChannelSpec{
			Type: notification.ChannelTypeWebhook,
			Configuration: notification.ChannelConfiguration{
				Endpoint:    channelAddress,
				BearerToken: notification.SetBearerToken(channelSecret),
			},
		},
	})
	if err != nil {
		t.Fatalf("write the channel: %v", err)
	}

	// The positive case really registered the credential; the read returns only
	// whether it is set (NOTIFY-C-5).
	configured, err := credentials.Configured(ctx, "hooks")
	if err != nil || !configured {
		t.Fatalf("the credential was not registered: configured=%v err=%v", configured, err)
	}
	if !channel.CredentialSet {
		t.Fatalf("the channel read reports no credential after one was written")
	}
	assertReadSurface(t)

	// A non-Owner write is refused with its reason and leaves no side effect.
	for _, role := range []notification.Role{notification.RoleMember, notification.RoleGuest} {
		written := len(objects.written)
		_, err := writers.WriteChannel(ctx, notification.Session{Username: "member", Role: role}, notification.ChannelWrite{
			Name: "blocked",
			Spec: notification.ChannelSpec{
				Type: notification.ChannelTypeWebhook,
				Configuration: notification.ChannelConfiguration{
					Endpoint:    channelAddress,
					BearerToken: notification.SetBearerToken(blockedSecret),
				},
			},
		})
		rejection := &notification.Rejection{}
		if !errors.As(err, &rejection) {
			t.Fatalf("%s write was not refused: %v", role, err)
		}
		if rejection.Code != notification.CodeForbidden {
			t.Fatalf("%s write rejection code is %q, want %q", role, rejection.Code, notification.CodeForbidden)
		}
		if !strings.Contains(rejection.Reason, string(notification.KindChannel)) {
			t.Fatalf("%s write rejection names no class: %q", role, rejection.Reason)
		}
		if len(objects.written) != written {
			t.Fatalf("%s write stored %d objects", role, len(objects.written)-written)
		}
		if configured, _ := credentials.Configured(ctx, "blocked"); configured {
			t.Fatalf("%s write registered a credential", role)
		}
	}

	// The credential and the channel object commit or fail together: a failed
	// object write leaves no registration behind (NOTIFY-C-5, KOSD-C-12).
	unavailable := errors.New("object store unavailable")
	failing := notification.Writers{Objects: failingObjects{err: unavailable}, Credentials: credentials}
	if _, err := failing.WriteChannel(ctx, owner, notification.ChannelWrite{
		Name: "hooks",
		Spec: notification.ChannelSpec{
			Type: notification.ChannelTypeWebhook,
			Configuration: notification.ChannelConfiguration{
				Endpoint:    channelAddress,
				BearerToken: notification.SetBearerToken("whsec-rotation"),
			},
		},
	}); !errors.Is(err, unavailable) {
		t.Fatalf("a channel write whose object store failed returned %v", err)
	}
	if configured, err := credentials.Configured(ctx, "hooks"); err != nil || !configured {
		t.Fatalf("a failed channel write dropped the existing credential: configured=%v err=%v", configured, err)
	}
	if _, err := failing.WriteChannel(ctx, owner, notification.ChannelWrite{
		Name: "audit",
		Spec: notification.ChannelSpec{
			Type: notification.ChannelTypeWebhook,
			Configuration: notification.ChannelConfiguration{
				Endpoint:    channelAddress,
				BearerToken: notification.SetBearerToken("whsec-audit"),
			},
		},
	}); !errors.Is(err, unavailable) {
		t.Fatalf("a first channel write whose object store failed returned %v", err)
	}
	if configured, _ := credentials.Configured(ctx, "audit"); configured {
		t.Fatalf("a failed channel write left a credential registration")
	}

	// An explicit null clears the registration: the read stops reporting it.
	retired, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{
		Name: "hooks",
		Spec: notification.ChannelSpec{
			Type: notification.ChannelTypeWebhook,
			Configuration: notification.ChannelConfiguration{
				Endpoint:    channelAddress,
				BearerToken: notification.ClearBearerToken(),
			},
		},
	})
	if err != nil {
		t.Fatalf("write the channel without a credential: %v", err)
	}
	if retired.CredentialSet {
		t.Fatalf("the channel read reports a credential after an empty value revoked it")
	}
	if configured, err := credentials.Configured(ctx, "hooks"); err != nil || configured {
		t.Fatalf("the credential was not revoked: configured=%v err=%v", configured, err)
	}

	// The credential has no write entry of its own: every declared write
	// addresses a channel or subscription configuration (NOTIFY-C-5).
	entries := notification.WriteEntries()
	if len(entries) == 0 {
		t.Fatalf("the product declares no write entry")
	}
	for _, entry := range entries {
		path := strings.ToLower(entry.Path)
		if strings.Contains(path, "credential") || strings.Contains(path, "secret") {
			t.Errorf("write entry %q addresses a credential", entry.ID)
		}
		if !strings.Contains(entry.Path, notification.KindChannel) &&
			!strings.Contains(entry.Path, notification.KindSubscription) {
			t.Errorf("write entry %q does not address a configuration class: %s", entry.ID, entry.Path)
		}
		if entry.RequiredRole != string(notification.RoleOwner) {
			t.Errorf("write entry %q admits %q, want the Owner only", entry.ID, entry.RequiredRole)
		}
	}

	subscription, err := writers.WriteSubscription(ctx, owner, notification.SubscriptionWrite{
		Name: "apps",
		Spec: notification.SubscriptionSpec{
			Source:   notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
			Reasons:  []string{"Failed"},
			Channels: []string{"hooks"},
		},
	})
	if err != nil {
		t.Fatalf("write the subscription: %v", err)
	}
	// The delivery record and the log the surfaces are scanned for come from the
	// controller, not from a hand-built value: a failed webhook round writes the
	// record and logs the failure (NOTIFY-C-5). The diagnostics bundle is
	// another repository's artifact and is checked in the independent
	// installed-cluster run.
	deliveryAt := time.Date(2026, 11, 13, 10, 0, 0, 0, time.UTC)
	deliverySource := notification.ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"}
	deliveryPlane := harness.NewControlPlane()
	deliveryPlane.AddChannel("hooks", notification.ChannelSpec{
		Type:          notification.ChannelTypeWebhook,
		Configuration: notification.ChannelConfiguration{Endpoint: channelAddress},
	}, channelSecret)
	deliveryPlane.AddSubscription("apps", notification.SubscriptionSpec{
		Source:   deliverySource,
		Reasons:  []string{"Failed"},
		Channels: []string{"hooks"},
	}, deliveryAt)
	deliveryPlane.AddEvent(notification.Event{
		Name: "shop.17f0", Source: deliverySource, Reason: "Failed", CreationTimestamp: deliveryAt.Add(time.Minute),
	})
	sends := newSender()
	sends.failChannel("hooks", errors.New("channel answered 500"))
	var controllerLog bytes.Buffer
	controller := deliveryPlane.ControllerWithSender(deliveryAt.Add(2*time.Minute), sends)
	controller.Log = slog.New(slog.NewTextHandler(&controllerLog, nil))
	if _, err := controller.Sync(ctx); err != nil {
		t.Fatalf("run the delivery round: %v", err)
	}
	deliveryRecords := deliveryPlane.StoredRecords()
	if len(deliveryRecords) != 1 || deliveryRecords[0].Spec.Result != notification.ResultFailed ||
		!strings.Contains(deliveryRecords[0].Spec.Reason, "500") {
		t.Fatalf("the controller wrote %+v, want one failed record carrying the channel's answer", deliveryRecords)
	}
	reporting := notification.Reporting{
		Channels:      []notification.Channel{channel},
		Subscriptions: []notification.Subscription{subscription},
		Records:       deliveryRecords,
	}
	projection, ok := reporting.Read(notification.ItemChannels)
	if !ok {
		t.Fatalf("the channel item has no projection")
	}

	// None of the declared surfaces carries the credential value.
	surfaces := map[string]string{
		"channel object":    encode(t, objects.written),
		"delivery record":   encode(t, deliveryRecords),
		"controller log":    controllerLog.String(),
		"log":               logs.String(),
		"audit":             encode(t, audit.entries),
		"component status":  encode(t, notification.ComponentStatus([]notification.Channel{channel})),
		"page projection":   encode(t, projection),
		"channel read":      encode(t, channel),
		"subscription read": encode(t, subscription),
	}
	for name, surface := range surfaces {
		if strings.Contains(surface, channelSecret) {
			t.Errorf("%s carries the credential value", name)
		}
		if strings.Contains(surface, blockedSecret) {
			t.Errorf("%s carries the refused write's credential value", name)
		}
	}

	// The surfaces were actually written, so the absence above is not vacuous.
	if !strings.Contains(logs.String(), "objectName=hooks") || !strings.Contains(logs.String(), "result=succeeded") {
		t.Errorf("the write path logged no success line: %s", logs.String())
	}

	// The controller's own log is non-vacuous: it names the failed channel and
	// subscription, so the absence of the credential is not an empty scan.
	if !strings.Contains(controllerLog.String(), "notification delivery failed") ||
		!strings.Contains(controllerLog.String(), "channel=hooks") {
		t.Errorf("the controller logged no failed delivery for the scanned channel: %s", controllerLog.String())
	}
	results := map[string]int{}
	for _, entry := range audit.entries {
		results[entry.Result]++
		if entry.Actor != "owner" && entry.Actor != "member" {
			t.Errorf("audit entry carries actor %q", entry.Actor)
		}
	}
	if results["succeeded"] < 2 {
		t.Errorf("the audit stream carries %d success entries, want the channel and subscription writes", results["succeeded"])
	}
	if results["rejected"] < 2 {
		t.Errorf("the audit stream carries %d rejection entries, want both refused writes", results["rejected"])
	}

	// The credential renders redacted in every form a surface could print it.
	credential := notification.NewCredential(channelSecret)
	for _, rendered := range []string{
		fmt.Sprint(credential),
		fmt.Sprintf("%+v", credential),
		fmt.Sprintf("%#v", credential),
	} {
		if rendered != notification.Redacted {
			t.Errorf("credential prints as %q, want %q", rendered, notification.Redacted)
		}
	}
	encoded, err := json.Marshal(credential)
	if err != nil {
		t.Fatalf("encode the credential: %v", err)
	}
	if string(encoded) != `"`+notification.Redacted+`"` {
		t.Errorf("credential encodes as %s", encoded)
	}
	var credentialLog bytes.Buffer
	slog.New(slog.NewTextHandler(&credentialLog, nil)).Info("delivery", "credential", credential)
	if strings.Contains(credentialLog.String(), channelSecret) {
		t.Errorf("a structured log carries the credential value")
	}
}
