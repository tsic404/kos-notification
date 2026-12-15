// Package undeliverable verifies the two refusals NOTIFY-AC-9 distinguishes: a
// channel that does not belong to this installation or can no longer deliver is
// refused as not deliverable, a destination the configuration did not approve is
// refused as a target mismatch, neither answer carries a credential or sends
// anything, and the other approved channels keep delivering (NOTIFY-AC-9,
// NOTIFY-TC-11).
//
// Both refusals drive the product's delivery round, and each rejected
// destination is a controlled endpoint that must record zero requests. The
// entry's own status codes are additionally probed, but they are not the only
// evidence.
package undeliverable

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/backend"
	"github.com/tsic404/kos-notification/pkg/notification"
)

const (
	installID   = "install-5062"
	hooksID     = "channel-uid-hooks"
	auditID     = "channel-uid-audit"
	foreignID   = "channel-uid-foreign"
	hooksName   = "hooks"
	auditName   = "audit"
	foreignName = "foreign"
	hooksVer    = "17"
	auditVer    = "9"
	foreignVer  = "3"
	hooksToken  = "bqczn-1x7r0m1t-3v2s-9j4e-rl2s2w-6f7x5y"
	auditToken  = "hvtar-6h2c8b9n-2n7k-q4o0-0w6c9b-3z8m1p"
)

// fixture is one wired release with two approved channels and one controlled
// endpoint used as the rejected destination.
type fixture struct {
	release *harness.Release
	hooks   *harness.Destination
	audit   *harness.Destination
	other   *harness.Destination
	source  notification.ObjectRef
}

// newFixture installs the release, configures both channels and the
// subscription, and wires the controller.
func newFixture(t *testing.T, now time.Time) *fixture {
	t.Helper()
	created := &fixture{
		hooks:  harness.NewDestination(),
		audit:  harness.NewDestination(),
		other:  harness.NewDestination(),
		source: notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
	}
	t.Cleanup(created.hooks.Close)
	t.Cleanup(created.audit.Close)
	t.Cleanup(created.other.Close)
	release, err := harness.NewRelease(t.TempDir(), now)
	if err != nil {
		t.Fatalf("build the release fixture: %v", err)
	}
	t.Cleanup(release.Close)
	created.release = release
	release.Image = harness.ReleaseImage
	if err := release.Install(); err != nil {
		t.Fatalf("install the release package: %v", err)
	}
	release.Credentials.Approve(installID)
	release.Credentials.AddChannel(harness.CredentialChannel{
		Name: hooksName, UID: hooksID, Destination: created.hooks.URL(),
		ConfigVersion: hooksVer, Install: installID,
	})
	release.Credentials.AddChannel(harness.CredentialChannel{
		Name: auditName, UID: auditID, Destination: created.audit.URL(),
		ConfigVersion: auditVer, Install: installID,
	})
	if err := release.Credentials.SetCredential(hooksName, hooksToken); err != nil {
		t.Fatalf("store the hooks credential: %v", err)
	}
	if err := release.Credentials.SetCredential(auditName, auditToken); err != nil {
		t.Fatalf("store the audit credential: %v", err)
	}
	release.Plane.AddNativeChannel(hooksName,
		notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: created.hooks.URL()},
		hooksID, hooksVer)
	release.Plane.AddNativeChannel(auditName,
		notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: created.audit.URL()},
		auditID, auditVer)
	release.Plane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: created.source, Reasons: []string{"Failed"}, Channels: []string{hooksName, auditName},
	}, now.Add(-time.Hour))
	release.Plane.AddEvent(notification.Event{
		Name: "apps/shop.1", Source: created.source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})
	if err := release.Wire(); err != nil {
		t.Fatalf("wire the release: %v", err)
	}
	return created
}

// recordsOf reads one channel's records.
func recordsOf(t *testing.T, release *harness.Release, channel string) []notification.Record {
	t.Helper()
	records, err := release.Plane.Records(context.Background(), notification.RecordQuery{
		Channel: channel, Subscription: "apps",
		Source: notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
	})
	if err != nil {
		t.Fatalf("read the %s records: %v", channel, err)
	}
	return records
}

// TestChangedDestination__is_a_target_mismatch_and_other_channels_still_deliver
// points one channel's configuration at a controlled destination the entry
// never approved: the product round records the mismatch, sends nothing to
// either address, and the other approved channel delivers (NOTIFY-C-10,
// KOSD-C-114).
func TestChangedDestination__is_a_target_mismatch_and_other_channels_still_deliver(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now)
	// The control plane now reads a destination the entry did not approve; the
	// entry still holds the approved one.
	created.release.Plane.AddNativeChannel(hooksName,
		notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: created.other.URL()},
		hooksID, hooksVer)
	if _, err := created.release.Round(context.Background()); err != nil {
		t.Fatalf("run the round: %v", err)
	}

	mismatched := recordsOf(t, created.release, hooksName)
	if len(mismatched) != 1 {
		t.Fatalf("the changed channel has %d records, want one refused attempt", len(mismatched))
	}
	if reason := mismatched[0].Spec.Reason; reason != backend.CodeCredentialTargetMismatch {
		t.Fatalf("the attempt reads %q, want %q", reason, backend.CodeCredentialTargetMismatch)
	}
	if hits := created.other.Hits(); hits != 0 {
		t.Fatalf("the unapproved destination received %d requests", hits)
	}
	if hits := created.hooks.Hits(); hits != 0 {
		t.Fatalf("the approved destination received %d requests, want none for this attempt", hits)
	}
	if hits := created.audit.Hits(); hits != 1 {
		t.Fatalf("the other approved channel received %d deliveries, want 1", hits)
	}
	if records := recordsOf(t, created.release, auditName); len(records) != 1 || records[0].Spec.Result != notification.ResultDelivered {
		t.Fatalf("the other approved channel's record reads %+v, want a delivery", records)
	}

	// The entry still approves the configured destination, and a request that
	// names the changed one is refused without a credential.
	status, answer := probe(t, created.release.Credentials.ApprovedClient(),
		created.release.Credentials.URL()+backend.CredentialUsePath, map[string]any{
			"attemptID": "attempt-changed-destination", "channelUID": hooksID,
			"configVersion": hooksVer, "destination": created.other.URL(),
		})
	if status != http.StatusConflict || codeOf(t, answer) != backend.CodeCredentialTargetMismatch {
		t.Fatalf("the changed destination answered %d: %s", status, answer)
	}
	if bytes.Contains(answer, []byte(hooksToken)) {
		t.Fatalf("the refusal carries the channel credential: %s", answer)
	}
}

// TestForeignChannel__is_not_deliverable_and_other_channels_still_deliver makes
// the subscription name a channel another installation owns: the product round
// records the not-deliverable rejection, the controlled foreign destination
// receives nothing, and the approved channels still deliver (NOTIFY-C-10,
// KOSD-C-114).
func TestForeignChannel__is_not_deliverable_and_other_channels_still_deliver(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now)
	// The foreign channel belongs to another installation and points at a
	// controlled endpoint. It is part of the subscription, so the product round
	// must ask the entry for it.
	created.release.Credentials.AddChannel(harness.CredentialChannel{
		Name: foreignName, UID: foreignID, Destination: created.other.URL(),
		ConfigVersion: foreignVer, Install: "install-other", Credential: "foreign-token",
	})
	created.release.Plane.AddNativeChannel(foreignName,
		notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: created.other.URL()},
		foreignID, foreignVer)
	created.release.Plane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: created.source, Reasons: []string{"Failed"},
		Channels: []string{hooksName, auditName, foreignName},
	}, now.Add(-time.Hour))

	if _, err := created.release.Round(context.Background()); err != nil {
		t.Fatalf("run the round: %v", err)
	}

	refused := recordsOf(t, created.release, foreignName)
	if len(refused) != 1 {
		t.Fatalf("the foreign channel has %d records, want one refused attempt", len(refused))
	}
	if reason := refused[0].Spec.Reason; reason != backend.CodeCredentialChannelNotDeliverable {
		t.Fatalf("the foreign attempt reads %q, want %q", reason, backend.CodeCredentialChannelNotDeliverable)
	}
	if hits := created.other.Hits(); hits != 0 {
		t.Fatalf("the foreign destination received %d requests", hits)
	}
	if created.hooks.Hits() != 1 || created.audit.Hits() != 1 {
		t.Fatalf("the approved channels received %d/%d deliveries, want one each",
			created.hooks.Hits(), created.audit.Hits())
	}

	// The entry's own answer for the same channel is the not-deliverable code
	// without a credential; the product round above is the primary evidence.
	status, answer := probe(t, created.release.Credentials.ApprovedClient(),
		created.release.Credentials.URL()+backend.CredentialUsePath, map[string]any{
			"attemptID": "attempt-foreign-channel", "channelUID": foreignID,
			"configVersion": foreignVer, "destination": created.other.URL(),
		})
	if status != http.StatusConflict || codeOf(t, answer) != backend.CodeCredentialChannelNotDeliverable {
		t.Fatalf("the foreign channel answered %d: %s", status, answer)
	}
	if bytes.Contains(answer, []byte("foreign-token")) {
		t.Fatalf("the refusal carries the foreign channel credential: %s", answer)
	}
	if strings.Contains(string(answer), hooksToken) || strings.Contains(string(answer), auditToken) {
		t.Fatalf("the refusal carries a credential: %s", answer)
	}
}

// probe posts one JSON body to the entry and returns the answer.
func probe(t *testing.T, config *tls.Config, address string, body map[string]any) (int, []byte) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode the request: %v", err)
	}
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: config}}
	request, err := http.NewRequest(http.MethodPost, address, bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("post the request: %v", err)
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	return response.StatusCode, answer
}

// codeOf reads the stable code of one error envelope.
func codeOf(t *testing.T, body []byte) string {
	t.Helper()
	envelope := map[string]string{}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("the answer is not a JSON object: %s", body)
	}
	return envelope["code"]
}
