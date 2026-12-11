// Package singlegrant verifies the credential boundary NOTIFY-AC-9 declares:
// one attempt is authorized once and its input is usable once, a replay is
// closed, an expired input is never sent, a certificate the installation did not
// approve or another authority signed gets no usable answer, an interrupted
// credential response becomes a bounded transport failure, an undeliverable
// channel and an unset credential are distinguishable, and every refusal leaves
// a record with its reason and sends nothing (NOTIFY-AC-9, NOTIFY-TC-10).
package singlegrant

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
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
	installID = "install-5062"
	secret    = "yjvhn-0b5r2b5n-1n2f-6m4j-mz4bru-8i5r1m"
	channelID = "channel-uid-hooks"
	version   = "17"
	attemptID = "attempt-single-use"
)

// fixture is one wired release with the channel and subscription a round needs.
type fixture struct {
	release *harness.Release
	channel *harness.Destination
	source  notification.ObjectRef
}

// newFixture installs the release, configures the channel and subscription, and
// wires the product's controller. configure runs before the controller is wired
// so a case can change the approval, the channel version or the credential.
func newFixture(t *testing.T, now time.Time, configure func(*harness.Release, *harness.Destination)) *fixture {
	t.Helper()
	created := &fixture{
		channel: harness.NewDestination(),
		source:  notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
	}
	t.Cleanup(created.channel.Close)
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
		Name: "hooks", UID: channelID, Destination: created.channel.URL(),
		ConfigVersion: version, Install: installID,
	})
	// The credential reaches the entry through the product's channel write path,
	// which is the only entry that stores one (NOTIFY-C-5).
	if err := release.Credentials.SetCredential("hooks", secret); err != nil {
		t.Fatalf("store the channel credential: %v", err)
	}
	release.Plane.AddNativeChannel("hooks",
		notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: created.channel.URL()},
		channelID, version)
	release.Plane.AddSubscription("apps", notification.SubscriptionSpec{
		Source: created.source, Reasons: []string{"Failed"}, Channels: []string{"hooks"},
	}, now.Add(-time.Hour))
	release.Plane.AddEvent(notification.Event{
		Name: "apps/shop.1", Source: created.source, Reason: "Failed", LastSeen: now.Add(-time.Minute),
	})
	if configure != nil {
		configure(release, created.channel)
	}
	if err := release.Wire(); err != nil {
		t.Fatalf("wire the release: %v", err)
	}
	return created
}

// settle runs rounds until one adds no record and returns every record.
func settle(t *testing.T, release *harness.Release) []notification.Record {
	t.Helper()
	for round := range notification.DefaultMaxAttempts * 3 {
		before := len(release.Plane.StoredRecords())
		if _, err := release.Round(context.Background()); err != nil {
			t.Fatalf("round %d: %v", round+1, err)
		}
		if len(release.Plane.StoredRecords()) == before {
			return release.Plane.StoredRecords()
		}
	}
	t.Fatalf("the delivery did not settle in %d rounds", notification.DefaultMaxAttempts*3)
	return nil
}

// TestCredentialEntry__issues_one_input_with_no_store_and_closes_the_replay
// requests one attempt twice: the first answer carries the credential and cannot
// be cached, the second is closed, and a controller that reuses the attempt
// records the closure without sending (NOTIFY-C-10, NOTIFY-C-11, KOSD-C-114).
func TestCredentialEntry__issues_one_input_with_no_store_and_closes_the_replay(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now, nil)
	client, err := created.release.CredentialClient()
	if err != nil {
		t.Fatalf("build the credential client: %v", err)
	}
	body := map[string]any{
		"attemptID": attemptID, "channelUID": channelID,
		"configVersion": version, "destination": created.channel.URL(),
	}
	status, header, answer := postJSON(t, rawClient(created.release.Credentials.ApprovedClient()),
		created.release.Credentials.URL()+backend.CredentialUsePath, body)
	if status != http.StatusOK {
		t.Fatalf("the first request answered %d: %s", status, answer)
	}
	if !strings.Contains(header.Get("Cache-Control"), "no-store") {
		t.Fatalf("the first answer is cacheable: %q", header.Get("Cache-Control"))
	}
	var issued struct {
		AttemptID     string `json:"attemptID"`
		ChannelUID    string `json:"channelUID"`
		ConfigVersion string `json:"configVersion"`
		Destination   string `json:"destination"`
		ExpiresAt     string `json:"expiresAt"`
		Credential    struct {
			Token string `json:"token"`
		} `json:"credential"`
	}
	if err := json.Unmarshal(answer, &issued); err != nil {
		t.Fatalf("decode the answer: %v", err)
	}
	if issued.Credential.Token != secret {
		t.Fatalf("the answer carries no usable credential")
	}
	expiry, err := time.Parse(time.RFC3339, issued.ExpiresAt)
	if err != nil || expiry.Location() != time.UTC || !expiry.After(now) {
		t.Fatalf("the answer's expiry reads %q, want a future UTC instant", issued.ExpiresAt)
	}

	status, _, answer = postJSON(t, rawClient(created.release.Credentials.ApprovedClient()),
		created.release.Credentials.URL()+backend.CredentialUsePath, body)
	if status != http.StatusConflict || codeOf(t, answer) != backend.CodeCredentialAttemptClosed {
		t.Fatalf("the replay answered %d: %s", status, answer)
	}
	if strings.Contains(string(answer), secret) {
		t.Fatalf("the closed answer carries the credential: %s", answer)
	}

	// A controller that reuses one attempt id gets the closure as the attempt's
	// reason and never sends again: the one send the first attempt made answers
	// 503, so the delivery retries into the closure.
	created.channel.SetStatus(http.StatusServiceUnavailable)
	created.release.Controller.Secrets = replayedGrant{client: client, attempt: "attempt-controller-replay"}
	records := settle(t, created.release)
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the replayed delivery wrote %d records, want the bound %d", len(records), notification.DefaultMaxAttempts)
	}
	if records[0].Spec.Reason != "503" {
		t.Fatalf("the first attempt reads %q, want the destination's 503", records[0].Spec.Reason)
	}
	for _, record := range records[1:] {
		if record.Spec.Reason != backend.CodeCredentialAttemptClosed {
			t.Fatalf("attempt %d reads %q, want %q", record.Spec.Attempt, record.Spec.Reason, backend.CodeCredentialAttemptClosed)
		}
	}
	if hits := created.channel.Hits(); hits != 1 {
		t.Fatalf("the channel received %d requests, want the first attempt only", hits)
	}
}

// replayedGrant reuses one attempt id for every grant, as a backend that lost
// the attempt would.
type replayedGrant struct {
	client  *backend.CredentialUseClient
	attempt string
}

// Grant requests the fixed attempt.
func (g replayedGrant) Grant(ctx context.Context, channel notification.Channel) (notification.CredentialGrant, bool, error) {
	result, err := g.client.Use(ctx, backend.CredentialUseRequest{
		AttemptID: g.attempt, ChannelUID: channel.UID,
		ConfigVersion: channel.ConfigVersion, Destination: channel.Endpoint,
	})
	if err != nil {
		return notification.CredentialGrant{}, false, err
	}
	token, err := tokenOf(result.Credential)
	if err != nil {
		return notification.CredentialGrant{}, false, err
	}
	return notification.CredentialGrant{
		Secret: token, Destination: result.Destination, ExpiresAt: result.ExpiresAt,
	}, true, nil
}

// Secret is never read through this source.
func (g replayedGrant) Secret(context.Context, string) (string, bool, error) {
	return "", false, errors.New("the grant source is read through Grant")
}

// staticGrant hands one already issued grant to every attempt.
type staticGrant struct {
	grant notification.CredentialGrant
}

// Grant returns the issued grant.
func (g staticGrant) Grant(context.Context, notification.Channel) (notification.CredentialGrant, bool, error) {
	return g.grant, true, nil
}

// Secret is never read through this source.
func (g staticGrant) Secret(context.Context, string) (string, bool, error) {
	return "", false, errors.New("the grant source is read through Grant")
}

// tokenOf reads the webhook token from an issued credential object.
func tokenOf(credential json.RawMessage) (string, error) {
	var typed struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(credential, &typed); err != nil || typed.Token == "" {
		return "", errors.New("the issued credential carries no webhook token")
	}
	return typed.Token, nil
}

// TestCredentialEntry__expired_input_is_never_sent requests an input that has
// already expired and hands it to the controller: every attempt is refused
// before the send and records credential_attempt_expired (NOTIFY-C-11,
// NOTIFY-C-12). The record set is asserted non-empty, so an empty traversal
// cannot pass as the reason check.
func TestCredentialEntry__expired_input_is_never_sent(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now, func(release *harness.Release, _ *harness.Destination) {
		release.Credentials.SetTTL(-2 * time.Second)
	})
	client, err := created.release.CredentialClient()
	if err != nil {
		t.Fatalf("build the credential client: %v", err)
	}
	result, err := client.Use(context.Background(), backend.CredentialUseRequest{
		AttemptID: "attempt-expired", ChannelUID: channelID,
		ConfigVersion: version, Destination: created.channel.URL(),
	})
	if err != nil {
		t.Fatalf("request the expired input: %v", err)
	}
	if !result.ExpiresAt.Before(now) {
		t.Fatalf("the issued input expires at %s, want an instant before %s", result.ExpiresAt, now)
	}
	token, err := tokenOf(result.Credential)
	if err != nil {
		t.Fatalf("read the issued credential: %v", err)
	}
	created.release.Controller.Secrets = staticGrant{grant: notification.CredentialGrant{
		Secret: token, Destination: result.Destination, ExpiresAt: result.ExpiresAt,
	}}

	records := settle(t, created.release)
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the expired delivery wrote %d records, want the bound %d", len(records), notification.DefaultMaxAttempts)
	}
	for _, record := range records {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != backend.CodeCredentialAttemptExpired {
			t.Errorf("attempt %d reads %q/%q, want failed/%q",
				record.Spec.Attempt, record.Spec.Result, record.Spec.Reason, backend.CodeCredentialAttemptExpired)
		}
	}
	if hits := created.channel.Hits(); hits != 0 {
		t.Fatalf("an expired input sent %d deliveries", hits)
	}
}

// TestCredentialEntry__untrusted_certificate_fails_the_delivery_round presents
// a certificate another authority signed: the handshake fails, the entry never
// handles a request, and the product's actual delivery round records the
// transport failure without sending (KOSD-C-113, KOSD-C-114, NOTIFY-C-12).
func TestCredentialEntry__untrusted_certificate_fails_the_delivery_round(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now, nil)
	client, err := backend.NewCredentialUseClient(created.release.Credentials.URL(), created.release.Credentials.UntrustedClient())
	if err != nil {
		t.Fatalf("build the untrusted client: %v", err)
	}
	credentials, err := backend.NewChannelCredentials(client)
	if err != nil {
		t.Fatalf("build the untrusted credential source: %v", err)
	}
	created.release.Controller.Secrets = credentials

	records := settle(t, created.release)
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the untrusted delivery wrote %d records, want the bound %d", len(records), notification.DefaultMaxAttempts)
	}
	for _, record := range records {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != backend.CodeCredentialTransportFailed {
			t.Errorf("attempt %d reads %q/%q, want failed/%q",
				record.Spec.Attempt, record.Spec.Result, record.Spec.Reason, backend.CodeCredentialTransportFailed)
		}
	}
	if hits := created.release.Credentials.Hits(); hits != 0 {
		t.Fatalf("the entry handled %d requests from an untrusted peer", hits)
	}
	if hits := created.channel.Hits(); hits != 0 {
		t.Fatalf("an untrusted request sent %d deliveries", hits)
	}
}

// TestCredentialEntry__interrupted_response_fails_the_delivery_round makes the
// entry consume the request and close without an HTTP answer while the product
// is delivering. Every attempt is bounded, recorded as
// failed/credential_transport_failed with a fresh attempt id, and sends nothing
// (KOSD-C-114, NOTIFY-C-12).
func TestCredentialEntry__interrupted_response_fails_the_delivery_round(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now, nil)
	created.release.Credentials.SetInterrupt(true)

	records := settle(t, created.release)
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the interrupted delivery wrote %d records, want the bound %d", len(records), notification.DefaultMaxAttempts)
	}
	for _, record := range records {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != backend.CodeCredentialTransportFailed {
			t.Errorf("attempt %d reads %q/%q, want failed/%q",
				record.Spec.Attempt, record.Spec.Result, record.Spec.Reason, backend.CodeCredentialTransportFailed)
		}
	}
	attempts := created.release.Credentials.IssuedAttempts()
	if len(attempts) != notification.DefaultMaxAttempts {
		t.Fatalf("the entry issued %d attempts, want one per try", len(attempts))
	}
	seen := map[string]bool{}
	for _, attempt := range attempts {
		if seen[attempt] {
			t.Fatalf("the interrupted delivery reused attempt id %q", attempt)
		}
		seen[attempt] = true
	}
	if hits := created.release.Credentials.Hits(); hits != notification.DefaultMaxAttempts {
		t.Fatalf("the entry handled %d requests, want one per attempt", hits)
	}
	if hits := created.channel.Hits(); hits != 0 {
		t.Fatalf("an interrupted credential response sent %d deliveries", hits)
	}
}

// TestCredentialEntry__refusals_become_the_attempt_reason_without_sending walks
// the refusals the contract distinguishes: a revoked approval, an unset
// credential, an unavailable store and a stale configuration version. Each is
// bounded, recorded with its code, and sends nothing (NOTIFY-C-12,
// KOSD-C-114).
func TestCredentialEntry__refusals_become_the_attempt_reason_without_sending(t *testing.T) {
	cases := []struct {
		name      string
		configure func(*harness.Release, *harness.Destination)
		want      string
	}{
		{
			name: "revoked approval",
			configure: func(release *harness.Release, _ *harness.Destination) {
				release.Credentials.Revoke()
			},
			want: backend.CodeCredentialUseForbidden,
		},
		{
			name: "credential not set",
			configure: func(release *harness.Release, _ *harness.Destination) {
				release.Credentials.SetCredential("hooks", "")
			},
			want: backend.CodeChannelCredentialMissing,
		},
		{
			name: "credential store unavailable",
			configure: func(release *harness.Release, _ *harness.Destination) {
				release.Credentials.SetUnavailable(true)
			},
			want: backend.CodeCredentialUseUnavailable,
		},
		{
			name: "stale configuration version",
			configure: func(release *harness.Release, channel *harness.Destination) {
				release.Plane.AddNativeChannel("hooks",
					notification.ChannelSpec{Kind: notification.ChannelKindWebhook, Endpoint: channel.URL()},
					channelID, "18")
			},
			want: backend.CodeCredentialTargetMismatch,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
			created := newFixture(t, now, test.configure)
			records := settle(t, created.release)
			if len(records) != notification.DefaultMaxAttempts {
				t.Fatalf("the refused delivery wrote %d records, want the bound %d",
					len(records), notification.DefaultMaxAttempts)
			}
			for _, record := range records {
				if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != test.want {
					t.Errorf("attempt %d reads %q/%q, want failed/%q",
						record.Spec.Attempt, record.Spec.Result, record.Spec.Reason, test.want)
				}
			}
			if hits := created.channel.Hits(); hits != 0 {
				t.Fatalf("the refused delivery sent %d requests", hits)
			}
		})
	}
}

// TestDelivery__retries_within_the_bound_and_uses_a_new_attempt_each_time makes
// the destination fail and checks that every retry is bounded, carries a fresh
// attempt id, and settles once the bound is reached (NOTIFY-C-4, NOTIFY-C-12).
func TestDelivery__retries_within_the_bound_and_uses_a_new_attempt_each_time(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	created := newFixture(t, now, func(_ *harness.Release, channel *harness.Destination) {
		channel.SetStatus(http.StatusServiceUnavailable)
	})
	records := settle(t, created.release)
	if len(records) != notification.DefaultMaxAttempts {
		t.Fatalf("the failing delivery wrote %d records, want %d", len(records), notification.DefaultMaxAttempts)
	}
	for _, record := range records {
		if record.Spec.Reason != "503" {
			t.Errorf("attempt %d reads %q, want the response code 503", record.Spec.Attempt, record.Spec.Reason)
		}
	}
	attempts := created.release.Credentials.IssuedAttempts()
	if len(attempts) != notification.DefaultMaxAttempts {
		t.Fatalf("the entry issued %d attempts, want one per try", len(attempts))
	}
	seen := map[string]bool{}
	for _, attempt := range attempts {
		if seen[attempt] {
			t.Fatalf("the delivery reused attempt id %q", attempt)
		}
		seen[attempt] = true
	}
	settled := len(records)
	for range 3 {
		if _, err := created.release.Round(context.Background()); err != nil {
			t.Fatalf("replay a settled round: %v", err)
		}
	}
	if after := len(created.release.Plane.StoredRecords()); after != settled {
		t.Fatalf("the settled delivery retried %d more times", after-settled)
	}
}

// rawClient builds one HTTP client with the given TLS identity.
func rawClient(config *tls.Config) *http.Client {
	return &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{TLSClientConfig: config}}
}

// postJSON posts one body and returns the status, headers and answer.
func postJSON(t *testing.T, client *http.Client, address string, body map[string]any) (int, http.Header, []byte) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode the request: %v", err)
	}
	request, err := http.NewRequest(http.MethodPost, address, strings.NewReader(string(encoded)))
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
	return response.StatusCode, response.Header, answer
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
