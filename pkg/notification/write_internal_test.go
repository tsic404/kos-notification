package notification_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// objectChannelStore is a ChannelReader that reflects the channel objects the
// Writer committed, so a modification reads the stored configuration.
type objectChannelStore struct {
	channels map[string]notification.Channel
	written  []notification.Object
	failPut  error
}

func (s *objectChannelStore) Put(_ context.Context, object notification.Object) error {
	if s.failPut != nil {
		return s.failPut
	}
	if s.channels == nil {
		s.channels = map[string]notification.Channel{}
	}
	switch spec := object.Spec.(type) {
	case notification.ChannelSpec:
		s.channels[object.Name] = notification.ProjectChannel(object.Name, spec, false)
	case notification.SubscriptionSpec:
	default:
		return errors.New("unexpected object spec")
	}
	s.written = append(s.written, object)
	return nil
}

func (s *objectChannelStore) Channel(_ context.Context, name string) (notification.Channel, bool, error) {
	channel, found := s.channels[name]
	return channel, found, nil
}

// valueCredentials keeps the credential values a write committed so a test can
// prove preserve, replace and clear precisely.
type valueCredentials struct {
	values      map[string]string
	failPut     error
	failConfig  bool
	failRestore bool
}

func newValueCredentials() *valueCredentials {
	return &valueCredentials{values: map[string]string{}}
}

func (c *valueCredentials) Put(_ context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	if c.failPut != nil {
		return nil, c.failPut
	}
	previous, existed := c.values[channel]
	if credential.IsSet() {
		c.values[channel] = credential.Reveal()
	} else {
		delete(c.values, channel)
	}
	return func(context.Context) error {
		if c.failRestore {
			return errors.New("restore failed")
		}
		if existed {
			c.values[channel] = previous
		} else {
			delete(c.values, channel)
		}
		return nil
	}, nil
}

func (c *valueCredentials) Configured(_ context.Context, channel string) (bool, error) {
	if c.failConfig {
		return false, errors.New("configured lookup failed")
	}
	_, ok := c.values[channel]
	return ok, nil
}

func webhookEndpoint(endpoint string) notification.ChannelSpec {
	return notification.ChannelSpec{
		Type:          notification.ChannelTypeWebhook,
		Configuration: notification.ChannelConfiguration{Endpoint: endpoint},
	}
}

// TestWriteChannelJSON__decodes_the_closed_schema_and_routes_to_the_writer
// verifies NOTIFY-C-1's write entry.
func TestWriteChannelJSON__decodes_the_closed_schema_and_routes_to_the_writer(t *testing.T) {
	ctx := context.Background()
	objects := &objectChannelStore{}
	credentials := newValueCredentials()
	audit := &auditRecorder{}
	writers := notification.Writers{
		Objects: objects, Channels: objects, Credentials: credentials, Audit: audit,
	}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	raw := []byte(`{"type":"webhook","configuration":{"endpoint":"https://hooks.example.test/hook","bearerToken":"tok-1"}}`)
	channel, err := writers.WriteChannelJSON(ctx, owner, "hooks", raw)
	if err != nil {
		t.Fatalf("WriteChannelJSON = %v", err)
	}
	if channel.Type != notification.ChannelTypeWebhook || !channel.CredentialSet {
		t.Fatalf("the written channel reads %+v", channel)
	}
	if credentials.values["hooks"] != "tok-1" {
		t.Fatalf("the credential value was not committed")
	}
	if len(objects.written) != 1 {
		t.Fatalf("the write stored %d objects", len(objects.written))
	}
	stored, ok := objects.written[0].Spec.(notification.ChannelSpec)
	if !ok {
		t.Fatalf("the stored object spec is %T", objects.written[0].Spec)
	}
	if stored.Configuration.BearerToken.State() != notification.TokenOmitted {
		t.Fatalf("the stored channel object carries a bearerToken: %+v", stored)
	}

	for name, raw := range map[string]string{
		"unsupported type": `{"type":"email","configuration":{"endpoint":"https://hooks.example.test/hook"}}`,
		"malformed json":   `{`,
		"missing config":   `{"type":"webhook"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := writers.WriteChannelJSON(ctx, owner, "other", []byte(raw)); err == nil {
				t.Fatalf("%s was accepted", name)
			}
		})
	}
	if len(objects.written) != 1 {
		t.Fatalf("a rejected write stored an object")
	}
	rejected := 0
	for _, entry := range audit.entries {
		if entry.Result == "rejected" {
			rejected++
		}
	}
	if rejected != 3 {
		t.Fatalf("the audit stream carries %d rejected writes, want 3", rejected)
	}
}

// TestWriteChannel__token_preserve_clear_and_endpoint_change verifies
// NOTIFY-C-1's create and modification rules for the write-only token.
func TestWriteChannel__token_preserve_clear_and_endpoint_change(t *testing.T) {
	ctx := context.Background()
	objects := &objectChannelStore{}
	credentials := newValueCredentials()
	writers := notification.Writers{Objects: objects, Channels: objects, Credentials: credentials}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	endpoint := "https://hooks.example.test/a"

	write := func(spec notification.ChannelSpec) (notification.Channel, error) {
		t.Helper()
		return writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec})
	}

	// Create with a token.
	spec := webhookEndpoint(endpoint)
	spec.Configuration.BearerToken = notification.SetBearerToken("tok-1")
	channel, err := write(spec)
	if err != nil || !channel.CredentialSet {
		t.Fatalf("create with token = %+v, %v", channel, err)
	}

	// Same endpoint and omitted token preserves the credential.
	channel, err = write(webhookEndpoint(endpoint))
	if err != nil || !channel.CredentialSet || credentials.values["hooks"] != "tok-1" {
		t.Fatalf("same endpoint omitted token = %+v, %v, stored %q", channel, err, credentials.values["hooks"])
	}

	// Explicit null clears it.
	spec = webhookEndpoint(endpoint)
	spec.Configuration.BearerToken = notification.ClearBearerToken()
	channel, err = write(spec)
	if err != nil || channel.CredentialSet {
		t.Fatalf("explicit null = %+v, %v", channel, err)
	}
	if _, set := credentials.values["hooks"]; set {
		t.Fatal("explicit null did not clear the credential")
	}

	// A new token replaces it.
	spec = webhookEndpoint(endpoint)
	spec.Configuration.BearerToken = notification.SetBearerToken("tok-2")
	if channel, err = write(spec); err != nil || !channel.CredentialSet || credentials.values["hooks"] != "tok-2" {
		t.Fatalf("replace token = %+v, %v, stored %q", channel, err, credentials.values["hooks"])
	}

	// Changing the endpoint and omitting the token clears the old credential.
	channel, err = write(webhookEndpoint("https://hooks.example.test/b"))
	if err != nil || channel.CredentialSet {
		t.Fatalf("endpoint change omitted token = %+v, %v", channel, err)
	}
	if _, set := credentials.values["hooks"]; set {
		t.Fatal("an endpoint change without a token kept the old credential")
	}

	// Changing the endpoint and submitting a token together commits both.
	spec = webhookEndpoint("https://hooks.example.test/c")
	spec.Configuration.BearerToken = notification.SetBearerToken("tok-3")
	if channel, err = write(spec); err != nil || !channel.CredentialSet ||
		credentials.values["hooks"] != "tok-3" || objects.channels["hooks"].Endpoint != "https://hooks.example.test/c" {
		t.Fatalf("combined endpoint and token write = %+v, %v", channel, err)
	}
}

// TestWriteChannel__rejects_a_final_configuration_with_the_token_in_its_path
// verifies every combined token/endpoint change is checked against the final
// configuration and leaves the previous object and credential untouched.
func TestWriteChannel__rejects_a_final_configuration_with_the_token_in_its_path(t *testing.T) {
	ctx := context.Background()
	objects := &objectChannelStore{}
	credentials := newValueCredentials()
	writers := notification.Writers{Objects: objects, Channels: objects, Credentials: credentials}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}

	spec := webhookEndpoint("https://hooks.example.test/tok-1")
	spec.Configuration.BearerToken = notification.SetBearerToken("old-token")
	if _, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec}); err != nil {
		t.Fatalf("seed the channel: %v", err)
	}
	before := len(objects.written)

	// Changing only the token to a value already in the unchanged path is
	// rejected.
	spec = webhookEndpoint("https://hooks.example.test/tok-1")
	spec.Configuration.BearerToken = notification.SetBearerToken("tok-1")
	_, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec})
	if rejection := rejectionOf(t, err); rejection.Code != notification.CodeChannelFieldInvalid {
		t.Fatalf("token/path rejection code = %q", rejection.Code)
	}
	if credentials.values["hooks"] != "old-token" || len(objects.written) != before {
		t.Fatalf("the rejected write changed the credential or object: %q, %d objects",
			credentials.values["hooks"], len(objects.written))
	}

	// Changing both endpoint and token where the new path names the new token is
	// rejected too.
	spec = webhookEndpoint("https://hooks.example.test/%74ok-2")
	spec.Configuration.BearerToken = notification.SetBearerToken("tok-2")
	_, err = writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec})
	if rejection := rejectionOf(t, err); rejection.Code != notification.CodeChannelFieldInvalid {
		t.Fatalf("combined token/path rejection code = %q", rejection.Code)
	}
	if objects.channels["hooks"].Endpoint != "https://hooks.example.test/tok-1" ||
		credentials.values["hooks"] != "old-token" {
		t.Fatalf("the rejected combined write changed the stored configuration")
	}
}

// TestWriteChannel__failures_do_not_partially_save verifies a failed write
// leaves the previous object and credential untouched (NOTIFY-C-1).
func TestWriteChannel__failures_do_not_partially_save(t *testing.T) {
	ctx := context.Background()
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}

	// Missing object writer.
	if _, err := (notification.Writers{Credentials: newValueCredentials()}).WriteChannel(ctx, owner,
		notification.ChannelWrite{Name: "hooks", Spec: webhookEndpoint("https://hooks.example.test/a")}); err == nil {
		t.Fatal("a write without an object writer succeeded")
	}

	// Credential supplied without a credential store.
	objects := &objectChannelStore{channels: map[string]notification.Channel{}}
	spec := webhookEndpoint("https://hooks.example.test/a")
	spec.Configuration.BearerToken = notification.SetBearerToken("tok-1")
	if _, err := (notification.Writers{Objects: objects}).WriteChannel(ctx, owner,
		notification.ChannelWrite{Name: "hooks", Spec: spec}); err == nil {
		t.Fatal("a token write without a credential store succeeded")
	}
	if len(objects.written) != 0 {
		t.Fatal("a token write without a credential store stored the channel")
	}

	// Object write failure restores the previous credential registration.
	credentials := newValueCredentials()
	credentials.values["hooks"] = "old-token"
	objects.channels["hooks"] = notification.ProjectChannel("hooks", webhookEndpoint("https://hooks.example.test/a"), true)
	unavailable := errors.New("object store unavailable")
	objects.failPut = unavailable
	writers := notification.Writers{Objects: objects, Channels: objects, Credentials: credentials}
	if _, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec}); !errors.Is(err, unavailable) {
		t.Fatalf("failed object write = %v, want %v", err, unavailable)
	}
	if credentials.values["hooks"] != "old-token" {
		t.Fatalf("the failed write left credential %q, want the previous one", credentials.values["hooks"])
	}

	// A restore failure stays on the error.
	credentials.failRestore = true
	if _, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec}); err == nil ||
		!strings.Contains(err.Error(), "not restored") {
		t.Fatalf("restore failure = %v", err)
	}

	// Credential store failure stops before the object write.
	objects.failPut = nil
	credentials.failPut = errors.New("credential store unavailable")
	written := len(objects.written)
	if _, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: spec}); err == nil {
		t.Fatal("a credential store failure was swallowed")
	}
	if len(objects.written) != written {
		t.Fatal("a credential store failure still wrote the object")
	}

	// A blank name is refused before any side effect.
	if _, err := writers.WriteChannel(ctx, owner, notification.ChannelWrite{Name: " ", Spec: spec}); err == nil {
		t.Fatal("a blank channel name was accepted")
	}

	// A channel read failure stops the write.
	readFailure := notification.Writers{
		Objects:     objects,
		Channels:    failingChannelReader{err: errors.New("channel read failed")},
		Credentials: newValueCredentials(),
	}
	if _, err := readFailure.WriteChannel(ctx, owner, notification.ChannelWrite{Name: "hooks", Spec: webhookEndpoint("https://hooks.example.test/a")}); err == nil {
		t.Fatal("a channel read failure was swallowed")
	}
}

type failingChannelReader struct{ err error }

func (r failingChannelReader) Channel(context.Context, string) (notification.Channel, bool, error) {
	return notification.Channel{}, false, r.err
}

// TestWriteChannel__configured_lookup_failure_falls_back_to_the_channel_read
// verifies the write reports the credential state even when the store lookup
// fails.
func TestWriteChannel__configured_lookup_failure_falls_back_to_the_channel_read(t *testing.T) {
	ctx := context.Background()
	objects := &objectChannelStore{channels: map[string]notification.Channel{}}
	credentials := newValueCredentials()
	credentials.failConfig = true
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	// Seed with a token so the stored channel carries CredentialSet through the
	// reader fallback.
	objects.channels["hooks"] = notification.ProjectChannel("hooks", webhookEndpoint("https://hooks.example.test/a"), true)
	writers := notification.Writers{Objects: objects, Channels: objects, Credentials: credentials}
	channel, err := writers.WriteChannel(ctx, owner,
		notification.ChannelWrite{Name: "hooks", Spec: webhookEndpoint("https://hooks.example.test/a")})
	if err != nil {
		t.Fatalf("preserve write = %v", err)
	}
	if !channel.CredentialSet {
		t.Fatal("the write did not fall back to the stored channel's credential state")
	}
}

// TestWriteSubscription__validation_audit_and_failures verifies the
// subscription write entry.
func TestWriteSubscription__validation_audit_and_failures(t *testing.T) {
	ctx := context.Background()
	objects := &objectChannelStore{}
	audit := &auditRecorder{}
	var logs bytes.Buffer
	writers := notification.Writers{
		Objects: objects, Audit: audit, Log: slog.New(slog.NewTextHandler(&logs, nil)),
	}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	spec := notification.SubscriptionSpec{
		Source: notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
	}
	subscription, err := writers.WriteSubscription(ctx, owner, notification.SubscriptionWrite{Name: "apps", Spec: spec})
	if err != nil {
		t.Fatalf("WriteSubscription = %v", err)
	}
	if subscription.Channels == nil || len(subscription.Channels) != 0 {
		t.Fatalf("an empty target set reads %v", subscription.Channels)
	}
	if len(objects.written) != 1 || audit.entries[0].Result != "succeeded" {
		t.Fatalf("the subscription write did not store or audit: %+v", audit.entries)
	}
	if !strings.Contains(logs.String(), "objectKind=Subscription") {
		t.Fatalf("the subscription write logged %q", logs.String())
	}

	for name, write := range map[string]notification.SubscriptionWrite{
		"blank name": {Name: " ", Spec: spec},
		"no source":  {Name: "bad", Spec: notification.SubscriptionSpec{}},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := writers.WriteSubscription(ctx, owner, write)
			if rejection := rejectionOf(t, err); rejection.Code != notification.CodeInvalidSubscription {
				t.Fatalf("%s code = %q", name, rejection.Code)
			}
		})
	}

	if _, err := writers.WriteSubscription(ctx, notification.Session{Username: "member", Role: notification.RoleMember},
		notification.SubscriptionWrite{Name: "apps", Spec: spec}); err == nil {
		t.Fatal("a Member wrote a subscription")
	}
	if _, err := (notification.Writers{}).WriteSubscription(ctx, owner,
		notification.SubscriptionWrite{Name: "apps", Spec: spec}); err == nil {
		t.Fatal("a subscription write without an object writer succeeded")
	}
	objects.failPut = errors.New("object store unavailable")
	if _, err := writers.WriteSubscription(ctx, owner, notification.SubscriptionWrite{Name: "apps", Spec: spec}); err == nil {
		t.Fatal("a failing object write was swallowed")
	}
}

// TestComponentStatus__projects_type_and_never_the_credential verifies the
// component status surface.
func TestComponentStatus__projects_type_and_never_the_credential(t *testing.T) {
	channel := notification.ProjectChannel("hooks", webhookEndpoint("https://hooks.example.test/a"), true)
	status := notification.ComponentStatus([]notification.Channel{channel})
	encoded := encode(t, status)
	if !strings.Contains(encoded, `"type":"webhook"`) || !strings.Contains(encoded, `"credentialSet":true`) {
		t.Fatalf("the component status reads %s", encoded)
	}
	if strings.Contains(encoded, "tok-1") {
		t.Fatalf("the component status carries a credential")
	}
}

// TestBearerToken__marshal_and_unmarshal_cover_the_three_states verifies the
// write-only field's wire states.
func TestBearerToken__marshal_and_unmarshal_cover_the_three_states(t *testing.T) {
	omitted, err := json.Marshal(notification.ChannelConfiguration{Endpoint: "https://hooks.example.test/a"})
	if err != nil || strings.Contains(string(omitted), "bearerToken") {
		t.Fatalf("an omitted token marshals as %s, %v", omitted, err)
	}
	cleared, err := json.Marshal(notification.ChannelConfiguration{
		Endpoint: "https://hooks.example.test/a", BearerToken: notification.ClearBearerToken(),
	})
	if err != nil || !strings.Contains(string(cleared), `"bearerToken":null`) {
		t.Fatalf("an explicit null marshals as %s, %v", cleared, err)
	}
	value, err := json.Marshal(notification.ChannelConfiguration{
		Endpoint: "https://hooks.example.test/a", BearerToken: notification.SetBearerToken("tok-1"),
	})
	if err != nil || !strings.Contains(string(value), `"bearerToken":"tok-1"`) {
		t.Fatalf("a token value marshals as %s, %v", value, err)
	}
	var parsed notification.BearerToken
	if err := json.Unmarshal([]byte(`{"x":1}`), &parsed); err == nil {
		t.Fatal("a non-string token value was accepted")
	}
	if err := json.Unmarshal([]byte("null"), &parsed); err != nil || parsed.State() != notification.TokenNull {
		t.Fatalf("null token state = %v, %v", parsed.State(), err)
	}
}
