package notification

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// objectRecorder records the extension objects a write path stores.
type objectRecorder struct {
	written []Object
}

// Put records one object write.
func (r *objectRecorder) Put(_ context.Context, object Object) error {
	r.written = append(r.written, object)
	return nil
}

// failingObjects fails every object write.
type failingObjects struct{ err error }

// Put fails the write.
func (f failingObjects) Put(context.Context, Object) error { return f.err }

// auditRecorder collects the audit entries the write path produces.
type auditRecorder struct {
	entries []AuditEntry
}

// Record collects one audit entry.
func (r *auditRecorder) Record(entry AuditEntry) { r.entries = append(r.entries, entry) }

// encode renders one surface as JSON.
func encode(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("encode a surface: %v", err)
	}
	return string(encoded)
}

// TestConfigurationSurface__create_entry_matches_write_acceptance verifies the
// channel types the create entry lists are the types the write accepts, an
// unsupported type is rejected with its reason, and a subscription's target
// channel set is readable (NOTIFY-AC-3, NOTIFY-TC-3, NOTIFY-C-1).
func TestConfigurationSurface__create_entry_matches_write_acceptance(t *testing.T) {
	const webhookAddress = "https://hooks.example.test/kos"

	listed := listedChannelKinds(t)
	if !slices.Equal(listed, SupportedChannelKinds()) {
		t.Fatalf("create entry lists %v, the write accepts %v", listed, SupportedChannelKinds())
	}
	for _, kind := range listed {
		if err := (ChannelSpec{Kind: kind, Endpoint: webhookAddress}).Validate(); err != nil {
			t.Fatalf("a listed channel type %q is not accepted: %v", kind, err)
		}
	}

	objects := &objectRecorder{}
	writers := Writers{Objects: objects, Credentials: NewMemoryCredentials()}
	owner := Session{Username: "owner", Role: RoleOwner}

	_, err := writers.WriteChannel(context.Background(), owner, ChannelWrite{
		Name: "mail",
		Spec: ChannelSpec{Kind: "email", Endpoint: webhookAddress},
	})
	rejection := &Rejection{}
	if !errors.As(err, &rejection) {
		t.Fatalf("an unsupported channel type was not rejected: %v", err)
	}
	if rejection.Code != CodeUnsupportedChannelKind {
		t.Fatalf("rejection code is %q, want %q", rejection.Code, CodeUnsupportedChannelKind)
	}
	if !strings.Contains(rejection.Reason, "不支持的渠道类型") {
		t.Fatalf("rejection carries no reason: %q", rejection.Reason)
	}
	if len(objects.written) != 0 {
		t.Fatalf("a rejected channel write stored %d objects", len(objects.written))
	}

	channel, err := writers.WriteChannel(context.Background(), owner, ChannelWrite{
		Name: "hooks",
		Spec: ChannelSpec{Kind: ChannelKindWebhook, Endpoint: webhookAddress},
	})
	if err != nil {
		t.Fatalf("write a supported channel: %v", err)
	}
	if channel.CredentialSet {
		t.Fatalf("a channel written without a credential reports one set")
	}

	subscription, err := writers.WriteSubscription(context.Background(), owner, SubscriptionWrite{
		Name: "apps",
		Spec: SubscriptionSpec{
			Source:   ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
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
	_, err = writers.WriteSubscription(context.Background(), owner, SubscriptionWrite{
		Name: "empty",
		Spec: SubscriptionSpec{Source: ObjectRef{Kind: "Application", Name: "shop"}},
	})
	if !errors.As(err, &rejection) || rejection.Code != CodeInvalidSubscription {
		t.Fatalf("a subscription without a channel was not rejected: %v", err)
	}
	if !strings.Contains(rejection.Reason, "至少指向一个渠道") {
		t.Fatalf("rejection carries no reason: %q", rejection.Reason)
	}
	if len(objects.written) != written {
		t.Fatalf("the rejected subscription wrote an object: %d objects stored", len(objects.written)-written)
	}
}

// TestConfigurationSurface__page_items_carry_source_and_entry verifies the
// page's three items carry a source and the right modification entry or
// read-only reason, and an empty projection reads as an empty list
// (NOTIFY-AC-3, NOTIFY-TC-3, NOTIFY-C-7).
func TestConfigurationSurface__page_items_carry_source_and_entry(t *testing.T) {
	page := Pages()[0]
	if page.ID != PageNotification {
		t.Fatalf("page id is %q", page.ID)
	}
	if len(page.Items) != 3 {
		t.Fatalf("page declares %d items, want 3", len(page.Items))
	}
	actions := map[string]Action{}
	for _, action := range page.Actions {
		actions[action.ID] = action
	}
	wantActions := map[string]string{
		ItemChannels:       ActionEditChannel,
		ItemSubscriptions:  ActionEditSubscription,
		ItemDeliveryRecords: "",
	}
	for _, item := range page.Items {
		if item.Source != SourceObject {
			t.Errorf("item %s carries source %q, want %q", item.ID, item.Source, SourceObject)
		}
		if item.Reference == "" {
			t.Errorf("item %s carries no reference", item.ID)
		}
		wantAction := wantActions[item.ID]
		if wantAction == "" {
			if item.Action != "" {
				t.Errorf("the record item offers the modification entry %q", item.Action)
			}
			if item.Reason != ReasonRecordsReadOnly {
				t.Errorf("the record item reason is %q, want %q", item.Reason, ReasonRecordsReadOnly)
			}
			continue
		}
		if item.Action != wantAction {
			t.Errorf("item %s carries action %q, want %q", item.ID, item.Action, wantAction)
		}
		if _, found := actions[wantAction]; !found {
			t.Errorf("the page declares no action %q for item %s", wantAction, item.ID)
		}
	}

	// An empty projection reads as an empty list, not an undeclared item.
	reporting := Reporting{}
	for _, item := range []string{ItemChannels, ItemSubscriptions, ItemDeliveryRecords} {
		value, ok := reporting.Read(item)
		if !ok {
			t.Fatalf("the page's item %s is not readable", item)
		}
		if _, isList := value.([]Channel); !isList && item == ItemChannels {
			t.Errorf("the channel item reads %T, want a list", value)
		}
	}
	if _, ok := reporting.Read("undeclared"); ok {
		t.Fatalf("an undeclared item reads as declared")
	}
}

// TestConfigurationSurface__disable_withdraws_page_and_classes verifies
// disabling the component withdraws the page and the classes and keeps the
// records (NOTIFY-AC-3, NOTIFY-TC-3, KOSD-C-28).
func TestConfigurationSurface__disable_withdraws_page_and_classes(t *testing.T) {
	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	if err := cluster.Install(Identifier, "oci://registry.kos.tsic.top/system/kos-notification:1.0.0", archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}
	if len(cluster.Pages()) != 1 {
		t.Fatalf("the installed component serves %d pages, want 1", len(cluster.Pages()))
	}
	if len(cluster.ObjectClasses()) != 3 {
		t.Fatalf("the installed component serves %d classes, want 3", len(cluster.ObjectClasses()))
	}
	cluster.Seed(KindDeliveryRecord, map[string]any{
		"kind": KindDeliveryRecord, "name": "record-1",
		"spec": map[string]any{"channel": "hooks", "result": ResultFailed},
	})
	if err := cluster.Disable(Identifier); err != nil {
		t.Fatalf("disable the component: %v", err)
	}
	if pages := cluster.Pages(); len(pages) != 0 {
		t.Errorf("a disabled component still serves %d pages", len(pages))
	}
	if classes := cluster.ObjectClasses(); len(classes) != 0 {
		t.Errorf("a disabled component still serves %d classes", len(classes))
	}
	if retained := cluster.Objects(KindDeliveryRecord); len(retained) != 1 {
		t.Errorf("a disabled component kept %d records, want 1", len(retained))
	}
}

// TestCredentialBoundary__channel_write_is_the_only_entry verifies the
// channel configuration is the only write entry that accepts a credential, a
// read returns only whether a credential is set, and a non-Owner write is
// refused with its reason (NOTIFY-AC-5, NOTIFY-TC-5, NOTIFY-C-5).
func TestCredentialBoundary__channel_write_is_the_only_entry(t *testing.T) {
	const channelAddress = "https://hooks.example.test/kos"
	const channelSecret = "whsec-9f2c4d7a-8e41-4b9c-9d2e-6a7b8c9d0e1f"
	const blockedSecret = "blocked-secret-value"

	objects := &objectRecorder{}
	credentials := NewMemoryCredentials()
	audit := &auditRecorder{}
	var logs bytes.Buffer
	writers := Writers{
		Objects:     objects,
		Credentials: credentials,
		Audit:       audit,
		Log:         slog.New(slog.NewTextHandler(&logs, nil)),
	}
	owner := Session{Username: "owner", Role: RoleOwner}
	ctx := context.Background()

	channel, err := writers.WriteChannel(ctx, owner, ChannelWrite{
		Name:       "hooks",
		Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
		Credential: channelSecret,
	})
	if err != nil {
		t.Fatalf("write the channel: %v", err)
	}

	configured, err := credentials.Configured(ctx, "hooks")
	if err != nil || !configured {
		t.Fatalf("the credential was not registered: configured=%v err=%v", configured, err)
	}
	if !channel.CredentialSet {
		t.Fatalf("the channel read reports no credential after one was written")
	}
	assertReadSurface(t)

	for _, role := range []Role{RoleMember, RoleGuest} {
		written := len(objects.written)
		_, err := writers.WriteChannel(ctx, Session{Username: "member", Role: role}, ChannelWrite{
			Name:       "blocked",
			Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
			Credential: blockedSecret,
		})
		rejection := &Rejection{}
		if !errors.As(err, &rejection) {
			t.Fatalf("%s write was not refused: %v", role, err)
		}
		if rejection.Code != CodeForbidden {
			t.Fatalf("%s write rejection code is %q, want %q", role, rejection.Code, CodeForbidden)
		}
		if !strings.Contains(rejection.Reason, string(KindChannel)) {
			t.Fatalf("%s write rejection names no class: %q", role, rejection.Reason)
		}
		if len(objects.written) != written {
			t.Fatalf("%s write stored %d objects", role, len(objects.written)-written)
		}
		if configured, _ := credentials.Configured(ctx, "blocked"); configured {
			t.Fatalf("%s write registered a credential", role)
		}
	}

	entries := WriteEntries()
	if len(entries) == 0 {
		t.Fatalf("the product declares no write entry")
	}
	for _, entry := range entries {
		path := strings.ToLower(entry.Path)
		if strings.Contains(path, "credential") || strings.Contains(path, "secret") {
			t.Errorf("write entry %q addresses a credential", entry.ID)
		}
		if !strings.Contains(entry.Path, KindChannel) &&
			!strings.Contains(entry.Path, KindSubscription) {
			t.Errorf("write entry %q does not address a configuration class: %s", entry.ID, entry.Path)
		}
		if entry.RequiredRole != string(RoleOwner) {
			t.Errorf("write entry %q admits %q, want the Owner only", entry.ID, entry.RequiredRole)
		}
	}
}

// TestCredentialBoundary__failed_write_leaves_no_registration verifies the
// credential and the channel object commit or fail together: a failed object
// write leaves no registration behind (NOTIFY-AC-5, NOTIFY-TC-5, KOSD-C-12).
func TestCredentialBoundary__failed_write_leaves_no_registration(t *testing.T) {
	const channelAddress = "https://hooks.example.test/kos"
	objects := &objectRecorder{}
	credentials := NewMemoryCredentials()
	ctx := context.Background()
	owner := Session{Username: "owner", Role: RoleOwner}

	// A prior successful write registers the credential the restore must put
	// back when a later write fails.
	if _, err := (Writers{Objects: objects, Credentials: credentials}).WriteChannel(ctx, owner, ChannelWrite{
		Name:       "hooks",
		Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
		Credential: "whsec-original",
	}); err != nil {
		t.Fatalf("write the channel: %v", err)
	}
	unavailable := errors.New("object store unavailable")
	failing := Writers{Objects: failingObjects{err: unavailable}, Credentials: credentials}
	if _, err := failing.WriteChannel(ctx, owner, ChannelWrite{
		Name:       "hooks",
		Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
		Credential: "whsec-rotation",
	}); !errors.Is(err, unavailable) {
		t.Fatalf("a channel write whose object store failed returned %v", err)
	}
	if configured, err := credentials.Configured(ctx, "hooks"); err != nil || !configured {
		t.Fatalf("a failed channel write dropped the existing credential: configured=%v err=%v", configured, err)
	}
	if _, err := failing.WriteChannel(ctx, owner, ChannelWrite{
		Name:       "audit",
		Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
		Credential: "whsec-audit",
	}); !errors.Is(err, unavailable) {
		t.Fatalf("a first channel write whose object store failed returned %v", err)
	}
	if configured, _ := credentials.Configured(ctx, "audit"); configured {
		t.Fatalf("a failed channel write left a credential registration")
	}
}

// TestCredentialBoundary__empty_credential_revokes_registration verifies an
// empty credential revokes the registration: the read stops reporting it
// (NOTIFY-AC-5, NOTIFY-TC-5).
func TestCredentialBoundary__empty_credential_revokes_registration(t *testing.T) {
	const channelAddress = "https://hooks.example.test/kos"
	objects := &objectRecorder{}
	credentials := NewMemoryCredentials()
	writers := Writers{Objects: objects, Credentials: credentials}
	owner := Session{Username: "owner", Role: RoleOwner}
	ctx := context.Background()

	if _, err := writers.WriteChannel(ctx, owner, ChannelWrite{
		Name:       "hooks",
		Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
		Credential: "whsec-first",
	}); err != nil {
		t.Fatalf("write the channel with a credential: %v", err)
	}
	retired, err := writers.WriteChannel(ctx, owner, ChannelWrite{
		Name: "hooks",
		Spec: ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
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
}

// TestCredentialBoundary__no_surface_carries_the_credential verifies no
// declared surface carries the credential value, and the credential renders
// redacted in every form a surface could print it (NOTIFY-AC-5, NOTIFY-TC-5).
func TestCredentialBoundary__no_surface_carries_the_credential(t *testing.T) {
	const channelAddress = "https://hooks.example.test/kos"
	const channelSecret = "whsec-9f2c4d7a-8e41-4b9c-9d2e-6a7b8c9d0e1f"

	objects := &objectRecorder{}
	credentials := NewMemoryCredentials()
	audit := &auditRecorder{}
	var logs bytes.Buffer
	writers := Writers{
		Objects:     objects,
		Credentials: credentials,
		Audit:       audit,
		Log:         slog.New(slog.NewTextHandler(&logs, nil)),
	}
	owner := Session{Username: "owner", Role: RoleOwner}
	ctx := context.Background()

	channel, err := writers.WriteChannel(ctx, owner, ChannelWrite{
		Name:       "hooks",
		Spec:       ChannelSpec{Kind: ChannelKindWebhook, Endpoint: channelAddress},
		Credential: channelSecret,
	})
	if err != nil {
		t.Fatalf("write the channel: %v", err)
	}
	subscription, err := writers.WriteSubscription(ctx, owner, SubscriptionWrite{
		Name: "apps",
		Spec: SubscriptionSpec{
			Source:   ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
			Reasons:  []string{"Failed"},
			Channels: []string{"hooks"},
		},
	})
	if err != nil {
		t.Fatalf("write the subscription: %v", err)
	}
	record := Record{
		Name: "record-1",
		Spec: RecordSpec{
			Channel: "hooks", Subscription: "apps",
			Source:  ObjectRef{Kind: "Application", Namespace: "apps", Name: "shop"},
			Attempt: 2, Result: ResultFailed, Reason: "channel answered 500",
		},
	}
	reporting := Reporting{
		Channels:      []Channel{channel},
		Subscriptions: []Subscription{subscription},
		Records:       []Record{record},
	}
	projection, ok := reporting.Read(ItemChannels)
	if !ok {
		t.Fatalf("the channel item has no projection")
	}

	surfaces := map[string]string{
		"channel object":    encode(t, objects.written),
		"delivery record":   encode(t, record),
		"log":               logs.String(),
		"audit":             encode(t, audit.entries),
		"component status":  encode(t, ComponentStatus([]Channel{channel})),
		"page projection":   encode(t, projection),
		"channel read":      encode(t, channel),
		"subscription read": encode(t, subscription),
	}
	for name, surface := range surfaces {
		if strings.Contains(surface, channelSecret) {
			t.Errorf("%s carries the credential value", name)
		}
	}

	if !strings.Contains(logs.String(), "objectName=hooks") || !strings.Contains(logs.String(), "result=succeeded") {
		t.Errorf("the write path logged no success line: %s", logs.String())
	}
	results := map[string]int{}
	for _, entry := range audit.entries {
		results[entry.Result]++
		if entry.Actor != "owner" {
			t.Errorf("audit entry carries actor %q", entry.Actor)
		}
	}
	if results["succeeded"] < 2 {
		t.Errorf("the audit stream carries %d success entries, want the channel and subscription writes", results["succeeded"])
	}

	credential := NewCredential(channelSecret)
	for _, rendered := range []string{
		fmt.Sprint(credential),
		fmt.Sprintf("%+v", credential),
		fmt.Sprintf("%#v", credential),
	} {
		if rendered != Redacted {
			t.Errorf("credential prints as %q, want %q", rendered, Redacted)
		}
	}
	encoded, err := json.Marshal(credential)
	if err != nil {
		t.Fatalf("encode the credential: %v", err)
	}
	if string(encoded) != `"`+Redacted+`"` {
		t.Errorf("credential encodes as %s", encoded)
	}
	var credentialLog bytes.Buffer
	slog.New(slog.NewTextHandler(&credentialLog, nil)).Info("delivery", "credential", credential)
	if strings.Contains(credentialLog.String(), channelSecret) {
		t.Errorf("a structured log carries the credential value")
	}
}

// assertReadSurface holds the read side to KOSD-C-14: the credential store
// reports whether a value is set and has no operation that returns it.
func assertReadSurface(t *testing.T) {
	t.Helper()
	store := reflect.TypeOf((*CredentialStore)(nil)).Elem()
	if store.NumMethod() != 2 {
		t.Fatalf("the credential store exposes %d operations, want Put and Configured", store.NumMethod())
	}
	for index := range store.NumMethod() {
		method := store.Method(index)
		switch method.Name {
		case "Put":
		case "Configured":
			if method.Type.NumOut() != 2 || method.Type.Out(0).Kind() != reflect.Bool {
				t.Fatalf("Configured returns %v, want a boolean and an error", method.Type)
			}
		default:
			t.Fatalf("the credential store exposes %q, which is not a write or a set-check", method.Name)
		}
	}
}

// listedChannelKinds reads the channel type list the configuration schema
// declares for the create entry.
func listedChannelKinds(t *testing.T) []string {
	t.Helper()
	declared, err := Validated()
	if err != nil {
		t.Fatalf("validate the declaration: %v", err)
	}
	channels, ok := declared.Configuration.Schema["channels"].(map[string]any)
	if !ok {
		t.Fatalf("the configuration schema declares no channel structure")
	}
	properties, ok := channels["properties"].(map[string]any)
	if !ok {
		t.Fatalf("the channel structure declares no properties")
	}
	kind, ok := properties["kind"].(map[string]any)
	if !ok {
		t.Fatalf("the channel structure declares no kind property")
	}
	enum, ok := kind["enum"].([]any)
	if !ok {
		t.Fatalf("the kind property declares no enum")
	}
	kinds := make([]string, 0, len(enum))
	for _, item := range enum {
		kinds = append(kinds, item.(string))
	}
	return kinds
}
