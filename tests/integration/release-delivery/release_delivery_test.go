// Package releasedelivery verifies the delivery loop the release package runs
// (NOTIFY-AC-8, NOTIFY-TC-8): the package installs with a digest-pinned
// controller runtime, the formal installation assembly renders a workload that
// runs that runtime, the Owner configures two channels and a subscription
// through the product's write path, a matched trigger delivers once to the
// reachable channel and ends the failing channel after bounded retries, and
// the private credential entry refuses a trusted but unapproved certificate,
// an unapproved destination and an incomplete request without sending
// anything.
//
// The container start and the run-kernel audit are the installation's (kosd);
// the real-install acceptance run verifies them. This package asserts the
// product loop against the installed declaration and the formal assembly
// output, and does not claim those run-time facts.
package releasedelivery

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/tsic404/kos-sdk/extension"
	"github.com/tsic404/kos-sdk/manifest"

	kosdExtension "github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/markers"
	"github.com/tsic404/kosd/pkg/write"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"

	"github.com/tsic404/kos-notification/internal/harness"
	"github.com/tsic404/kos-notification/pkg/backend"
	"github.com/tsic404/kos-notification/pkg/notification"
)

const (
	installID      = "install-5062"
	hooksSecret    = "hbqkx-2m1e8r9t-5e70-hook-secret-0x1d9a"
	auditSecret    = "ndrur-qz8-boiihmxo-audit-secret-7rk2"
	hooksUID       = "channel-uid-hooks"
	hooksVersion   = "17"
	auditUID       = "channel-uid-audit"
	auditVersion   = "9"
	unapprovedDest = "https://unapproved.example.test/hook"
	assemblyImage  = "registry.kos.tsic.top/system/kos-notification-controller@sha256:1f2e3d4c5b6a79880716253445103029f0e1d2c3b4a5968778695a4b3c2d1e0f"
)

// storedObjects is the control plane's object store as the product's write path
// sees it: an admitted channel or subscription write lands in the same state
// the delivery controller reads, so a silently dropped write cannot leave a
// pre-filled configuration behind (NOTIFY-TC-8).
type storedObjects struct {
	plane          *harness.ControlPlane
	channels       map[string]channelIdentity
	subscriptionAt time.Time
}

// channelIdentity is the immutable native identity the control plane issues for
// one channel (NOTIFY-C-10).
type channelIdentity struct {
	uid     string
	version string
}

// Put stores one admitted object in the state the controller reads.
func (o *storedObjects) Put(_ context.Context, object notification.Object) error {
	switch object.Kind {
	case notification.KindChannel:
		spec, ok := object.Spec.(notification.ChannelSpec)
		if !ok {
			return fmt.Errorf("channel %s carries %T, want a channel spec", object.Name, object.Spec)
		}
		identity, known := o.channels[object.Name]
		if !known {
			return fmt.Errorf("the control plane has no identity for channel %s", object.Name)
		}
		o.plane.AddNativeChannel(object.Name, spec, identity.uid, identity.version)
	case notification.KindSubscription:
		spec, ok := object.Spec.(notification.SubscriptionSpec)
		if !ok {
			return fmt.Errorf("subscription %s carries %T, want a subscription spec", object.Name, object.Spec)
		}
		o.plane.AddSubscription(object.Name, spec, o.subscriptionAt)
	default:
		return fmt.Errorf("the write path does not store kind %s", object.Kind)
	}
	return nil
}

// releaseFixture is one installed release with the two channels and the
// subscription NOTIFY-TC-8's first scenario configures.
type releaseFixture struct {
	release *harness.Release
	objects *storedObjects
	working *harness.Destination
	failing *harness.Destination
	source  notification.ObjectRef
}

// newReleaseFixture installs the package and configures the channels and the
// subscription as an Owner through the product's own write path.
func newReleaseFixture(t *testing.T, now time.Time) *releaseFixture {
	t.Helper()
	fixture := &releaseFixture{
		working: harness.NewDestination(),
		failing: harness.NewDestination(),
		source:  notification.ObjectRef{Kind: notification.KindApplication, Namespace: "apps", Name: "shop"},
	}
	t.Cleanup(fixture.working.Close)
	t.Cleanup(fixture.failing.Close)
	fixture.failing.SetStatus(http.StatusServiceUnavailable)

	release, err := harness.NewRelease(t.TempDir(), now)
	if err != nil {
		t.Fatalf("build the release fixture: %v", err)
	}
	t.Cleanup(release.Close)
	fixture.release = release
	release.Image = harness.ReleaseImage
	if err := release.Install(); err != nil {
		t.Fatalf("install the release package: %v", err)
	}
	fixture.objects = &storedObjects{
		plane: release.Plane,
		channels: map[string]channelIdentity{
			"hooks": {uid: hooksUID, version: hooksVersion},
			"audit": {uid: auditUID, version: auditVersion},
		},
		subscriptionAt: now.Add(-time.Hour),
	}

	// The installation approves the delivery backend and holds the two
	// channels' non-sensitive registration (KOSD-C-113). The channel objects
	// themselves are created only by the Owner's write path below.
	release.Credentials.Approve(installID)
	release.Credentials.AddChannel(harness.CredentialChannel{
		Name: "hooks", UID: hooksUID, Destination: fixture.working.URL(),
		ConfigVersion: hooksVersion, Install: installID,
	})
	release.Credentials.AddChannel(harness.CredentialChannel{
		Name: "audit", UID: auditUID, Destination: fixture.failing.URL(),
		ConfigVersion: auditVersion, Install: installID,
	})

	writers := notification.Writers{
		Objects:     fixture.objects,
		Credentials: harness.CredentialWriter{Plane: release.Credentials},
	}
	owner := notification.Session{Username: "owner", Role: notification.RoleOwner}
	for name, spec := range map[string]notification.ChannelSpec{
		"hooks": channelSpec(notification.ChannelKindWebhook, fixture.working.URL()),
		"audit": channelSpec(notification.ChannelKindWebhook, fixture.failing.URL()),
	} {
		if _, err := writers.WriteChannel(context.Background(), owner, notification.ChannelWrite{
			Name: name, Spec: spec, Credential: secretOf(name),
		}); err != nil {
			t.Fatalf("write channel %s: %v", name, err)
		}
	}
	subscriptionSpec := notification.SubscriptionSpec{
		Source: fixture.source, Reasons: []string{"Failed"}, Channels: []string{"hooks", "audit"},
	}
	if _, err := writers.WriteSubscription(context.Background(), owner, notification.SubscriptionWrite{
		Name: "apps", Spec: subscriptionSpec,
	}); err != nil {
		t.Fatalf("write the subscription: %v", err)
	}
	if err := release.Start(context.Background()); err != nil {
		t.Fatalf("start the release: %v", err)
	}
	release.Plane.AddEvent(notification.Event{
		Name: "apps/shop.1", Source: fixture.source, Reason: "Failed", LastSeen: now,
	})
	return fixture
}

// secretOf names the credential one channel is configured with.
func secretOf(channel string) string {
	if channel == "hooks" {
		return hooksSecret
	}
	return auditSecret
}

// channelSpec builds one webhook channel configuration.
func channelSpec(kind, endpoint string) notification.ChannelSpec {
	return notification.ChannelSpec{Kind: kind, Endpoint: endpoint}
}

// TestReleaseDelivery__reachable_channel_receives_once_and_failing_channel_ends_bounded
// installs the release package, configures two channels and a subscription as
// the Owner, triggers one matched event over the private endpoint, and reads the
// records and the destinations back.
func TestReleaseDelivery__reachable_channel_receives_once_and_failing_channel_ends_bounded(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newReleaseFixture(t, now)
	release := fixture.release

	// The installed package serves the record class, and its controller declares
	// the digest-pinned runtime. The fixture reports the image from the installed
	// declaration; this case does not observe a container start (KOSD-C-106,
	// KOSD-C-107). The formal renderer is checked by
	// TestReleaseAssembly__renders_the_installed_archive_runtime.
	declaration, err := release.Cluster.Manifest(notification.Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}
	controller := controllerOf(t, declaration)
	if controller.Runtime == nil || !digestPinned(controller.Runtime.Image) {
		t.Fatalf("the installed controller declares runtime %+v, want a digest-pinned image", controller.Runtime)
	}
	if release.DeclaredRuntime() != controller.Runtime.Image {
		t.Fatalf("the assembly started runtime %q, want the installed declaration's %q",
			release.DeclaredRuntime(), controller.Runtime.Image)
	}
	if len(controller.Manages) != 1 || controller.Manages[0].Kind != notification.KindDeliveryRecord {
		t.Fatalf("the installed controller manages %+v, want the delivery record class", controller.Manages)
	}
	if !release.Cluster.Serves(notification.KindDeliveryRecord) {
		t.Fatalf("the installed package does not serve the delivery record class")
	}

	// The Owner's write path really registered the credentials the private entry
	// delivers: nothing else writes them (NOTIFY-C-5).
	for name, want := range map[string]string{"hooks": hooksSecret, "audit": auditSecret} {
		if stored, found := release.Credentials.Credential(name); !found || stored != want {
			t.Fatalf("the credential of channel %s reads found=%v, want the written secret", name, found)
		}
	}

	// The delivery reads the channels the Owner wrote, not a fixture pre-fill:
	// each one is present with the native identity of its registration.
	for name, wantUID := range map[string]string{"hooks": hooksUID, "audit": auditUID} {
		channel, found, err := release.Plane.Channel(ctx, name)
		if err != nil || !found {
			t.Fatalf("the Owner-written channel %s reads found=%v, err=%v", name, found, err)
		}
		if channel.UID != wantUID {
			t.Fatalf("channel %s carries uid %q, want the Owner-written %q", name, channel.UID, wantUID)
		}
	}

	// One matched trigger starts one round per trigger; the failing channel
	// needs the bound's three rounds, so the event is triggered three times.
	for round := 1; round <= notification.DefaultMaxAttempts; round++ {
		status, body, err := release.Trigger(ctx, backend.ReconcileRequest{Resource: "events", Name: "apps/shop.1"})
		if err != nil {
			t.Fatalf("trigger round %d: %v", round, err)
		}
		if status != http.StatusNoContent {
			t.Fatalf("trigger round %d answered %d: %s", round, status, body)
		}
	}
	// One more trigger finds both deliveries settled and adds nothing.
	if status, body, err := release.Trigger(ctx, backend.ReconcileRequest{Resource: "events", Name: "apps/shop.1"}); err != nil || status != http.StatusNoContent {
		t.Fatalf("settled trigger answered %d/%v: %s", status, err, body)
	}

	working := recordsOf(t, release.Plane, "hooks", "apps", fixture.source)
	if len(working) != 1 {
		t.Fatalf("the reachable channel has %d records, want one delivery", len(working))
	}
	if working[0].Spec.Result != notification.ResultDelivered || working[0].Spec.Reason != "" {
		t.Fatalf("the reachable channel's record reads %q/%q, want a delivered attempt",
			working[0].Spec.Result, working[0].Spec.Reason)
	}
	if fixture.working.Hits() != 1 {
		t.Fatalf("the reachable channel received %d deliveries, want 1", fixture.working.Hits())
	}
	if authorization := fixture.working.Authorizations()[0]; authorization != "Bearer "+hooksSecret {
		t.Fatalf("the reachable channel received %q, want the attempt's credential", authorization)
	}

	failed := recordsOf(t, release.Plane, "audit", "apps", fixture.source)
	if len(failed) != notification.DefaultMaxAttempts {
		t.Fatalf("the failing channel has %d records, want the bound %d", len(failed), notification.DefaultMaxAttempts)
	}
	for _, record := range failed {
		if record.Spec.Result != notification.ResultFailed || record.Spec.Reason != "503" {
			t.Errorf("attempt %d reads %q/%q, want failed/503", record.Spec.Attempt, record.Spec.Result, record.Spec.Reason)
		}
	}
	if terminal := failed[len(failed)-1]; terminal.Spec.Attempt != notification.DefaultMaxAttempts {
		t.Errorf("the terminal attempt is %d, want the bound %d", terminal.Spec.Attempt, notification.DefaultMaxAttempts)
	}
	if hits := fixture.failing.Hits(); hits != notification.DefaultMaxAttempts {
		t.Errorf("the failing channel received %d attempts, want the bound %d", hits, notification.DefaultMaxAttempts)
	}
}

// controllerOf reads the delivery controller declaration.
func controllerOf(t *testing.T, declaration *manifest.ExtensionManifest) extension.ControllerDeclaration {
	t.Helper()
	for _, controller := range declaration.Contributions.Controllers {
		if controller.ID == notification.ControllerDelivery {
			return controller
		}
	}
	t.Fatalf("the installed declaration has no %s controller", notification.ControllerDelivery)
	return extension.ControllerDeclaration{}
}

// recordsOf reads one delivery's records.
func recordsOf(t *testing.T, plane *harness.ControlPlane, channel, subscription string, source notification.ObjectRef) []notification.Record {
	t.Helper()
	records, err := plane.Records(context.Background(), notification.RecordQuery{
		Channel: channel, Subscription: subscription, Source: source,
	})
	if err != nil {
		t.Fatalf("read the records of %s: %v", channel, err)
	}
	return records
}

// TestDeliveryRecordClass__declares_no_user_writer_and_refuses_every_role shows
// the product's record class has no user write policy: it declares no writer
// role for it, refuses Owner, Member and Guest, and publishes no write entry
// that addresses it. The API server's own enforcement and the audit of the
// delivery identity's native writes are the run kernel's evidence
// (KOSD-C-107, KOSD-C-108; NOTIFY-AC-8's real installation run); this case
// does not claim them.
func TestDeliveryRecordClass__declares_no_user_writer_and_refuses_every_role(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	fixture := newReleaseFixture(t, now)
	release := fixture.release

	if _, _, err := release.Trigger(ctx, backend.ReconcileRequest{Resource: "events", Name: "apps/shop.1"}); err != nil {
		t.Fatalf("trigger the event: %v", err)
	}
	// One round made one attempt on each channel; no user write added anything.
	if stored := release.Plane.StoredRecords(); len(stored) != 2 {
		t.Fatalf("the control plane holds %d records, want the round's two writes only", len(stored))
	}

	roles := notification.DeclaredObjectRoles()[notification.KindDeliveryRecord]
	if len(roles) != 0 {
		t.Fatalf("the delivery record declares the writers %v, want none", roles)
	}
	for _, role := range []notification.Role{notification.RoleOwner, notification.RoleMember, notification.RoleGuest} {
		var rejection *notification.Rejection
		err := notification.AllowWrite(notification.KindDeliveryRecord, role)
		if !errors.As(err, &rejection) || rejection.Code != notification.CodeForbidden {
			t.Fatalf("%s write returned %v, want a forbidden rejection", role, err)
		}
		if !strings.Contains(rejection.Reason, notification.KindDeliveryRecord) {
			t.Errorf("%s rejection names no class: %q", role, rejection.Reason)
		}
	}
	for _, entry := range notification.WriteEntries() {
		if strings.Contains(entry.Path, notification.ResourceDeliveryRecord) ||
			strings.Contains(entry.Path, notification.KindDeliveryRecord) {
			t.Errorf("write entry %q addresses the delivery record", entry.ID)
		}
	}
}

// TestReleaseAssembly__refuses_to_assemble_without_the_installed_runtime packs
// a package that declares no controller runtime and checks that the fixture
// refuses to assemble it: the kernel reports ControllerRuntimeMissing instead
// of running an unapproved image (KOSD-C-106). A container start is not
// observed here.
func TestReleaseAssembly__refuses_to_assemble_without_the_installed_runtime(t *testing.T) {
	release, err := harness.NewRelease(t.TempDir(), time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("build the release fixture: %v", err)
	}
	t.Cleanup(release.Close)
	if err := release.Install(); err != nil {
		t.Fatalf("install the package without a runtime: %v", err)
	}
	if err := release.Start(context.Background()); err == nil {
		t.Fatalf("the fixture assembled a backend a package never declared")
	}
}

// TestReleaseAssembly__renders_the_installed_archive_runtime drives the formal
// installation assembly with the product's real package archive: the workload
// the renderer produces runs exactly the runtime the archive's declaration
// carries, so the package-to-workload seam is checked and a fixture cannot
// substitute its own image (KOSD-C-106, KOSD-C-107). This is the renderer, not
// a container start.
func TestReleaseAssembly__renders_the_installed_archive_runtime(t *testing.T) {
	ctx := context.Background()
	notification.ControllerImage = assemblyImage
	artifact, archive, err := notification.Artifact()
	if err != nil {
		t.Fatalf("pack the release package: %v", err)
	}
	reference := harness.ReleaseReference
	verified, err := kosdExtension.Package{
		Reference: reference,
		Digest:    artifact.Digest.String(),
		Content:   archive,
	}.Verify()
	if err != nil {
		t.Fatalf("the installation verifies the product archive: %v", err)
	}
	declared := ""
	for _, controller := range verified.Declaration.Contributions.Controllers {
		if controller.ID == notification.ControllerDelivery && controller.Runtime != nil {
			declared = controller.Runtime.Image
		}
	}
	if declared != assemblyImage {
		t.Fatalf("the verified archive declares runtime %q, want %q", declared, assemblyImage)
	}

	client := assemblyCluster(t, reference, artifact.Digest.String())
	if err := kosdExtension.ReconcileControllerBackends(ctx, client, kosdExtension.ControllerBackendOptions{
		Namespace: "kos-system",
		Install:   installID,
		Artifacts: kosdExtension.MemoryArtifacts{reference: archive},
	}); err != nil {
		t.Fatalf("run the formal installation assembly: %v", err)
	}

	deployment, err := client.Resource(schema.GroupVersionResource{
		Group: "apps", Version: "v1", Resource: "deployments",
	}).Namespace("kos-system").Get(ctx, notification.Identifier+"-controller", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("read the rendered controller workload: %v", err)
	}
	containers, found, err := unstructured.NestedSlice(deployment.Object,
		"spec", "template", "spec", "containers")
	if err != nil || !found || len(containers) != 1 {
		t.Fatalf("the rendered workload carries %d containers (found=%v, err=%v), want one", len(containers), found, err)
	}
	container, ok := containers[0].(map[string]any)
	if !ok {
		t.Fatalf("the rendered container is %T, want an object", containers[0])
	}
	image, _ := container["image"].(string)
	if image != declared {
		t.Fatalf("the rendered workload runs %q, want the archive's declared %q", image, declared)
	}
	if !digestPinned(image) {
		t.Fatalf("the rendered workload image %q is not digest-pinned", image)
	}
}

// assemblyCluster builds the kernel fixture the formal assembly reads: the
// installed SystemComponent names the product archive, and the two registration
// documents exist as the install command pre-creates them (KOSD-C-116).
func assemblyCluster(t *testing.T, reference, digest string) *dynamicfake.FakeDynamicClient {
	t.Helper()
	labels := map[string]any{markers.ManagedBy: write.ManagedByValue}
	component := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "kos.tsic.top/v1beta1",
		"kind":       "SystemComponent",
		"metadata": map[string]any{
			"name":   notification.Identifier,
			"uid":    "uid-" + installID,
			"labels": labels,
		},
		"spec": map[string]any{"package": map[string]any{
			"reference": reference, "digest": digest,
		}},
		"status": map[string]any{"phase": "Ready"},
	}}
	configMaps := []runtime.Object{
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "kos-controller-runtimes", "namespace": "kos-system", "labels": labels},
			"data":     map[string]any{"controllers": "[]"},
		}},
		&unstructured.Unstructured{Object: map[string]any{
			"apiVersion": "v1", "kind": "ConfigMap",
			"metadata": map[string]any{"name": "kos-credential-bindings", "namespace": "kos-system", "labels": labels},
			"data":     map[string]any{"bindings": "[]"},
		}},
	}
	objects := append(configMaps, component)
	return dynamicfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		{Group: "kos.tsic.top", Version: "v1beta1", Resource: "systemcomponents"}:            "SystemComponentList",
		{Group: "apps", Version: "v1", Resource: "deployments"}:                              "DeploymentList",
		{Version: "v1", Resource: "services"}:                                                "ServiceList",
		{Version: "v1", Resource: "serviceaccounts"}:                                         "ServiceAccountList",
		{Version: "v1", Resource: "secrets"}:                                                 "SecretList",
		{Version: "v1", Resource: "configmaps"}:                                              "ConfigMapList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "roles"}:               "RoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "rolebindings"}:        "RoleBindingList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterroles"}:        "ClusterRoleList",
		{Group: "rbac.authorization.k8s.io", Version: "v1", Resource: "clusterrolebindings"}: "ClusterRoleBindingList",
		{Group: "authorization.k8s.io", Version: "v1", Resource: "subjectaccessreviews"}:     "SubjectAccessReviewList",
	}, objects...)
}

// TestReleaseAssembly__reads_the_runtime_from_the_installed_declaration packs
// the release image, installs it, then changes the build input: the fixture
// reports the installed declaration's runtime, not the build input. The
// listener start does not consume the image, so this case does not claim a
// container start (KOSD-C-106, KOSD-C-107).
func TestReleaseAssembly__reads_the_runtime_from_the_installed_declaration(t *testing.T) {
	release, err := harness.NewRelease(t.TempDir(), time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatalf("build the release fixture: %v", err)
	}
	t.Cleanup(release.Close)
	release.Image = harness.ReleaseImage
	if err := release.Install(); err != nil {
		t.Fatalf("install the release package: %v", err)
	}
	declaration, err := release.Cluster.Manifest(notification.Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}
	installed := controllerOf(t, declaration).Runtime
	if installed == nil || !digestPinned(installed.Image) {
		t.Fatalf("the installed declaration carries runtime %+v, want a digest-pinned image", installed)
	}
	// The build input is no longer the installed image; the fixture must report
	// the installed declaration's image, not this value.
	release.Image = "registry.example.test/injected@sha256:" + strings.Repeat("b", 64)
	if err := release.Start(context.Background()); err != nil {
		t.Fatalf("start the release: %v", err)
	}
	if got := release.DeclaredRuntime(); got != installed.Image {
		t.Fatalf("the fixture reports runtime %q, want the installed declaration's %q", got, installed.Image)
	}
}

// digestPinned reports whether image names an OCI digest instead of a tag.
func digestPinned(image string) bool {
	const marker = "@sha256:"
	at := strings.LastIndex(image, marker)
	if at <= 0 || len(image)-at-len(marker) != 64 {
		return false
	}
	for _, digit := range image[at+len(marker):] {
		if !strings.ContainsRune("0123456789abcdef", digit) {
			return false
		}
	}
	return true
}

// TestCredentialEntry__refuses_unapproved_certificate_destination_and_request
// probes the private entry with a trusted but unapproved certificate, with an
// unconfigured destination, and with an incomplete request, and checks that each
// is refused with its code, carries no credential, and sends nothing
// (NOTIFY-C-8, KOSD-C-114).
func TestCredentialEntry__refuses_unapproved_certificate_destination_and_request(t *testing.T) {
	now := time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC)
	release, err := harness.NewRelease(t.TempDir(), now)
	if err != nil {
		t.Fatalf("build the release fixture: %v", err)
	}
	t.Cleanup(release.Close)
	destination := harness.NewDestination()
	t.Cleanup(destination.Close)
	release.Credentials.Approve(installID)
	release.Credentials.AddChannel(harness.CredentialChannel{
		Name: "hooks", UID: hooksUID, Destination: destination.URL(),
		ConfigVersion: hooksVersion, Install: installID, Credential: hooksSecret,
	})
	if err := release.Credentials.Start(); err != nil {
		t.Fatalf("start the credential entry: %v", err)
	}

	cases := []struct {
		name       string
		config     *tls.Config
		attemptID  string
		body       map[string]any
		status     int
		code       string
		clientCode string
		claimed    bool
	}{
		{
			name:      "trusted but unapproved certificate",
			config:    release.Credentials.UnapprovedClient(),
			attemptID: "attempt-unapproved-certificate",
			body: map[string]any{
				"attemptID": "attempt-unapproved-certificate", "channelUID": hooksUID,
				"configVersion": hooksVersion, "destination": destination.URL(),
			},
			status:     http.StatusForbidden,
			code:       backend.CodeCredentialUseForbidden,
			clientCode: backend.CodeCredentialUseForbidden,
		},
		{
			name:      "unconfigured destination",
			config:    release.Credentials.ApprovedClient(),
			attemptID: "attempt-unconfigured-destination",
			body: map[string]any{
				"attemptID": "attempt-unconfigured-destination", "channelUID": hooksUID,
				"configVersion": hooksVersion, "destination": unapprovedDest,
			},
			status:     http.StatusConflict,
			code:       backend.CodeCredentialTargetMismatch,
			clientCode: backend.CodeCredentialTargetMismatch,
			claimed:    true,
		},
		{
			name:      "incomplete request",
			config:    release.Credentials.ApprovedClient(),
			attemptID: "attempt-incomplete-request",
			body: map[string]any{
				"attemptID": "attempt-incomplete-request", "channelUID": hooksUID,
				"configVersion": hooksVersion,
			},
			status: http.StatusBadRequest,
			code:   backend.CodeCredentialRequestInvalid,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			status, body := probe(t, rawClient(test.config), release.Credentials.URL()+backend.CredentialUsePath, test.body)
			if status != test.status {
				t.Fatalf("the entry answered %d, want %d: %s", status, test.status, body)
			}
			answer := map[string]string{}
			if err := json.Unmarshal(body, &answer); err != nil {
				t.Fatalf("the refusal is not a JSON object: %s", body)
			}
			if len(answer) != 1 || answer["code"] != test.code {
				t.Fatalf("the refusal carries %v, want only the code %q", answer, test.code)
			}
			if bytes.Contains(body, []byte(hooksSecret)) {
				t.Fatalf("the refusal carries the channel credential: %s", body)
			}
			claimed := contains(release.Credentials.IssuedAttempts(), test.attemptID)
			if claimed != test.claimed {
				t.Fatalf("the attempt is claimed=%v, want %v", claimed, test.claimed)
			}

			// The product's own client maps the same refusal onto the stable code
			// the attempt record carries (NOTIFY-C-12).
			if test.clientCode != "" {
				client, err := backend.NewCredentialUseClient(release.Credentials.URL(), test.config)
				if err != nil {
					t.Fatalf("build the credential client: %v", err)
				}
				_, err = client.Use(context.Background(), backend.CredentialUseRequest{
					AttemptID: test.attemptID + "-client", ChannelUID: hooksUID,
					ConfigVersion: hooksVersion, Destination: fmt.Sprint(test.body["destination"]),
				})
				var failure *backend.CredentialError
				if !errors.As(err, &failure) || failure.Code != test.clientCode {
					t.Fatalf("the client returned %v, want %q", err, test.clientCode)
				}
			}
		})
	}
	if hits := release.Credentials.Hits(); hits != len(cases)+2 {
		t.Fatalf("the entry handled %d requests, want %d", hits, len(cases)+2)
	}
}

// rawClient builds one HTTP client with the fixture's TLS identity.
func rawClient(config *tls.Config) *http.Client {
	return &http.Client{
		Timeout:   10 * time.Second,
		Transport: &http.Transport{TLSClientConfig: config},
	}
}

// probe posts one JSON body to the entry and returns the answer.
func probe(t *testing.T, client *http.Client, address string, body map[string]any) (int, []byte) {
	t.Helper()
	encoded, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode the request: %v", err)
	}
	request, err := http.NewRequest(http.MethodPost, address, bytes.NewReader(encoded))
	if err != nil {
		t.Fatalf("build the request: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("post the credential request: %v", err)
	}
	defer response.Body.Close()
	answer, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	if err != nil {
		t.Fatalf("read the answer: %v", err)
	}
	return response.StatusCode, answer
}

// contains reports whether the list holds the value.
func contains(values []string, value string) bool {
	for _, candidate := range values {
		if candidate == value {
			return true
		}
	}
	return false
}
