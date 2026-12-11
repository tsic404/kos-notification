package notification

import (
	"slices"
	"sort"
	"testing"

	"github.com/tsic404/kos-sdk/extension"
	"github.com/tsic404/kos-sdk/manifest"
)

// TestManifestUsesTheFrameworkFieldSet checks the declaration's closed field
// set and every contribution the product claims (KOSD-C-18, SDK-C-3).
func TestManifestUsesTheFrameworkFieldSet(t *testing.T) {
	declared := sortedKeys(Manifest())
	expected := append([]string(nil), manifest.ExtensionManifestFields...)
	sort.Strings(expected)
	if !slices.Equal(declared, expected) {
		t.Fatalf("the declaration carries %v, the framework fixes %v", declared, expected)
	}

	checked, err := Validated()
	if err != nil {
		t.Fatalf("the declaration is invalid: %v", err)
	}
	if checked.Identifier != Identifier || checked.Version != Version {
		t.Fatalf("the declaration identifies %s@%s", checked.Identifier, checked.Version)
	}
	if checked.APIGroup != APIGroup || checked.FrameworkVersion != FrameworkVersion {
		t.Errorf("the declaration targets %q on framework %q", checked.APIGroup, checked.FrameworkVersion)
	}

	if len(checked.Contributions.ObjectClasses) != 3 {
		t.Fatalf("the declaration names %d object classes, want 3", len(checked.Contributions.ObjectClasses))
	}
	for _, class := range checked.Contributions.ObjectClasses {
		if class.Group != APIGroup || !slices.Equal(class.Versions, []string{ObjectVersion}) {
			t.Errorf("class %s is declared as %s/%s", class.Kind, class.Group, class.Versions)
		}
		if class.Namespaced || class.Resource == "" {
			t.Errorf("class %s is declared namespaced=%v with resource %q", class.Kind, class.Namespaced, class.Resource)
		}
		if slices.Contains(extension.CoreObjectKinds, class.Kind) {
			t.Errorf("class %s is a kernel kind", class.Kind)
		}
	}

	if len(checked.Contributions.Controllers) != 1 {
		t.Fatalf("the declaration names %d controllers, want 1", len(checked.Contributions.Controllers))
	}
	controller := checked.Contributions.Controllers[0]
	if controller.ID != ControllerDelivery {
		t.Errorf("the controller is named %q", controller.ID)
	}
	if !slices.Equal(controller.Manages, []extension.GroupKind{{Group: APIGroup, Kind: KindDeliveryRecord}}) {
		t.Errorf("the controller serves %+v", controller.Manages)
	}
	if !slices.Equal(controller.Scope.Groups, []string{APIGroup}) ||
		len(controller.Scope.Kinds) != 0 || len(controller.Scope.Namespaces) != 0 {
		t.Errorf("the controller scope is %+v, want the extension's own group alone", controller.Scope)
	}

	// The declared writers are per contribution: channels and subscriptions are
	// the Owner's, and the record class carries the declared empty set, so no
	// session role writes it. Omission would be a different declaration and
	// would fall to C-59's Owner default (KOSD-C-18, KOSD-C-59, NOTIFY-C-1,
	// NOTIFY-C-3; ADR-039).
	writers := map[string][]manifest.Role{}
	declaredWriters := map[string]bool{}
	for _, permission := range checked.Permissions {
		if permission.ObjectWriters == nil {
			continue
		}
		writers[permission.Contribution] = permission.ObjectWriters
		declaredWriters[permission.Contribution] = true
	}
	if !slices.Equal(writers[KindChannel], []manifest.Role{manifest.RoleOwner}) {
		t.Errorf("the channel writers are %v", writers[KindChannel])
	}
	if !slices.Equal(writers[KindSubscription], []manifest.Role{manifest.RoleOwner}) {
		t.Errorf("the subscription writers are %v", writers[KindSubscription])
	}
	if !declaredWriters[KindDeliveryRecord] {
		t.Errorf("the delivery record omits its writer set; C-59's default would let the global Owner write it")
	}
	if named := writers[KindDeliveryRecord]; len(named) != 0 {
		t.Errorf("the delivery record names the user writers %v; no user role may write it", named)
	}

	// The controller reads the core event stream and the extension's own
	// classes; the core group is the empty string, never an invented name
	// (KOSD-C-64, NOTIFY-C-2).
	var delivery *manifest.ExtensionPermission
	for index := range checked.Permissions {
		if checked.Permissions[index].Contribution == ControllerDelivery {
			delivery = &checked.Permissions[index]
		}
	}
	if delivery == nil {
		t.Fatalf("the delivery controller declares no read scope")
	}
	if !slices.Equal(delivery.ReadScope.Groups, []string{APIGroup, ""}) {
		t.Errorf("the delivery read groups are %q, want the extension group and the core group", delivery.ReadScope.Groups)
	}
	for _, kind := range []extension.GroupKind{
		{Kind: CoreKindEvent},
		{Group: APIGroup, Kind: KindChannel},
		{Group: APIGroup, Kind: KindSubscription},
		{Group: APIGroup, Kind: KindDeliveryRecord},
	} {
		if !slices.Contains(delivery.ReadScope.Kinds, kind) {
			t.Errorf("the delivery controller does not declare reading %+v", kind)
		}
	}
	for _, kind := range delivery.ReadScope.Kinds {
		if kind.Kind == CoreKindEvent && kind.Group != "" {
			t.Errorf("the event read names the group %q; the core group is empty", kind.Group)
		}
	}

	if len(checked.Configuration.StatusWriters) != 0 {
		t.Errorf("the declaration lets the roles %v write extension object status", checked.Configuration.StatusWriters)
	}
	for _, condition := range []string{ConditionReconciled, ConditionDeliveryFailed} {
		if !slices.Contains(checked.Configuration.Conditions, condition) {
			t.Errorf("the declared conditions %v omit %s", checked.Configuration.Conditions, condition)
		}
	}

	// The credential is a write-only sensitive field of the channel structure,
	// so no form reads it back (KOSD-C-14).
	channels, ok := checked.Configuration.Schema["channels"].(map[string]any)
	if !ok {
		t.Fatalf("the configuration schema declares no channel structure")
	}
	properties, ok := channels["properties"].(map[string]any)
	if !ok {
		t.Fatalf("the channel structure declares no properties")
	}
	credential, ok := properties["credential"].(map[string]any)
	if !ok {
		t.Fatalf("the channel structure declares no credential")
	}
	if credential["sensitive"] != true || credential["writeOnly"] != true {
		t.Errorf("the credential field is %v, want sensitive and write-only", credential)
	}

	if len(checked.Retention) != 3 {
		t.Fatalf("the declaration names %d retention entries, want one per class", len(checked.Retention))
	}
	for _, kind := range []string{KindChannel, KindSubscription, KindDeliveryRecord} {
		entry, found := retentionOf(checked.Retention, kind)
		if !found || !entry.Keep {
			t.Errorf("class %s is declared %+v on uninstall, want it kept", kind, entry)
		}
	}

	if checked.Contributions.Capabilities != nil ||
		len(checked.Contributions.Settings) != 0 ||
		len(checked.Contributions.Apps) != 0 {
		t.Errorf("the declaration contributes a class the product does not ship")
	}
	if len(checked.Contributions.Pages) != 1 {
		t.Errorf("the declaration names %d pages, want 1", len(checked.Contributions.Pages))
	}
}

// TestDeliveryReadScope__declares_the_application_kind_its_state_trigger_reads
// pins the state trigger's read grant: the delivery controller reads the
// kernel's Application class for the observed conditions that trigger a
// delivery, and an undeclared class is granted nothing, so the release
// declaration must name it exactly (KOSD-C-118, NOTIFY-C-2).
func TestDeliveryReadScope__declares_the_application_kind_its_state_trigger_reads(t *testing.T) {
	checked, err := Validated()
	if err != nil {
		t.Fatalf("validate the declaration: %v", err)
	}
	var delivery *manifest.ExtensionPermission
	for index := range checked.Permissions {
		if checked.Permissions[index].Contribution == ControllerDelivery {
			delivery = &checked.Permissions[index]
		}
	}
	if delivery == nil {
		t.Fatalf("the delivery controller declares no read scope")
	}
	wanted := extension.GroupKind{Group: SourceGroup, Kind: KindApplication}
	if !slices.Contains(delivery.ReadScope.Kinds, wanted) {
		t.Fatalf("the delivery controller does not declare reading %+v", wanted)
	}
}

// retentionOf reads the entry covering one class kind.
func retentionOf(declared []manifest.Retention, kind string) (manifest.Retention, bool) {
	for _, entry := range declared {
		if entry.Resource == kind {
			return entry, true
		}
	}
	return manifest.Retention{}, false
}

// sortedKeys returns a record's keys in order.
func sortedKeys(record map[string]any) []string {
	keys := make([]string, 0, len(record))
	for key := range record {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// TestPackageDeclaresControllerObservationSet verifies NOTIFY-C-2's trigger
// source: the delivery controller observes channel and subscription changes,
// while it manages only the delivery record.
func TestPackageDeclaresControllerObservationSet(t *testing.T) {
	declared, err := Validated()
	if err != nil {
		t.Fatalf("validate the declaration: %v", err)
	}
	controller := declared.Contributions.Controllers[0]
	want := []extension.GroupKind{
		{Group: APIGroup, Kind: KindChannel},
		{Group: APIGroup, Kind: KindSubscription},
	}
	if !slices.Equal(controller.Observes, want) {
		t.Fatalf("the controller observes %+v, want %+v", controller.Observes, want)
	}
	if !slices.Equal(controller.Manages, []extension.GroupKind{{Group: APIGroup, Kind: KindDeliveryRecord}}) {
		t.Fatalf("observing a class must not make it managed: %+v", controller.Manages)
	}
}

// TestPackageDeclaresPinnedRuntimeImage verifies the release handoff: with the
// packer's digest-pinned image the declaration carries it, and without it the
// package declares no runtime rather than an unapproved one.
func TestPackageDeclaresPinnedRuntimeImage(t *testing.T) {
	const image = "registry.kos.tsic.top/system/kos-notification-controller@sha256:" +
		"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	previous := ControllerImage
	t.Cleanup(func() { ControllerImage = previous })

	ControllerImage = ""
	declared, err := Validated()
	if err != nil {
		t.Fatalf("validate the package without a runtime image: %v", err)
	}
	if declared.Contributions.Controllers[0].Runtime != nil {
		t.Fatalf("a package packed without an image declared %+v", declared.Contributions.Controllers[0].Runtime)
	}

	ControllerImage = image
	declared, err = Validated()
	if err != nil {
		t.Fatalf("validate the package with a pinned image: %v", err)
	}
	if runtime := declared.Contributions.Controllers[0].Runtime; runtime == nil || runtime.Image != image {
		t.Fatalf("the runtime declaration reads %+v, want %q", runtime, image)
	}
}
