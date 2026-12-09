package notification

import (
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"

	sdk "github.com/tsic404/kos-sdk/extension"
	"github.com/tsic404/kos-sdk/manifest"
	kosd "github.com/tsic404/kosd/pkg/extension"
)

// TestInstallAndUninstall__contributions_appear_and_are_withdrawn verifies
// installing the package makes its declared contributions appear one-to-one,
// uninstalling withdraws them and keeps the data its declaration retains, and
// the kernel surface does not change (KOSD-AC-72, KOSD-TC-155).
func TestInstallAndUninstall__contributions_appear_and_are_withdrawn(t *testing.T) {
	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	before := cluster.Surface()

	if err := cluster.Install(Identifier, installReference, archive, artifact.Digest.String()); err != nil {
		t.Fatalf("install the package: %v", err)
	}
	installed := cluster.Surface()

	declaration, err := cluster.Manifest(Identifier)
	if err != nil {
		t.Fatalf("read the installed declaration: %v", err)
	}

	if !slices.ContainsFunc(declaration.Retention, func(entry manifest.Retention) bool {
		return entry.Resource == KindDeliveryRecord && entry.Keep
	}) {
		t.Fatalf("the delivery record is not declared kept on uninstall: %+v", declaration.Retention)
	}

	classes := cluster.ObjectClasses()
	if len(classes) != len(declaration.Contributions.ObjectClasses) || len(classes) != 3 {
		t.Fatalf("the component serves %d classes, the declaration names %d",
			len(classes), len(declaration.Contributions.ObjectClasses))
	}
	for index, class := range classes {
		declared := declaration.Contributions.ObjectClasses[index]
		if !reflect.DeepEqual(class, declared) {
			t.Errorf("served class %d is %+v, declared %+v", index, class, declared)
		}
		if class.Group != APIGroup || !slices.Equal(class.Versions, []string{ObjectVersion}) {
			t.Errorf("class %s is served from %s/%s", class.Kind, class.Group, class.Versions)
		}
	}
	served := map[string]bool{}
	for _, class := range classes {
		served[class.Kind] = true
	}
	for _, kind := range []string{KindChannel, KindSubscription, KindDeliveryRecord} {
		if !served[kind] {
			t.Errorf("class %s is not served", kind)
		}
	}

	pages := cluster.Pages()
	if len(pages) != len(declaration.Contributions.Pages) || len(pages) != 1 {
		t.Fatalf("the component serves %d pages, the declaration names %d",
			len(pages), len(declaration.Contributions.Pages))
	}
	assertPageAcceptedByFramework(t, pages[0])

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
	if err := cluster.Enable(Identifier); err != nil {
		t.Fatalf("enable the component: %v", err)
	}

	residuals, err := cluster.Uninstall(Identifier)
	if err != nil {
		t.Fatalf("uninstall the component: %v", err)
	}
	if pages := cluster.Pages(); len(pages) != 0 {
		t.Errorf("an uninstalled component still serves %d pages", len(pages))
	}
	if classes := cluster.ObjectClasses(); len(classes) != 0 {
		t.Errorf("an uninstalled component still serves %d classes", len(classes))
	}
	if len(residuals) != 1 || residuals[0].Kind != KindDeliveryRecord {
		t.Fatalf("the residual list is %+v, want the retained delivery record", residuals)
	}
	if name, _ := residuals[0].Object["name"].(string); name != "record-1" {
		t.Errorf("the residual carries %q, want record-1", name)
	}

	if !reflect.DeepEqual(before.CoreKinds, installed.CoreKinds) {
		t.Errorf("the kernel kind set changed: %v -> %v", before.CoreKinds, installed.CoreKinds)
	}
	if len(installed.Capabilities) != 0 {
		t.Errorf("the package contributes capabilities: %v", installed.Capabilities)
	}
	for _, class := range classes {
		for _, core := range sdk.CoreObjectKinds {
			if class.Kind == core {
				t.Errorf("the package declares the kernel kind %s", core)
			}
		}
	}
	if !reflect.DeepEqual(installed.ControllerScope,
		[]string{ControllerDelivery + ":" + APIGroup + "/" + KindDeliveryRecord}) {
		t.Errorf("the controller write scope is %v", installed.ControllerScope)
	}
	withdrawn := cluster.Surface()
	if len(withdrawn.ControllerScope) != 0 {
		t.Errorf("an uninstalled component keeps the controller scope %v", withdrawn.ControllerScope)
	}
}

// TestInstallAndUninstall__digest_mismatch_is_refused verifies a package whose
// digest does not match is refused and nothing appears (KOSD-C-17).
func TestInstallAndUninstall__digest_mismatch_is_refused(t *testing.T) {
	_, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	cluster := NewCluster()
	wrong := "sha256:" + strings.Repeat("0", 64)
	err = cluster.Install(Identifier, installReference, archive, wrong)
	if err == nil {
		t.Fatalf("a package whose digest does not match was installed")
	}
	if !strings.Contains(err.Error(), "digest") {
		t.Errorf("the refusal does not name the digest: %v", err)
	}
	if pages := cluster.Pages(); len(pages) != 0 {
		t.Errorf("a refused install served %d pages", len(pages))
	}
	if classes := cluster.ObjectClasses(); len(classes) != 0 {
		t.Errorf("a refused install served %d classes", len(classes))
	}
}

// TestInstallAndUninstall__kernel_reads_the_package verifies the kernel's
// package path over this product's artifact: the digest the install request
// names covers the archive, the declaration parses, and every contribution
// loads without a class problem (KOSD-C-17, KOSD-AC-72).
func TestInstallAndUninstall__kernel_reads_the_package(t *testing.T) {
	artifact, archive, err := Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}

	installed := kosd.Package{Reference: installReference, Digest: artifact.Digest.String(), Content: archive}
	read, err := installed.Verify()
	if err != nil {
		t.Fatalf("the kernel refused the package: %v", err)
	}
	if read.Digest != artifact.Digest.String() {
		t.Fatalf("the kernel reads the digest %q, the package carries %q", read.Digest, artifact.Digest)
	}

	loaded, err := read.Declaration.Load()
	if err != nil {
		t.Fatalf("the kernel refused the declaration: %v", err)
	}
	if len(loaded.Problems) != 0 {
		t.Fatalf("the kernel reports class problems: %+v", loaded.Problems)
	}
	if loaded.Identifier != Identifier {
		t.Errorf("the kernel loaded the identifier %q", loaded.Identifier)
	}
	if len(loaded.Contributions.ObjectClasses) != 3 || len(loaded.Contributions.Controllers) != 1 {
		t.Errorf("the kernel loaded %d classes and %d controllers, want 3 and 1",
			len(loaded.Contributions.ObjectClasses), len(loaded.Contributions.Controllers))
	}
	if len(loaded.Contributions.Pages) != 1 {
		t.Errorf("the kernel loaded %d pages, want 1", len(loaded.Contributions.Pages))
	}
	if !slices.ContainsFunc(loaded.Retention, func(entry kosd.Retention) bool {
		return entry.Resource == KindDeliveryRecord && entry.Keep
	}) {
		t.Errorf("the kernel carries the retention %+v", loaded.Retention)
	}
}

// TestInstallAndUninstall__framework_range_admits_served_versions verifies the
// declared target range admits the framework version the kernel serves
// (KOSD-C-16).
func TestInstallAndUninstall__framework_range_admits_served_versions(t *testing.T) {
	constraint, err := kosd.ParseConstraint(FrameworkVersion)
	if err != nil {
		t.Fatalf("the declared framework range does not parse: %v", err)
	}
	for _, version := range kosd.SupportedFrameworks() {
		if !constraint.Allows(version) {
			t.Errorf("the declared range %q does not admit the served framework %s",
				FrameworkVersion, version)
		}
	}
}

// assertPageAcceptedByFramework decodes the declared page into the framework's
// page type and runs it through the kernel's page validator.
func assertPageAcceptedByFramework(t *testing.T, declared map[string]any) {
	t.Helper()
	encoded, err := json.Marshal(declared)
	if err != nil {
		t.Fatalf("encode the declared page: %v", err)
	}
	var page kosd.Page
	if err := json.Unmarshal(encoded, &page); err != nil {
		t.Fatalf("the declared page is not the framework's page shape: %v", err)
	}
	if page.ID != PageNotification {
		t.Fatalf("the page decodes with id %q", page.ID)
	}
	if len(page.Items) != 3 || len(page.Actions) != 6 {
		t.Fatalf("the page decodes with %d items and %d actions, want 3 and 6", len(page.Items), len(page.Actions))
	}
	declaration := kosd.Declaration{
		Identifier: Identifier,
		Version:    Version,
		Contributions: kosd.Contributions{
			Pages: []kosd.Page{page},
		},
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("the kernel rejected the declaration: %v", err)
	}
	for _, problem := range loaded.Problems {
		if problem.Class == kosd.ClassPages {
			t.Fatalf("the kernel rejected the page: %v", problem.Items)
		}
	}
	if len(loaded.Contributions.Pages) != 1 {
		t.Fatalf("the kernel loaded %d pages, want 1", len(loaded.Contributions.Pages))
	}
}
