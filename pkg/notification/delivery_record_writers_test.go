package notification_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"io"
	"slices"
	"testing"

	"github.com/tsic404/kos-sdk/packaging"
	kosdAccess "github.com/tsic404/kosd/pkg/access"
	kosdControlplane "github.com/tsic404/kosd/pkg/controlplane"
	kosdExtension "github.com/tsic404/kosd/pkg/extension"
	"github.com/tsic404/kosd/pkg/write"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// installedDeliveryComponent reads the package's declaration the way the
// kernel does: it takes the manifest out of the shipped archive and parses it
// with the kernel's own reader, so a test proves what an installation loads,
// not what Manifest() builds in memory.
func installedDeliveryComponent(t *testing.T) kosdExtension.InstalledComponent {
	t.Helper()
	_, archive, err := notification.Artifact()
	if err != nil {
		t.Fatalf("build the package: %v", err)
	}
	declaration, err := kosdExtension.Parse(packageManifest(t, archive))
	if err != nil {
		t.Fatalf("the kernel refuses the packaged declaration: %v", err)
	}
	loaded, err := declaration.Load()
	if err != nil {
		t.Fatalf("load the packaged declaration: %v", err)
	}
	return kosdExtension.InstalledComponent{
		Name: notification.Identifier, Phase: kosdExtension.PhaseReady,
		Digest: "sha256:test", Loaded: loaded,
	}
}

// packageManifest returns the manifest entry the package archive carries.
func packageManifest(t *testing.T, archive []byte) []byte {
	t.Helper()
	decompressed, err := gzip.NewReader(bytes.NewReader(archive))
	if err != nil {
		t.Fatalf("open the package archive: %v", err)
	}
	defer decompressed.Close()
	reader := tar.NewReader(decompressed)
	for {
		header, err := reader.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("read the package archive: %v", err)
		}
		if header.Name != packaging.ManifestEntry {
			continue
		}
		content, err := io.ReadAll(reader)
		if err != nil {
			t.Fatalf("read the package manifest: %v", err)
		}
		return content
	}
	t.Fatalf("the package carries no %s", packaging.ManifestEntry)
	return nil
}

// TestDeliveryRecordDeclaration__allows_no_session_role_to_write pins the
// defect that let an Owner write delivery records through the control plane:
// the class carries a declared, empty writer set. Omission is a different
// declaration and falls to C-59's Owner default (KOSD-C-18, KOSD-C-59,
// NOTIFY-C-3; ADR-039).
func TestDeliveryRecordDeclaration__allows_no_session_role_to_write(t *testing.T) {
	component := installedDeliveryComponent(t)
	writers, declared := component.ObjectWriters(notification.APIGroup, notification.KindDeliveryRecord)
	if !declared {
		t.Fatalf("the delivery record declares no writer set; C-59's default makes the global Owner its writer")
	}
	if len(writers) != 0 {
		t.Errorf("the delivery record names the session writers %v; no session role may write it", writers)
	}
	for _, role := range []notification.Role{notification.RoleOwner, notification.RoleMember, notification.RoleGuest} {
		if component.AllowsWrite(notification.APIGroup, notification.KindDeliveryRecord, write.Role(role)) {
			t.Errorf("%s may write a delivery record through the control plane", role)
		}
	}
	// The empty set is per class: the configuration classes keep their Owner
	// writer (NOTIFY-C-1).
	for _, kind := range []string{notification.KindChannel, notification.KindSubscription} {
		if !component.AllowsWrite(notification.APIGroup, kind, write.RoleOwner) {
			t.Errorf("the Owner may no longer write %s", kind)
		}
	}
	// The delivery controller's own path is outside the session writer set:
	// its declaration still serves the record class and keeps the read scope
	// the kernel authorizes it with (KOSD-C-20, NOTIFY-C-3).
	controllers := component.Loaded.Contributions.Controllers
	if len(controllers) != 1 {
		t.Fatalf("the declaration names %d controllers, want the delivery controller", len(controllers))
	}
	record := kosdExtension.GroupKind{Group: notification.APIGroup, Kind: notification.KindDeliveryRecord}
	if !slices.Contains(controllers[0].Manages, record) {
		t.Errorf("the delivery controller manages %v; it no longer serves the delivery record", controllers[0].Manages)
	}
	declaredRead := false
	for _, permission := range component.Loaded.Permissions {
		if permission.Contribution == notification.ControllerDelivery &&
			slices.Contains(permission.ReadScope.Kinds, record) {
			declaredRead = true
		}
	}
	if !declaredRead {
		t.Errorf("the delivery controller no longer declares reading the delivery record")
	}
}

// TestDeliveryRecordWrites__are_refused_for_every_session_verb drives the
// kernel's authorization seam with the declaration the package ships: a create,
// rewrite or delete a session submits is refused at the class before anything
// is stored (NOTIFY-C-3, KOSD-C-59).
func TestDeliveryRecordWrites__are_refused_for_every_session_verb(t *testing.T) {
	component := installedDeliveryComponent(t)
	policy := &kosdAccess.Policy{Extensions: declarationRoles{component: component}}
	ref := kosdControlplane.ObjectRef{
		Group: notification.APIGroup, Kind: notification.KindDeliveryRecord, Name: "delivery-1-1",
	}
	object := map[string]any{
		"metadata": map[string]any{"name": ref.Name},
		"spec":     map[string]any{},
	}
	for _, role := range []notification.Role{notification.RoleOwner, notification.RoleMember, notification.RoleGuest} {
		for _, verb := range []kosdControlplane.Verb{
			kosdControlplane.VerbCreate, kosdControlplane.VerbUpdate, kosdControlplane.VerbDelete,
		} {
			request := kosdControlplane.Request{Verb: verb, Ref: ref}
			if verb != kosdControlplane.VerbDelete {
				request.Object = object
			}
			grant, err := policy.Decide(context.Background(),
				kosdAccess.Session{Username: string(role), Role: write.Role(role)}, request)
			if err == nil {
				t.Fatalf("%s %s of a delivery record was admitted (grant %+v)", role, verb, grant)
			}
			if grant.Extension != notification.Identifier {
				t.Errorf("%s %s was judged against extension %q, want %q",
					role, verb, grant.Extension, notification.Identifier)
			}
		}
	}
}

// declarationRoles is the kernel's extension-role lookup backed by one
// installed declaration. An extension object write only consults ObjectWriters
// and DeclaredBy; the read and application lookups stay empty because no write
// uses them.
type declarationRoles struct {
	component kosdExtension.InstalledComponent
}

func (d declarationRoles) ObjectWriters(group, kind string) ([]write.Role, bool) {
	return d.component.ObjectWriters(group, kind)
}

func (d declarationRoles) DeclaredBy(group, kind string) (string, bool) {
	if _, ok := d.component.Class(group, kind); ok {
		return d.component.Loaded.Identifier, true
	}
	return "", false
}

func (declarationRoles) ReadScopes(string) []kosdAccess.DeclaredRead { return nil }

func (declarationRoles) AppInstall(string, string) (kosdAccess.AppInstall, bool) {
	return kosdAccess.AppInstall{}, false
}

func (declarationRoles) AppOrigin(string, string) (string, bool) { return "", false }
