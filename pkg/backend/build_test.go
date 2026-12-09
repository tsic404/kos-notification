package backend

import (
	"crypto/x509"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
)

// writeKubeconfig writes one readable kubeconfig and returns its path.
func writeKubeconfig(t *testing.T) string {
	t.Helper()
	kubeconfig := `apiVersion: v1
kind: Config
clusters:
- cluster:
    server: https://127.0.0.1:6443
  name: test
contexts:
- context:
    cluster: test
    user: test
  name: test
current-context: test
users:
- name: test
  user:
    token: test-token
`
	return writeFile(t, t.TempDir(), "kubeconfig", []byte(kubeconfig))
}

// TestBuild__rejects_missing_tls_material verifies the assembly refuses to
// build an endpoint that cannot authenticate the control plane (KOSD-C-113).
func TestBuild__rejects_missing_tls_material(t *testing.T) {
	if _, err := Build(ServerConfig{}, "", "", "", nil); err == nil {
		t.Fatal("Build accepted an empty identity and control plane")
	}
}

// TestBuild__wires_the_endpoint_from_the_control_plane_identity_and_kubeconfig
// verifies the command's assembly produces a serving endpoint from the approved
// identity and a native reader, without a cluster (KOSD-C-106, KOSD-C-113).
func TestBuild__wires_the_endpoint_from_the_control_plane_identity_and_kubeconfig(t *testing.T) {
	authority := newTestAuthority(t)
	files := authority.files(t, "backend", []x509.ExtKeyUsage{
		x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth,
	})
	server, err := Build(ServerConfig{
		Address:  "127.0.0.1:0",
		TLSCert:  files.certFile,
		TLSKey:   files.keyFile,
		ClientCA: files.caFile,
	}, "https://control-plane.example.test", files.caFile, writeKubeconfig(t),
		slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if err != nil {
		t.Fatalf("Build = %v", err)
	}
	if server == nil {
		t.Fatal("Build returned no server")
	}
	if server.Ready() {
		t.Fatal("the built endpoint reported ready before it served")
	}
}

// TestBuild__rejects_a_control_plane_url_the_credential_client_cannot_use
// verifies the assembly fails instead of building a client toward a plaintext
// control plane (KOSD-C-113).
func TestBuild__rejects_a_control_plane_url_the_credential_client_cannot_use(t *testing.T) {
	authority := newTestAuthority(t)
	files := authority.files(t, "backend", []x509.ExtKeyUsage{
		x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth,
	})
	_, err := Build(ServerConfig{
		Address:  "127.0.0.1:0",
		TLSCert:  files.certFile,
		TLSKey:   files.keyFile,
		ClientCA: files.caFile,
	}, "http://control-plane.example.test", files.caFile, writeKubeconfig(t), nil)
	if err == nil {
		t.Fatal("Build accepted a plaintext control plane URL")
	}
}

// TestNativeReader__builds_a_reader_from_a_kubeconfig verifies the native
// client and its discovery mapper are assembled from the named identity
// (KOSD-C-107).
func TestNativeReader__builds_a_reader_from_a_kubeconfig(t *testing.T) {
	reader, err := NativeReader(writeKubeconfig(t))
	if err != nil {
		t.Fatalf("NativeReader = %v", err)
	}
	if reader == nil || reader.Client == nil || reader.Mapper == nil {
		t.Fatalf("NativeReader = %+v, want a client and a mapper", reader)
	}
}

// TestNativeReader__rejects_an_unreadable_kubeconfig verifies a missing
// identity is an error, not a nil reader (KOSD-C-107).
func TestNativeReader__rejects_an_unreadable_kubeconfig(t *testing.T) {
	if _, err := NativeReader(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Fatal("NativeReader accepted a missing kubeconfig")
	}
}

// TestClusterConfig__requires_an_in_cluster_identity_when_no_kubeconfig_is_named
// verifies the empty flag falls back to the in-cluster identity and fails
// outside a cluster rather than inventing one (KOSD-C-107).
func TestClusterConfig__requires_an_in_cluster_identity_when_no_kubeconfig_is_named(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
	if _, err := clusterConfig(""); err == nil {
		t.Fatal("clusterConfig accepted an empty in-cluster identity")
	}
}
