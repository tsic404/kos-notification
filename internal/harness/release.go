package harness

import (
	"bytes"
	"context"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsic404/kos-notification/pkg/backend"
	"github.com/tsic404/kos-notification/pkg/notification"
)

// ReleaseReference is the package address a release installation names.
const ReleaseReference = "oci://registry.kos.tsic.top/system/kos-notification:1.0.0"

// ReleaseImage is the digest-pinned controller runtime a release package
// declares (KOSD-C-106).
const ReleaseImage = "registry.kos.tsic.top/system/kos-notification-controller@sha256:6f1f6d9c0f0b52b2c4d0f0c3a1c5a0e0b9a4f0d8e7c6b5a4938271605f4e3d2c"

// Release is one installed notification extension with the control plane it
// reads and writes, the private credential entry it requests, and its own
// delivery backend. The package is installed by the kernel fixture; the
// delivery backend is assembled only from the controller runtime the installed
// package declares, so a case cannot supply one of its own (NOTIFY-AC-8).
type Release struct {
	// Cluster is the installed extension state.
	Cluster *Cluster
	// Plane is the control plane the controller reads and writes.
	Plane *ControlPlane
	// Credentials is the fixture's private credential entry.
	Credentials *CredentialPlane
	// Controller is the product delivery controller wired to them.
	Controller *notification.Controller
	// Image is the digest-pinned runtime the release build packs into the
	// package. Empty packs a package that declares no runtime. The assembled
	// backend never reads it: Wire resolves the runtime the installed package
	// declares.
	Image string

	authority            *Authority
	backendIdentity      Identity
	controlPlaneIdentity Identity
	dir                  string
	address              string
	clockMu              sync.Mutex
	current              time.Time
	server               *backend.Server
	dispatchSince        time.Time
	cancel               context.CancelFunc
	runErr               chan error
	rounds               atomic.Int64
	declaredRuntime      string
	writtenCert          string
	writtenKey           string
	writtenClientCA      string
}

// NewRelease builds the installed extension's surrounding fixtures. dir holds
// the certificate files the backend's service loads.
func NewRelease(dir string, now time.Time) (*Release, error) {
	authority, err := NewAuthority()
	if err != nil {
		return nil, err
	}
	backendIdentity, err := authority.Issue("notification-backend", x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	controlPlaneIdentity, err := authority.Issue("control-plane", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	credentials, err := NewCredentialPlane(now)
	if err != nil {
		return nil, err
	}
	address, err := freeAddress()
	if err != nil {
		return nil, err
	}
	release := &Release{
		Cluster:              New(),
		Plane:                NewControlPlane(),
		Credentials:          credentials,
		authority:            authority,
		backendIdentity:      backendIdentity,
		controlPlaneIdentity: controlPlaneIdentity,
		dir:                  dir,
		address:              address,
		current:              now,
	}
	if release.writtenCert, release.writtenKey, err = backendIdentity.Files(dir, "backend"); err != nil {
		return nil, err
	}
	release.writtenClientCA = filepath.Join(dir, "client-ca.crt")
	if err := os.WriteFile(release.writtenClientCA, authority.PEM(), 0o600); err != nil {
		return nil, fmt.Errorf("write the client CA: %w", err)
	}
	return release, nil
}

// Install installs the release package into the kernel fixture, with the
// controller runtime the release build packs into it.
func (r *Release) Install() error {
	notification.ControllerImage = r.Image
	artifact, archive, err := notification.Artifact()
	if err != nil {
		return fmt.Errorf("build the release package: %w", err)
	}
	if err := r.Cluster.Install(notification.Identifier, ReleaseReference, archive, artifact.Digest.String()); err != nil {
		return fmt.Errorf("install the release package: %w", err)
	}
	r.ServeAll()
	return nil
}

// ServeAll makes the installed package's object classes served while the
// component is active.
func (r *Release) ServeAll() { r.Plane.Served = r.Cluster.Serves }

// Wire starts the credential entry and builds the product's delivery
// controller against it. A case that only runs rounds uses it without the
// private endpoint.
func (r *Release) Wire() error {
	if r.Controller != nil {
		return nil
	}
	runtime, err := r.installedRuntime()
	if err != nil {
		return err
	}
	r.declaredRuntime = runtime
	if err := r.Credentials.Start(); err != nil {
		return err
	}
	client, err := backend.NewCredentialUseClient(r.Credentials.URL(), r.Credentials.ApprovedClient())
	if err != nil {
		return fmt.Errorf("build the credential client: %w", err)
	}
	credentials, err := backend.NewChannelCredentials(client)
	if err != nil {
		return fmt.Errorf("build the credential source: %w", err)
	}
	clock := r.clock
	r.Controller = &notification.Controller{
		Subscriptions: r.Plane,
		Channels:      r.Plane,
		Events:        r.Plane,
		States:        r.Plane,
		Secrets:       credentials,
		Records:       r.Plane,
		Sender:        backend.WebhookSender{Now: clock},
		Now:           clock,
	}
	return nil
}

// DeclaredRuntime is the runtime image the assembly resolved from the installed
// package; empty before Wire.
func (r *Release) DeclaredRuntime() string { return r.declaredRuntime }

// installedRuntime reads the controller runtime the installed package declares.
// A package without it installs, but the assembly refuses to start: the kernel
// reports ControllerRuntimeMissing instead of running an unapproved image
// (KOSD-C-106).
func (r *Release) installedRuntime() (string, error) {
	declaration, err := r.Cluster.Manifest(notification.Identifier)
	if err != nil {
		return "", fmt.Errorf("read the installed declaration: %w", err)
	}
	for _, controller := range declaration.Contributions.Controllers {
		if controller.ID != notification.ControllerDelivery {
			continue
		}
		if controller.Runtime == nil || controller.Runtime.Image == "" {
			return "", fmt.Errorf("the installed package declares no %s runtime; the installation reports ControllerRuntimeMissing", notification.ControllerDelivery)
		}
		return controller.Runtime.Image, nil
	}
	return "", fmt.Errorf("the installed package declares no %s controller", notification.ControllerDelivery)
}

// CredentialClient is the product's mTLS client toward the private entry.
func (r *Release) CredentialClient() (*backend.CredentialUseClient, error) {
	if r.Credentials.URL() == "" {
		return nil, fmt.Errorf("the credential entry is not started")
	}
	return backend.NewCredentialUseClient(r.Credentials.URL(), r.Credentials.ApprovedClient())
}

// Start starts the private reconcile endpoint on top of Wire and waits until it
// accepts rounds.
func (r *Release) Start(ctx context.Context) error {
	if err := r.Wire(); err != nil {
		return err
	}
	server, err := backend.NewServer(backend.ServerConfig{
		Address:  r.address,
		TLSCert:  r.writtenCert,
		TLSKey:   r.writtenKey,
		ClientCA: r.writtenClientCA,
		Now:      r.clock,
	}, r, nil)
	if err != nil {
		return fmt.Errorf("build the private endpoint: %w", err)
	}
	runCtx, cancel := context.WithCancel(ctx)
	r.server = server
	r.cancel = cancel
	r.runErr = make(chan error, 1)
	go func() { r.runErr <- server.Run(runCtx) }()
	if err := r.waitReady(ctx); err != nil {
		r.Stop()
		return err
	}
	return nil
}

// SetDispatchSince records the kernel's current dispatch boundary. The next
// trigger carries it to the product endpoint (KOSD-C-110, KOSD-C-111).
func (r *Release) SetDispatchSince(at time.Time) {
	r.clockMu.Lock()
	r.dispatchSince = at
	r.clockMu.Unlock()
}

// ActivateAt starts a new observation set on the product controller at the
// readiness or dispatch instant the private endpoint observed.
func (r *Release) ActivateAt(at time.Time) {
	r.Controller.ActivateAt(at)
}

// waitReady polls the private readiness endpoint until it accepts rounds.
func (r *Release) waitReady(ctx context.Context) error {
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		status, err := r.ReadyProbe(ctx)
		if err == nil && status == http.StatusNoContent {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return fmt.Errorf("the private endpoint did not become ready")
}

// ReadyProbe reads the product's own readiness answer over the private
// endpoint. A stopped listener reports a transport error instead of a status.
func (r *Release) ReadyProbe(ctx context.Context) (int, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+r.address+"/readyz", nil)
	if err != nil {
		return 0, err
	}
	response, err := r.controlPlaneClient().Do(request)
	if err != nil {
		return 0, err
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)
	return response.StatusCode, nil
}

// Stop stops the private endpoint and waits for the in-flight round
// (KOSD-C-111). The server stays readable until the product has reported the
// stop, so readiness is the product's answer rather than a fixture field.
func (r *Release) Stop() error {
	if r.cancel == nil {
		return nil
	}
	cancel := r.cancel
	runErr := r.runErr
	r.cancel = nil
	cancel()
	select {
	case err := <-runErr:
		r.server = nil
		return err
	case <-time.After(30 * time.Second):
		return fmt.Errorf("the private endpoint did not stop")
	}
}

// Close stops the endpoint and the credential entry.
func (r *Release) Close() {
	_ = r.Stop()
	r.Credentials.Close()
}

// Ready reports whether the product's private endpoint accepts rounds.
func (r *Release) Ready() bool {
	return r.server != nil && r.server.Ready()
}

// Round runs one delivery round directly, as the backend's own scheduler would.
func (r *Release) Round(ctx context.Context) (notification.Report, error) {
	r.rounds.Add(1)
	return r.Controller.Sync(ctx)
}

// Rounds counts the rounds this release ran. A trigger the endpoint refused did
// not run one, which is how "no queued trigger is replayed" is observable
// (KOSD-C-79, KOSD-C-80).
func (r *Release) Rounds() int { return int(r.rounds.Load()) }

// Sync implements backend.RoundRunner for the private endpoint.
func (r *Release) Sync(ctx context.Context) (notification.Report, error) {
	return r.Round(ctx)
}

// Trigger posts one trigger to the private endpoint as the control plane, over
// the certificate the installation approved. It returns the status and body.
func (r *Release) Trigger(ctx context.Context, request backend.ReconcileRequest) (int, []byte, error) {
	encoded, err := json.Marshal(request)
	if err != nil {
		return 0, nil, err
	}
	httpRequest, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://"+r.address+"/reconcile", bytes.NewReader(encoded))
	if err != nil {
		return 0, nil, err
	}
	httpRequest.Header.Set("Content-Type", "application/json")
	if since := r.dispatchBoundary(); !since.IsZero() {
		httpRequest.Header.Set(backend.DispatchSinceHeader, since.UTC().Format(time.RFC3339Nano))
	}
	response, err := r.controlPlaneClient().Do(httpRequest)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
	return response.StatusCode, body, err
}

// controlPlaneClient presents the certificate the installation approved and
// trusts the backend's serving certificate.
func (r *Release) controlPlaneClient() *http.Client {
	return &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: ClientConfig(r.controlPlaneIdentity, r.authority.Pool()),
		},
	}
}

// Advance moves the fixture clock, so a case can date an event after a restart
// and still keep it inside the read window.
func (r *Release) Advance(duration time.Duration) {
	r.clockMu.Lock()
	r.current = r.current.Add(duration)
	r.clockMu.Unlock()
	// The credential entry stamps expiries with the same clock, so a grant
	// issued after the move is still valid for the controller's send check.
	r.Credentials.SetClock(r.clock)
}

// clock reads the fixture clock.
func (r *Release) clock() time.Time {
	r.clockMu.Lock()
	defer r.clockMu.Unlock()
	return r.current
}

// dispatchBoundary reads the kernel dispatch boundary the fixture presents.
func (r *Release) dispatchBoundary() time.Time {
	r.clockMu.Lock()
	defer r.clockMu.Unlock()
	return r.dispatchSince
}

// freeAddress reserves one loopback address the private endpoint listens on.
func freeAddress() (string, error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("reserve a private endpoint address: %w", err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		return "", err
	}
	return address, nil
}
