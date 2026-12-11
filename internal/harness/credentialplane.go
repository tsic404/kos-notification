package harness

import (
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sync"
	"time"

	"github.com/tsic404/kos-notification/pkg/backend"
)

// CredentialTTL is how long one issued input stays usable (KOSD-C-114).
const CredentialTTL = 30 * time.Second

// CredentialChannel is one channel the fixture control plane resolves for a
// single-use credential request (KOSD-C-112). A channel with an empty
// Credential is deliverable but has no stored secret.
type CredentialChannel struct {
	Name          string
	UID           string
	Destination   string
	ConfigVersion string
	Credential    string
	Install       string
}

// CredentialPlane is a fixture of the control plane's private single-use
// channel credential entry (KOSD-C-112 to KOSD-C-114): mutual TLS, one
// installation approval per client certificate, one issued input per attempt,
// and the contract's refusal codes. It is a test double, not an installation
// channel; kosd owns the real entry and its own acceptance cases, and the
// backend under test is the product's client and delivery loop.
type CredentialPlane struct {
	authority *Authority

	// BackendCertificate is the approved delivery identity the installation
	// binds (KOSD-C-113).
	BackendCertificate Identity
	// UnapprovedCertificate is signed by the same authority but carries no
	// installation approval, so TLS succeeds and the entry answers 403.
	UnapprovedCertificate Identity
	// UntrustedCertificate is signed by another authority, so the handshake
	// fails before any HTTP answer (KOSD-C-114).
	UntrustedCertificate Identity

	server *httptest.Server

	mutex       sync.Mutex
	install     string
	approvalSHA string
	approved    bool
	channels    map[string]CredentialChannel
	credentials map[string]string
	issued      map[string]bool
	attempts    []string
	unavailable bool
	interrupt   bool
	ttl         time.Duration
	now         func() time.Time
	hits        int
}

// NewCredentialPlane issues the certificates the private entry needs. The
// approval, channels and TTL are configured before Start.
func NewCredentialPlane(now time.Time) (*CredentialPlane, error) {
	authority, err := NewAuthority()
	if err != nil {
		return nil, err
	}
	approved, err := authority.Issue("notification-delivery", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	unapproved, err := authority.Issue("notification-unapproved", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	other, err := NewAuthority()
	if err != nil {
		return nil, err
	}
	untrusted, err := other.Issue("notification-untrusted", x509.ExtKeyUsageClientAuth)
	if err != nil {
		return nil, err
	}
	return &CredentialPlane{
		authority:             authority,
		BackendCertificate:    approved,
		UnapprovedCertificate: unapproved,
		UntrustedCertificate:  untrusted,
		channels:              map[string]CredentialChannel{},
		credentials:           map[string]string{},
		issued:                map[string]bool{},
		ttl:                   CredentialTTL,
		now:                   func() time.Time { return now },
	}, nil
}

// Approve binds the delivery certificate to one installation (KOSD-C-113).
func (p *CredentialPlane) Approve(install string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.install = install
	p.approvalSHA = p.BackendCertificate.Fingerprint()
	p.approved = true
}

// Revoke withdraws the installation approval, which is what a stop or uninstall
// does before the certificate expires (KOSD-C-113).
func (p *CredentialPlane) Revoke() {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.approved = false
}

// AddChannel configures one deliverable channel.
func (p *CredentialPlane) AddChannel(channel CredentialChannel) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.channels[channel.UID] = channel
}

// Credential reads the secret the entry would deliver for one channel, keyed by
// the channel's name. It is the fixture's own store, not a product read surface.
func (p *CredentialPlane) Credential(name string) (string, bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	secret, found := p.credentials[name]
	return secret, found
}

// SetCredential stores or revokes one channel's secret.
func (p *CredentialPlane) SetCredential(name, secret string) error {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if secret == "" {
		delete(p.credentials, name)
		return nil
	}
	p.credentials[name] = secret
	return nil
}

// SetUnavailable makes reading a stored credential fail with the retryable
// answer (KOSD-C-114).
func (p *CredentialPlane) SetUnavailable(unavailable bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.unavailable = unavailable
}

// SetInterrupt makes the entry consume the request and close the connection
// without an HTTP answer, the way a response lost between the control plane and
// the backend arrives (KOSD-C-114, NOTIFY-C-12).
func (p *CredentialPlane) SetInterrupt(interrupt bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.interrupt = interrupt
}

// SetTTL changes how long an issued input may be used.
func (p *CredentialPlane) SetTTL(ttl time.Duration) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.ttl = ttl
}

// SetClock replaces the clock the entry stamps expiries with.
func (p *CredentialPlane) SetClock(now func() time.Time) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.now = now
}

// Start serves the private entry over mutual TLS.
func (p *CredentialPlane) Start() error {
	if p.server != nil {
		return nil
	}
	serving, err := p.authority.Issue("control-plane", x509.ExtKeyUsageServerAuth)
	if err != nil {
		return fmt.Errorf("issue the control plane certificate: %w", err)
	}
	started := httptest.NewUnstartedServer(p)
	started.Config.ErrorLog = log.New(io.Discard, "", 0)
	started.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serving.Certificate},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    p.authority.Pool(),
	}
	started.StartTLS()
	p.server = started
	return nil
}

// Close stops the entry.
func (p *CredentialPlane) Close() {
	if p.server != nil {
		p.server.Close()
		p.server = nil
	}
}

// URL is the entry's base address; empty before Start.
func (p *CredentialPlane) URL() string {
	if p.server == nil {
		return ""
	}
	return p.server.URL
}

// ApprovedClient presents the approved delivery identity.
func (p *CredentialPlane) ApprovedClient() *tls.Config {
	return ClientConfig(p.BackendCertificate, p.authority.Pool())
}

// UnapprovedClient presents a certificate the same authority signed but the
// installation did not approve.
func (p *CredentialPlane) UnapprovedClient() *tls.Config {
	return ClientConfig(p.UnapprovedCertificate, p.authority.Pool())
}

// UntrustedClient presents a certificate another authority signed.
func (p *CredentialPlane) UntrustedClient() *tls.Config {
	return ClientConfig(p.UntrustedCertificate, p.authority.Pool())
}

// Hits counts the credential requests that reached the HTTP handler. A refused
// handshake never increments it.
func (p *CredentialPlane) Hits() int {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.hits
}

// IssuedAttempts lists the attempt ids the entry admitted, in issue order.
func (p *CredentialPlane) IssuedAttempts() []string {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]string(nil), p.attempts...)
}

// ServeHTTP implements the private entry (KOSD-C-112 to KOSD-C-114).
func (p *CredentialPlane) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || r.URL.Path != backend.CredentialUsePath {
		http.NotFound(w, r)
		return
	}
	install, approved := p.admit(r)
	if !approved {
		refuse(w, http.StatusForbidden, backend.CodeCredentialUseForbidden)
		return
	}
	request, ok := decodeUseRequest(r.Body)
	if !ok {
		refuse(w, http.StatusBadRequest, backend.CodeCredentialRequestInvalid)
		return
	}
	channel, status, code := p.claim(install, request)
	if code != "" {
		refuse(w, status, code)
		return
	}
	if p.interrupted() {
		// The attempt is issued, but the answer never reaches the backend: the
		// connection closes without a status line.
		if hijacker, ok := w.(http.Hijacker); ok {
			if connection, _, err := hijacker.Hijack(); err == nil {
				_ = connection.Close()
			}
		}
		return
	}
	answer := map[string]any{
		"attemptID":     request.AttemptID,
		"channelUID":    request.ChannelUID,
		"configVersion": request.ConfigVersion,
		"destination":   request.Destination,
		"expiresAt":     p.expiry().Format(time.RFC3339),
		"credential":    map[string]any{"token": channel.Credential},
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(answer)
}

// interrupted reports whether the next answer is dropped.
func (p *CredentialPlane) interrupted() bool {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.interrupt
}

// admit records the request and decides whether the client certificate is an
// approved installation backend (KOSD-C-113).
func (p *CredentialPlane) admit(r *http.Request) (string, bool) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.hits++
	if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 || len(r.TLS.VerifiedChains) == 0 {
		return "", false
	}
	sum := sha256.Sum256(r.TLS.PeerCertificates[0].Raw)
	if !p.approved || hex.EncodeToString(sum[:]) != p.approvalSHA {
		return "", false
	}
	return p.install, true
}

// claim issues one attempt exactly once and resolves the channel it names. The
// order mirrors KOSD-C-114: a replayed attempt is closed before the channel is
// resolved.
func (p *CredentialPlane) claim(install string, request backend.CredentialUseRequest) (CredentialChannel, int, string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	key := install + "/" + request.AttemptID
	if p.issued[key] {
		return CredentialChannel{}, http.StatusConflict, backend.CodeCredentialAttemptClosed
	}
	p.issued[key] = true
	p.attempts = append(p.attempts, request.AttemptID)
	channel, found := p.channels[request.ChannelUID]
	if !found || (channel.Install != "" && channel.Install != install) {
		return CredentialChannel{}, http.StatusConflict, backend.CodeCredentialChannelNotDeliverable
	}
	if channel.ConfigVersion != request.ConfigVersion || channel.Destination != request.Destination {
		return CredentialChannel{}, http.StatusConflict, backend.CodeCredentialTargetMismatch
	}
	if p.unavailable {
		return CredentialChannel{}, http.StatusServiceUnavailable, backend.CodeCredentialUseUnavailable
	}
	// A credential the product's own channel write path registered wins over the
	// channel's configured value: the write path is the only entry that stores
	// one (NOTIFY-C-5).
	if stored, ok := p.credentials[channel.Name]; ok {
		channel.Credential = stored
	}
	if channel.Credential == "" {
		return CredentialChannel{}, http.StatusUnprocessableEntity, backend.CodeChannelCredentialMissing
	}
	return channel, http.StatusOK, ""
}

// expiry stamps one issue with the configured TTL.
func (p *CredentialPlane) expiry() time.Time {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return p.now().Add(p.ttl).UTC()
}

// decodeUseRequest reads the four non-empty strings the entry accepts.
func decodeUseRequest(body io.ReadCloser) (backend.CredentialUseRequest, bool) {
	defer body.Close()
	decoder := json.NewDecoder(io.LimitReader(body, 4<<10))
	decoder.DisallowUnknownFields()
	request := backend.CredentialUseRequest{}
	if err := decoder.Decode(&request); err != nil {
		return backend.CredentialUseRequest{}, false
	}
	if request.AttemptID == "" || request.ChannelUID == "" ||
		request.ConfigVersion == "" || request.Destination == "" {
		return backend.CredentialUseRequest{}, false
	}
	return request, true
}

// refuse answers one stable code with no credential or configuration
// (KOSD-C-114).
func refuse(w http.ResponseWriter, status int, code string) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"code": code})
}
