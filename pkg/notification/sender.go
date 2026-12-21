package notification

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

// DeliveryTimeout bounds one attempt's network call, so an unresponsive channel
// cannot hold a delivery round open forever (KOSD-C-06, NOTIFY-C-4).
const DeliveryTimeout = 10 * time.Second

// Stable webhook failure reasons (NOTIFY-ADR-001, NOTIFY-C-12).
const (
	ReasonWebhookDestinationForbidden = "webhook_destination_forbidden"
	ReasonWebhookTransportFailed      = "webhook_transport_failed"
	ReasonWebhookTLSFailed            = "webhook_tls_failed"
	ReasonWebhookHTTPRejected         = "webhook_http_rejected"
	ReasonCredentialAttemptExpired    = "credential_attempt_expired"
)

// errGrantExpired aborts an attempt whose grant reached its deadline while the
// connection was being prepared, before any HTTP request bytes are written.
var errGrantExpired = errors.New("webhook: the credential grant expired")

// SendError is a webhook send failure carrying the stable reason a record
// shows (NOTIFY-C-12). It never renders the credential.
type SendError struct {
	code  string
	cause error
}

// Reason returns the stable record code.
func (e *SendError) Reason() string { return e.code }

// Error renders the code and, when known, the underlying failure.
func (e *SendError) Error() string {
	if e.cause != nil {
		return e.code + ": " + e.cause.Error()
	}
	return e.code
}

// Unwrap exposes the underlying failure.
func (e *SendError) Unwrap() error { return e.cause }

// Message is the only body a webhook destination receives: the trigger UID and
// the source object UID, both non-empty (NOTIFY-ADR-001, NOTIFY-C-11). No
// event content, configuration, credential, name, reason or time is included.
type Message struct {
	TriggerUID string `json:"triggerUID"`
	SourceUID  string `json:"sourceUID"`
}

// Sender posts one message to one channel. The secret is handed to the sender
// for one attempt only and never enters a record or a log (NOTIFY-C-5,
// KOSD-C-14).
type Sender interface {
	Send(ctx context.Context, channel Channel, secret string, message Message) error
}

// IPResolver resolves every A/AAAA address of a destination name. It is an
// interface so a test can pin the DNS answer without touching the network.
type IPResolver interface {
	LookupIP(ctx context.Context, network, host string) ([]net.IP, error)
}

// Webhook sends one message to an approved public HTTPS destination
// (NOTIFY-C-11, NOTIFY-ADR-001). Every send re-validates the endpoint, resolves
// all A/AAAA addresses, classifies them against the pinned IANA registry, then
// dials only addresses that passed, verifies TLS against the original DNS name
// without proxy or downgrade, and never follows a redirect.
type Webhook struct {
	// Resolver resolves the destination's addresses; defaults to
	// net.DefaultResolver.
	Resolver IPResolver
	// DialContext overrides dialing to a verified address; tests replace it to
	// connect a local listener without weakening address classification.
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	// RootCAs verifies the destination certificate; nil uses the system roots.
	RootCAs *x509.CertPool
	// NotAfter is the deadline of the attempt's credential grant; the zero
	// time means the caller does not bound the attempt. The webhook checks it
	// before resolving, before dialing, and before every write, so a grant
	// that expires during DNS or TLS preparation never yields an HTTP request
	// (NOTIFY-C-11).
	NotAfter time.Time
	// Now supplies the current time; defaults to time.Now.
	Now func() time.Time
}

// Send posts the two-field message once and judges the answer. Every refusal
// path returns a SendError with the contract's stable reason and sends no HTTP
// request when the destination, address or TLS check fails.
func (w Webhook) Send(ctx context.Context, channel Channel, secret string, message Message) error {
	if message.TriggerUID == "" || message.SourceUID == "" {
		return &SendError{code: ReasonWebhookTransportFailed,
			cause: fmt.Errorf("the delivery message needs a non-empty triggerUID and sourceUID")}
	}
	if secret == "" {
		return &SendError{code: ReasonChannelCredentialMissing}
	}
	if w.expired() {
		return &SendError{code: ReasonCredentialAttemptExpired}
	}
	if err := validateChannelEndpoint(channel.Endpoint); err != nil {
		return &SendError{code: ReasonWebhookDestinationForbidden, cause: err}
	}
	parsed, err := url.Parse(channel.Endpoint)
	if err != nil {
		return &SendError{code: ReasonWebhookDestinationForbidden, cause: err}
	}
	host := parsed.Hostname()
	port := parsed.Port()
	if port == "" {
		port = "443"
	}
	resolver := w.Resolver
	if resolver == nil {
		resolver = net.DefaultResolver
	}
	resolved, err := resolver.LookupIP(ctx, "ip", host)
	if err != nil || len(resolved) == 0 {
		if err == nil {
			err = fmt.Errorf("no A/AAAA address for %s", host)
		}
		return &SendError{code: ReasonWebhookTransportFailed, cause: err}
	}
	if w.expired() {
		return &SendError{code: ReasonCredentialAttemptExpired}
	}
	addresses := make([]netip.Addr, 0, len(resolved))
	for _, ip := range resolved {
		address, ok := netip.AddrFromSlice(ip)
		if !ok {
			return &SendError{code: ReasonWebhookDestinationForbidden,
				cause: fmt.Errorf("unreadable resolved address for %s", host)}
		}
		address = address.Unmap()
		if !destinationIPAllowed(address) {
			return &SendError{code: ReasonWebhookDestinationForbidden,
				cause: fmt.Errorf("%s resolves to %s, which is not a public destination", host, address)}
		}
		addresses = append(addresses, address)
	}
	body, err := json.Marshal(message)
	if err != nil {
		return &SendError{code: ReasonWebhookTransportFailed, cause: err}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, channel.Endpoint, bytes.NewReader(body))
	if err != nil {
		return &SendError{code: ReasonWebhookDestinationForbidden, cause: err}
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+secret)
	client := w.client(host, port, addresses)
	defer client.CloseIdleConnections()
	response, err := client.Do(request)
	if err != nil {
		return classifySendError(err)
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 1<<20))
	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		// response.Status carries peer-supplied reason text; only the trusted
		// numeric status may enter a failure that reaches logs (NOTIFY-C-5).
		return &SendError{code: ReasonWebhookHTTPRejected,
			cause: fmt.Errorf("channel answered HTTP %d", response.StatusCode)}
	}
	return nil
}

// client builds a client bound to the already-verified addresses. It dials
// only those addresses, sets no environment proxy, verifies the certificate
// against the original DNS name, and refuses to follow redirects
// (NOTIFY-C-11, NOTIFY-ADR-001).
func (w Webhook) client(host, port string, addresses []netip.Addr) *http.Client {
	dial := w.DialContext
	if dial == nil {
		dialer := &net.Dialer{Timeout: DeliveryTimeout}
		dial = dialer.DialContext
	}
	transport := &http.Transport{
		Proxy:             nil,
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			var lastErr error
			for _, address := range addresses {
				if w.expired() {
					return nil, errGrantExpired
				}
				conn, err := dial(ctx, network, net.JoinHostPort(address.String(), port))
				if err == nil {
					return &expiryConn{Conn: conn, expired: w.expired}, nil
				}
				lastErr = err
			}
			if lastErr == nil {
				lastErr = fmt.Errorf("no verified address to dial")
			}
			return nil, lastErr
		},
		TLSClientConfig: &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
			RootCAs:    w.RootCAs,
		},
	}
	return &http.Client{
		Timeout:   DeliveryTimeout,
		Transport: transport,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// expiryConn refuses any write once the attempt's grant has expired, so the
// TLS handshake and the authenticated request are both gated on the same
// deadline (NOTIFY-C-11).
type expiryConn struct {
	net.Conn
	expired func() bool
}

// Write fails before touching the connection when the grant has expired.
func (c *expiryConn) Write(data []byte) (int, error) {
	if c.expired() {
		return 0, errGrantExpired
	}
	return c.Conn.Write(data)
}

// expired reports whether the attempt's grant has reached its deadline.
func (w Webhook) expired() bool {
	if w.NotAfter.IsZero() {
		return false
	}
	return !w.now().Before(w.NotAfter)
}

// now reads the sender's clock.
func (w Webhook) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

// classifySendError maps one transport failure onto the contract's reason:
// certificate or TLS verification failures are webhook_tls_failed, everything
// else is webhook_transport_failed. The peer can put arbitrary text into
// malformed responses and certificate fields, so the underlying error never
// becomes the failure cause that reaches a log (NOTIFY-C-5).
func classifySendError(err error) error {
	if errors.Is(err, errGrantExpired) {
		return &SendError{code: ReasonCredentialAttemptExpired}
	}
	if isTLSError(err) {
		return &SendError{code: ReasonWebhookTLSFailed}
	}
	return &SendError{code: ReasonWebhookTransportFailed}
}

// isTLSError recognizes the certificate and TLS errors the standard library
// reports for an untrusted, mismatched or downgraded handshake.
func isTLSError(err error) bool {
	var verification *tls.CertificateVerificationError
	if errors.As(err, &verification) {
		return true
	}
	var unknownAuthority x509.UnknownAuthorityError
	if errors.As(err, &unknownAuthority) {
		return true
	}
	var hostname x509.HostnameError
	if errors.As(err, &hostname) {
		return true
	}
	var invalid x509.CertificateInvalidError
	if errors.As(err, &invalid) {
		return true
	}
	var recordHeader tls.RecordHeaderError
	if errors.As(err, &recordHeader) {
		return true
	}
	var alert tls.AlertError
	if errors.As(err, &alert) {
		return true
	}
	text := err.Error()
	return strings.Contains(text, "tls:") || strings.Contains(text, "x509:")
}
