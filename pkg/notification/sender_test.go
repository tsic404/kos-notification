package notification_test

// Cover the webhook adapter at its transport boundary: the sender re-validates
// the destination, resolves and classifies every address, speaks TLS to the
// original DNS name, and never follows redirects (NOTIFY-C-11, NOTIFY-C-12,
// NOTIFY-ADR-001).

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// webhookAuthority signs one test receiver's certificate.
type webhookAuthority struct {
	certificate *x509.Certificate
	key         ed25519.PrivateKey
}

func newWebhookAuthority(t *testing.T) *webhookAuthority {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate the CA key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "webhook test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		t.Fatalf("create the CA certificate: %v", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse the CA certificate: %v", err)
	}
	return &webhookAuthority{certificate: certificate, key: private}
}

func (a *webhookAuthority) issue(t *testing.T, dnsName string) tls.Certificate {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate the receiver key: %v", err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: dnsName},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames:     []string{dnsName},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, public, a.key)
	if err != nil {
		t.Fatalf("sign the receiver certificate: %v", err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		t.Fatalf("encode the receiver key: %v", err)
	}
	certificate, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey}))
	if err != nil {
		t.Fatalf("build the receiver key pair: %v", err)
	}
	return certificate
}

func (a *webhookAuthority) pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AddCert(a.certificate)
	return pool
}

type resolverFunc func(ctx context.Context, network, host string) ([]net.IP, error)

func (f resolverFunc) LookupIP(ctx context.Context, network, host string) ([]net.IP, error) {
	return f(ctx, network, host)
}

func publicResolver(addresses ...string) notification.IPResolver {
	return resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
		ips := make([]net.IP, 0, len(addresses))
		for _, address := range addresses {
			ips = append(ips, net.ParseIP(address))
		}
		return ips, nil
	})
}

// receiver is one local TLS server standing in for a public webhook endpoint.
type receiver struct {
	address  string
	requests atomic.Int32
	server   *http.Server
	listener net.Listener
}

func startReceiver(t *testing.T, certificate tls.Certificate, handler http.Handler) *receiver {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	server := &http.Server{
		Handler: handler,
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{certificate},
		},
		ErrorLog: log.New(io.Discard, "", 0),
	}
	receiver := &receiver{address: listener.Addr().String(), server: server, listener: listener}
	go func() { _ = server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	return receiver
}

// dialer redirects a verified public address to the local receiver while
// recording which address the sender chose to dial.
func (r *receiver) dialer(dialed *[]string) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		*dialed = append(*dialed, addr)
		return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", r.address)
	}
}

// TestWebhook__Send_posts_only_the_trigger_identity_over_verified_tls verifies
// the adapter posts the two-field message to the verified public address with
// the channel secret, the original DNS name in TLS, and no proxy or redirect
// (NOTIFY-C-11, NOTIFY-ADR-001).
func TestWebhook__Send_posts_only_the_trigger_identity_over_verified_tls(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	var (
		gotRequest *http.Request
		gotBody    []byte
		gotErr     error
		done       = make(chan struct{})
	)
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer close(done)
		gotRequest = r
		gotBody, gotErr = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusNoContent)
	}))
	var dialed []string
	webhook := notification.Webhook{
		Resolver:    publicResolver("::ffff:8.8.8.8"),
		DialContext: receiver.dialer(&dialed),
		RootCAs:     authority.pool(),
	}
	message := notification.Message{TriggerUID: "trigger-1", SourceUID: "source-1"}
	if err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test:443/notify"},
		"secret-1", message); err != nil {
		t.Fatalf("Send = %v", err)
	}
	<-done
	if gotErr != nil {
		t.Fatalf("read the request body: %v", gotErr)
	}
	if len(dialed) != 1 || dialed[0] != "8.8.8.8:443" {
		t.Errorf("the sender dialed %v, want the verified unmapped public address 8.8.8.8:443", dialed)
	}
	if gotRequest == nil {
		t.Fatal("the receiver saw no request")
	}
	if gotRequest.Method != http.MethodPost {
		t.Errorf("the request method is %q, want POST", gotRequest.Method)
	}
	if gotRequest.Header.Get("Authorization") != "Bearer secret-1" {
		t.Errorf("the Authorization header is %q", gotRequest.Header.Get("Authorization"))
	}
	if gotRequest.Header.Get("Content-Type") != "application/json" {
		t.Errorf("the Content-Type is %q", gotRequest.Header.Get("Content-Type"))
	}
	if gotRequest.TLS == nil || gotRequest.TLS.ServerName != "hooks.example.test" {
		t.Errorf("the TLS server name is %+v", gotRequest.TLS)
	}
	var decoded map[string]any
	if err := json.Unmarshal(gotBody, &decoded); err != nil {
		t.Fatalf("decode the body %q: %v", gotBody, err)
	}
	if len(decoded) != 2 || decoded["triggerUID"] != "trigger-1" || decoded["sourceUID"] != "source-1" {
		t.Errorf("the posted body reads %s, want only triggerUID and sourceUID", gotBody)
	}
}

// TestWebhook__Send_never_follows_a_redirect verifies a 3xx is recorded as a
// rejected answer and the redirect target receives no request (NOTIFY-C-11).
func TestWebhook__Send_never_follows_a_redirect(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	var requests atomic.Int32
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Redirect(w, r, "https://elsewhere.example.test/next", http.StatusFound)
	}))
	var dialed []string
	webhook := notification.Webhook{
		Resolver:    publicResolver("8.8.8.8"),
		DialContext: receiver.dialer(&dialed),
		RootCAs:     authority.pool(),
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/notify"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookHTTPRejected {
		t.Fatalf("Send = %v, want webhook_http_rejected", err)
	}
	if requests.Load() != 1 || len(dialed) != 1 {
		t.Fatalf("the sender issued %d requests and %d dials, want one to the original endpoint", requests.Load(), len(dialed))
	}
}

// TestWebhook__Send_records_a_non_2xx_answer verifies a refused answer is a
// delivery failure, not a silent success (NOTIFY-C-4).
func TestWebhook__Send_records_a_non_2xx_answer(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	webhook := notification.Webhook{
		Resolver:    publicResolver("8.8.8.8"),
		DialContext: receiver.dialer(new([]string)),
		RootCAs:     authority.pool(),
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookHTTPRejected {
		t.Fatalf("Send = %v, want webhook_http_rejected", err)
	}
}

// TestWebhook__Send_keeps_the_peer_status_text_out_of_failures verifies a
// non-2xx answer carries only the trusted numeric status, never the
// receiver-supplied reason phrase that could hold sensitive text
// (NOTIFY-C-5, NOTIFY-C-11).
func TestWebhook__Send_keeps_the_peer_status_text_out_of_failures(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	const sensitive = "Peer-Secret-Reason-Text"
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("the receiver cannot hijack the response connection")
			return
		}
		conn, buffer, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack the response connection: %v", err)
			return
		}
		defer conn.Close()
		_, _ = buffer.WriteString("HTTP/1.1 503 " + sensitive + "\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
		_ = buffer.Flush()
	}))
	webhook := notification.Webhook{
		Resolver:    publicResolver("8.8.8.8"),
		DialContext: receiver.dialer(new([]string)),
		RootCAs:     authority.pool(),
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookHTTPRejected {
		t.Fatalf("Send = %v, want webhook_http_rejected", err)
	}
	if strings.Contains(err.Error(), sensitive) {
		t.Fatalf("the failure renders the peer status text: %v", err)
	}
	if !strings.Contains(err.Error(), "503") {
		t.Fatalf("the failure omits the trusted status code: %v", err)
	}
}

// TestWebhook__Send_stops_when_the_grant_expires_during_dns verifies a grant
// that lapses while DNS is resolving aborts before any dial or HTTP request
// (NOTIFY-C-11).
func TestWebhook__Send_stops_when_the_grant_expires_during_dns(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	requests := atomic.Int32{}
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	deadline := now.Add(30 * time.Second)
	clock := now
	dialed := 0
	webhook := notification.Webhook{
		Resolver: resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
			clock = deadline
			return []net.IP{net.ParseIP("8.8.8.8")}, nil
		}),
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dialed++
			return receiver.dialer(new([]string))(ctx, network, addr)
		},
		RootCAs:  authority.pool(),
		NotAfter: deadline,
		Now:      func() time.Time { return clock },
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonCredentialAttemptExpired {
		t.Fatalf("Send = %v, want credential_attempt_expired", err)
	}
	if dialed != 0 || requests.Load() != 0 {
		t.Fatalf("an expired grant dialed %d times and sent %d requests, want 0/0", dialed, requests.Load())
	}
}

// handshakeFinishConn watches the client's outgoing TLS records and calls
// onFinished once the client has written ChangeCipherSpec and its Finished
// record, so a case can expire the grant after certificate verification and
// before the authenticated HTTP request is written.
type handshakeFinishConn struct {
	net.Conn
	onFinished func()
	buffer     []byte
	sawCCS     bool
	fired      bool
}

func (c *handshakeFinishConn) Write(data []byte) (int, error) {
	n, err := c.Conn.Write(data)
	if n > 0 && !c.fired {
		c.buffer = append(c.buffer, data[:n]...)
		c.inspect()
	}
	return n, err
}

func (c *handshakeFinishConn) inspect() {
	for !c.fired && len(c.buffer) >= 5 {
		recordType := c.buffer[0]
		length := int(binary.BigEndian.Uint16(c.buffer[3:5]))
		if len(c.buffer) < 5+length {
			return
		}
		c.buffer = c.buffer[5+length:]
		if recordType == 0x14 {
			c.sawCCS = true
			continue
		}
		if c.sawCCS && (recordType == 0x16 || recordType == 0x17) {
			c.fired = true
			c.onFinished()
		}
	}
}

// TestWebhook__Send_stops_when_the_grant_expires_after_tls_verification
// verifies a grant that lapses once the client has verified the receiver's
// certificate and completed the TLS handshake, before the authenticated
// request is written, never reaches the handler (NOTIFY-C-11).
func TestWebhook__Send_stops_when_the_grant_expires_after_tls_verification(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	requests := atomic.Int32{}
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	now := time.Date(2026, 12, 21, 10, 0, 0, 0, time.UTC)
	deadline := now.Add(30 * time.Second)
	clock := now
	handshakeFinished := false
	webhook := notification.Webhook{
		Resolver: publicResolver("8.8.8.8"),
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", receiver.address)
			if err != nil {
				return nil, err
			}
			return &handshakeFinishConn{
				Conn: conn,
				onFinished: func() {
					handshakeFinished = true
					clock = deadline
				},
			}, nil
		},
		RootCAs:  authority.pool(),
		NotAfter: deadline,
		Now:      func() time.Time { return clock },
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonCredentialAttemptExpired {
		t.Fatalf("Send = %v, want credential_attempt_expired", err)
	}
	if !handshakeFinished {
		t.Fatal("the grant did not expire after the TLS handshake finished")
	}
	if requests.Load() != 0 {
		t.Fatalf("an expired grant reached the receiver with %d requests, want 0", requests.Load())
	}
}

// TestWebhook__Send_keeps_peer_parse_text_out_of_failures verifies a malformed
// HTTP response whose bytes carry receiver text fails with the stable
// webhook_transport_failed reason and never renders that text (NOTIFY-C-5,
// NOTIFY-C-12).
func TestWebhook__Send_keeps_peer_parse_text_out_of_failures(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	const sensitive = "Peer-Secret-Parse-Text"
	receiver := startReceiver(t, certificate, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			t.Error("the receiver cannot hijack the response connection")
			return
		}
		conn, buffer, err := hijacker.Hijack()
		if err != nil {
			t.Errorf("hijack the response connection: %v", err)
			return
		}
		defer conn.Close()
		_, _ = buffer.WriteString("NOTHTTP " + sensitive + "\r\n\r\n")
		_ = buffer.Flush()
	}))
	webhook := notification.Webhook{
		Resolver:    publicResolver("8.8.8.8"),
		DialContext: receiver.dialer(new([]string)),
		RootCAs:     authority.pool(),
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookTransportFailed {
		t.Fatalf("Send = %v, want webhook_transport_failed", err)
	}
	if strings.Contains(err.Error(), sensitive) {
		t.Fatalf("the failure renders peer response text: %v", err)
	}
}

// TestWebhook__Send_leaves_no_idle_connection verifies one attempt's
// connection is closed when the send returns, even against a keep-alive
// capable receiver (NOTIFY-C-11).
func TestWebhook__Send_leaves_no_idle_connection(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	states := make(chan http.ConnState, 8)
	server := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusNoContent)
		}),
		TLSConfig: &tls.Config{
			MinVersion:   tls.VersionTLS12,
			Certificates: []tls.Certificate{certificate},
		},
		ErrorLog: log.New(io.Discard, "", 0),
		ConnState: func(_ net.Conn, state http.ConnState) {
			states <- state
		},
	}
	go func() { _ = server.ServeTLS(listener, "", "") }()
	t.Cleanup(func() {
		_ = server.Close()
		_ = listener.Close()
	})
	address := listener.Addr().String()
	webhook := notification.Webhook{
		Resolver: publicResolver("8.8.8.8"),
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "tcp", address)
		},
		RootCAs: authority.pool(),
	}
	if err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"}); err != nil {
		t.Fatalf("Send = %v", err)
	}
	timeout := time.After(2 * time.Second)
	for {
		select {
		case state := <-states:
			if state == http.StateClosed {
				return
			}
		case <-timeout:
			t.Fatal("the receiver still holds the connection after the attempt ended")
		}
	}
}

// TestWebhook__Send_rejects_untrusted_or_mismatched_tls verifies certificate
// validation is never skipped and no HTTP request is sent (NOTIFY-C-11).
func TestWebhook__Send_rejects_untrusted_or_mismatched_tls(t *testing.T) {
	authority := newWebhookAuthority(t)
	certificate := authority.issue(t, "hooks.example.test")
	otherAuthority := newWebhookAuthority(t)
	wrongName := authority.issue(t, "other.example.test")
	cases := map[string]struct {
		certificate tls.Certificate
		pool        *x509.CertPool
	}{
		"untrusted authority": {certificate: certificate, pool: otherAuthority.pool()},
		"wrong hostname":      {certificate: wrongName, pool: authority.pool()},
		"system roots only":   {certificate: certificate, pool: nil},
	}
	for name, test := range cases {
		t.Run(name, func(t *testing.T) {
			var requests atomic.Int32
			receiver := startReceiver(t, test.certificate, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
				requests.Add(1)
			}))
			webhook := notification.Webhook{
				Resolver:    publicResolver("8.8.8.8"),
				DialContext: receiver.dialer(new([]string)),
				RootCAs:     test.pool,
			}
			err := webhook.Send(context.Background(),
				notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
				"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
			var sendErr *notification.SendError
			if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookTLSFailed {
				t.Fatalf("Send = %v, want webhook_tls_failed", err)
			}
			if requests.Load() != 0 {
				t.Fatalf("an untrusted TLS endpoint received %d HTTP requests", requests.Load())
			}
		})
	}
}

// TestWebhook__Send_refuses_forbidden_addresses_before_dialing verifies every
// resolution result is classified and any forbidden address rejects the whole
// send with zero dials (NOTIFY-ADR-001).
func TestWebhook__Send_refuses_forbidden_addresses_before_dialing(t *testing.T) {
	cases := map[string][]string{
		"private":              {"192.168.1.10"},
		"loopback":             {"127.0.0.1"},
		"ipv4-mapped private":  {"::ffff:192.168.1.10"},
		"mixed public private": {"8.8.8.8", "10.0.0.1"},
		"documentation":        {"192.0.2.10"},
	}
	for name, addresses := range cases {
		t.Run(name, func(t *testing.T) {
			dialed := false
			webhook := notification.Webhook{
				Resolver: publicResolver(addresses...),
				DialContext: func(context.Context, string, string) (net.Conn, error) {
					dialed = true
					return nil, errors.New("must not dial")
				},
			}
			err := webhook.Send(context.Background(),
				notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
				"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
			var sendErr *notification.SendError
			if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookDestinationForbidden {
				t.Fatalf("Send = %v, want webhook_destination_forbidden", err)
			}
			if dialed {
				t.Fatal("a forbidden destination was dialed")
			}
		})
	}
}

// TestWebhook__Send_records_dns_and_dial_failures_as_transport verifies a
// resolution failure, an empty answer and an unreachable address carry
// webhook_transport_failed and never dial (NOTIFY-C-12).
func TestWebhook__Send_records_dns_and_dial_failures_as_transport(t *testing.T) {
	cases := map[string]notification.IPResolver{
		"dns failure": resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
			return nil, errors.New("no such host")
		}),
		"empty answer": resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
			return nil, nil
		}),
	}
	for name, resolver := range cases {
		t.Run(name, func(t *testing.T) {
			dialed := false
			webhook := notification.Webhook{
				Resolver: resolver,
				DialContext: func(context.Context, string, string) (net.Conn, error) {
					dialed = true
					return nil, errors.New("must not dial")
				},
			}
			err := webhook.Send(context.Background(),
				notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
				"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
			var sendErr *notification.SendError
			if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookTransportFailed {
				t.Fatalf("Send = %v, want webhook_transport_failed", err)
			}
			if dialed {
				t.Fatal("a failed resolution was dialed")
			}
		})
	}

	webhook := notification.Webhook{
		Resolver: publicResolver("8.8.8.8"),
		DialContext: func(context.Context, string, string) (net.Conn, error) {
			return nil, errors.New("dial tcp: connection refused")
		},
	}
	err := webhook.Send(context.Background(),
		notification.Channel{Name: "hooks", Endpoint: "https://hooks.example.test/kos"},
		"secret-1", notification.Message{TriggerUID: "t", SourceUID: "s"})
	var sendErr *notification.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason() != notification.ReasonWebhookTransportFailed {
		t.Fatalf("dial failure = %v, want webhook_transport_failed", err)
	}
}

// TestWebhook__Send_refuses_invalid_input_before_network verifies an invalid
// channel or message never resolves or dials (NOTIFY-C-1, NOTIFY-C-11).
func TestWebhook__Send_refuses_invalid_input_before_network(t *testing.T) {
	resolved := false
	webhook := notification.Webhook{
		Resolver: resolverFunc(func(context.Context, string, string) ([]net.IP, error) {
			resolved = true
			return []net.IP{net.ParseIP("8.8.8.8")}, nil
		}),
	}
	for name, test := range map[string]struct {
		channel notification.Channel
		secret  string
		message notification.Message
	}{
		"empty message":  {notification.Channel{Endpoint: "https://hooks.example.test/kos"}, "secret", notification.Message{}},
		"missing secret": {notification.Channel{Endpoint: "https://hooks.example.test/kos"}, "", notification.Message{TriggerUID: "t", SourceUID: "s"}},
		"http endpoint":  {notification.Channel{Endpoint: "http://hooks.example.test/kos"}, "secret", notification.Message{TriggerUID: "t", SourceUID: "s"}},
		"ip endpoint":    {notification.Channel{Endpoint: "https://8.8.8.8/kos"}, "secret", notification.Message{TriggerUID: "t", SourceUID: "s"}},
	} {
		t.Run(name, func(t *testing.T) {
			if err := webhook.Send(context.Background(), test.channel, test.secret, test.message); err == nil {
				t.Fatalf("Send accepted %s", name)
			}
		})
	}
	if resolved {
		t.Fatal("an invalid request was resolved")
	}
}
