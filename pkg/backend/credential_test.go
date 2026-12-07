package backend

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// credentialPlane starts a private control plane endpoint that requires the
// backend's client certificate.
func credentialPlane(t *testing.T, handler http.HandlerFunc) (*CredentialUseClient, *httptest.Server) {
	t.Helper()
	authority := newTestAuthority(t)
	_, _, serverCertificate := authority.issue(t, "control-plane", []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth})
	_, _, clientCertificate := authority.issue(t, "notification-backend", []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth})

	started := httptest.NewUnstartedServer(handler)
	started.Config.ErrorLog = log.New(io.Discard, "", 0)
	started.TLS = &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{serverCertificate},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    authority.pool(t),
	}
	started.StartTLS()
	t.Cleanup(started.Close)

	client, err := NewCredentialUseClient(started.URL, &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{clientCertificate},
		RootCAs:      authority.pool(t),
	})
	if err != nil {
		t.Fatalf("build the credential client: %v", err)
	}
	return client, started
}

// TestCredentialUseSendsMTLS verifies the request fields, path and mTLS peer,
// and that an echoing answer is returned with its expiry (KOSD-C-112,
// KOSD-C-113).
func TestCredentialUseSendsMTLS(t *testing.T) {
	var received CredentialUseRequest
	client, _ := credentialPlane(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != CredentialUsePath {
			t.Errorf("credential request path is %q, want %q", r.URL.Path, CredentialUsePath)
		}
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			t.Errorf("the credential request carried no verified client certificate")
		}
		if err := json.NewDecoder(r.Body).Decode(&received); err != nil {
			t.Errorf("decode the credential request: %v", err)
		}
		writeCredentialAnswer(t, w, received, "attempt-secret-1")
	})

	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42",
		Destination: "https://hooks.example.test/notify",
	}
	result, err := client.Use(context.Background(), request)
	if err != nil {
		t.Fatalf("request the credential: %v", err)
	}
	if received != request {
		t.Fatalf("the control plane received %+v, want %+v", received, request)
	}
	if result.AttemptID != request.AttemptID || result.ChannelUID != request.ChannelUID ||
		result.ConfigVersion != request.ConfigVersion || result.Destination != request.Destination {
		t.Errorf("the credential result does not echo the request: %+v", result)
	}
	if result.ExpiresAt.IsZero() || !result.ExpiresAt.After(time.Now()) {
		t.Errorf("the credential result expires at %v", result.ExpiresAt)
	}
	var credential struct {
		Token string `json:"token"`
	}
	if err := json.Unmarshal(result.Credential, &credential); err != nil || credential.Token != "attempt-secret-1" {
		t.Errorf("the credential object reads %s", result.Credential)
	}
}

// TestCredentialUseValidatesEcho verifies every echoed field is checked before
// the send (KOSD-C-114).
func TestCredentialUseValidatesEcho(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42",
		Destination: "https://hooks.example.test/notify",
	}
	mutations := map[string]func(map[string]any){
		"attemptID":     func(answer map[string]any) { answer["attemptID"] = "another-attempt" },
		"channelUID":    func(answer map[string]any) { answer["channelUID"] = "another-channel" },
		"configVersion": func(answer map[string]any) { answer["configVersion"] = "43" },
		"destination":   func(answer map[string]any) { answer["destination"] = "https://elsewhere.example.test" },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			client, _ := credentialPlane(t, func(w http.ResponseWriter, _ *http.Request) {
				answer := credentialAnswer(request, "attempt-secret-1")
				mutate(answer)
				writeAnswer(t, w, answer)
			})
			_, err := client.Use(context.Background(), request)
			if code := credentialCode(t, err); code != CodeCredentialRequestInvalid {
				t.Fatalf("the %s mismatch reads %q, want %q", name, code, CodeCredentialRequestInvalid)
			}
		})
	}
}

// TestCredentialUseMapsFailureCodes verifies the non-200 code mapping
// (KOSD-C-114).
func TestCredentialUseMapsFailureCodes(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42",
		Destination: "https://hooks.example.test/notify",
	}
	cases := []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{name: "forbidden", status: http.StatusForbidden, body: `{"code":"credential_use_forbidden"}`, want: CodeCredentialUseForbidden},
		{name: "invalid request", status: http.StatusBadRequest, body: `{"code":"credential_request_invalid"}`, want: CodeCredentialRequestInvalid},
		{name: "attempt closed", status: http.StatusConflict, body: `{"error":{"code":"credential_attempt_closed"}}`, want: CodeCredentialAttemptClosed},
		{name: "channel not deliverable", status: http.StatusConflict, body: `{"code":"credential_channel_not_deliverable"}`, want: CodeCredentialChannelNotDeliverable},
		{name: "target mismatch", status: http.StatusConflict, body: `{"code":"credential_target_mismatch"}`, want: CodeCredentialTargetMismatch},
		{name: "unknown conflict", status: http.StatusConflict, body: `{"code":"something_else"}`, want: CodeCredentialUseUnavailable},
		{name: "credential missing", status: http.StatusUnprocessableEntity, body: `{"code":"channel_credential_missing"}`, want: CodeChannelCredentialMissing},
		{name: "unavailable", status: http.StatusServiceUnavailable, body: `{"code":"credential_use_unavailable"}`, want: CodeCredentialUseUnavailable},
		{name: "unexpected", status: http.StatusInternalServerError, body: `{"code":"internal"}`, want: CodeCredentialUseUnavailable},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := credentialPlane(t, func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_, _ = w.Write([]byte(test.body))
			})
			_, err := client.Use(context.Background(), request)
			if code := credentialCode(t, err); code != test.want {
				t.Fatalf("status %d reads %q, want %q", test.status, code, test.want)
			}
			if strings.Contains(err.Error(), "attempt-secret") {
				t.Errorf("the failure carries a credential: %v", err)
			}
		})
	}
}

// TestCredentialUseValidatesResponseShape verifies a 200 answer without the
// no-store header, a UTC expiry, or an object credential is refused
// (KOSD-C-114).
func TestCredentialUseValidatesResponseShape(t *testing.T) {
	request := CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42",
		Destination: "https://hooks.example.test/notify",
	}
	cases := []struct {
		name   string
		write  func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest)
		reason string
	}{
		{
			name: "expiry not UTC",
			write: func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest) {
				answer := credentialAnswer(request, "attempt-secret-1")
				answer["expiresAt"] = "2026-12-07T10:00:00+08:00"
				writeCredentialHeaders(w)
				writeAnswerBody(t, w, answer)
			},
			reason: CodeCredentialRequestInvalid,
		},
		{
			name: "credential not an object",
			write: func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest) {
				answer := credentialAnswer(request, "attempt-secret-1")
				answer["credential"] = "attempt-secret-1"
				writeCredentialHeaders(w)
				writeAnswerBody(t, w, answer)
			},
			reason: CodeCredentialRequestInvalid,
		},
		{
			name: "no-store missing",
			write: func(t *testing.T, w http.ResponseWriter, request CredentialUseRequest) {
				writeAnswerBody(t, w, credentialAnswer(request, "attempt-secret-1"))
			},
			reason: CodeCredentialUseUnavailable,
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			client, _ := credentialPlane(t, func(w http.ResponseWriter, _ *http.Request) {
				test.write(t, w, request)
			})
			_, err := client.Use(context.Background(), request)
			if code := credentialCode(t, err); code != test.reason {
				t.Fatalf("the malformed answer reads %q, want %q", code, test.reason)
			}
		})
	}
}

// TestCredentialUseRejectsIncompleteRequest verifies a request field is never
// sent empty (KOSD-C-112).
func TestCredentialUseRejectsIncompleteRequest(t *testing.T) {
	called := make(chan struct{}, 1)
	client, _ := credentialPlane(t, func(http.ResponseWriter, *http.Request) {
		select {
		case called <- struct{}{}:
		default:
		}
	})
	for _, request := range []CredentialUseRequest{
		{ChannelUID: "channel-uid", ConfigVersion: "42", Destination: "https://hooks.example.test"},
		{AttemptID: "attempt-1", ConfigVersion: "42", Destination: "https://hooks.example.test"},
		{AttemptID: "attempt-1", ChannelUID: "channel-uid", Destination: "https://hooks.example.test"},
		{AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42"},
	} {
		_, err := client.Use(context.Background(), request)
		if code := credentialCode(t, err); code != CodeCredentialRequestInvalid {
			t.Errorf("an incomplete request reads %q, want %q", code, CodeCredentialRequestInvalid)
		}
	}
	select {
	case <-called:
		t.Fatalf("an incomplete request reached the control plane")
	default:
	}
}

// TestCredentialUseMapsTransportFailure verifies no answer reads as a
// transport failure, not as the control plane's retryable unavailable answer
// (NOTIFY-C-12, KOSD-C-114).
func TestCredentialUseMapsTransportFailure(t *testing.T) {
	client, started := credentialPlane(t, func(http.ResponseWriter, *http.Request) {})
	started.Close()
	_, err := client.Use(context.Background(), CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42",
		Destination: "https://hooks.example.test/notify",
	})
	if code := credentialCode(t, err); code != CodeCredentialTransportFailed {
		t.Fatalf("a transport failure reads %q, want %q", code, CodeCredentialTransportFailed)
	}
}

// TestCredentialUseSurfacesNoCredential verifies a failure body containing the
// credential does not echo it (NOTIFY-C-5).
func TestCredentialUseSurfacesNoCredential(t *testing.T) {
	const secret = "never-log-this-credential"
	client, _ := credentialPlane(t, func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`{"code":"credential_use_forbidden","credential":{"token":"` + secret + `"}}`))
	})
	_, err := client.Use(context.Background(), CredentialUseRequest{
		AttemptID: "attempt-1", ChannelUID: "channel-uid", ConfigVersion: "42",
		Destination: "https://hooks.example.test/notify",
	})
	if err == nil {
		t.Fatalf("the forbidden request succeeded")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("the credential failure renders the credential: %v", err)
	}
}

// credentialCode reads the stable code one credential failure carries.
func credentialCode(t *testing.T, err error) string {
	t.Helper()
	if err == nil {
		t.Fatalf("the credential request succeeded unexpectedly")
	}
	var coded *CredentialError
	if !errors.As(err, &coded) {
		t.Fatalf("the credential failure is %T, want *CredentialError: %v", err, err)
	}
	return coded.Code
}

// credentialAnswer builds one valid echo.
func credentialAnswer(request CredentialUseRequest, secret string) map[string]any {
	return map[string]any{
		"attemptID":     request.AttemptID,
		"channelUID":    request.ChannelUID,
		"configVersion": request.ConfigVersion,
		"destination":   request.Destination,
		"expiresAt":     time.Now().Add(30 * time.Second).UTC().Format(time.RFC3339),
		"credential":    map[string]any{"token": secret},
	}
}

// writeCredentialAnswer writes one valid answer.
func writeCredentialAnswer(t *testing.T, w http.ResponseWriter, request CredentialUseRequest, secret string) {
	t.Helper()
	writeCredentialHeaders(w)
	writeAnswerBody(t, w, credentialAnswer(request, secret))
}

// writeCredentialHeaders writes the cache directive the contract fixes.
func writeCredentialHeaders(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
}

// writeAnswer writes one already-built answer with the no-store header.
func writeAnswer(t *testing.T, w http.ResponseWriter, answer map[string]any) {
	t.Helper()
	writeCredentialHeaders(w)
	writeAnswerBody(t, w, answer)
}

// writeAnswerBody encodes one answer.
func writeAnswerBody(t *testing.T, w http.ResponseWriter, answer map[string]any) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(answer); err != nil {
		t.Errorf("encode the answer: %v", err)
	}
}
