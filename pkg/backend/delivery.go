package backend

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// ChannelCredentials is the delivery path's SecretSource: every attempt gets a
// fresh attempt id and one grant from the control plane (NOTIFY-C-10,
// NOTIFY-C-11). It never reads the control plane's credential store.
type ChannelCredentials struct {
	// Client is the mTLS credential-use client.
	Client *CredentialUseClient
	// newAttemptID makes one attempt's identity; tests replace it.
	newAttemptID func() (string, error)
}

// NewChannelCredentials builds the source.
func NewChannelCredentials(client *CredentialUseClient) (*ChannelCredentials, error) {
	if client == nil {
		return nil, fmt.Errorf("notification backend: the credential client is required")
	}
	return &ChannelCredentials{Client: client, newAttemptID: randomAttemptID}, nil
}

// Grant requests one attempt's credential from the control plane
// (KOSD-C-112, KOSD-C-114).
func (c *ChannelCredentials) Grant(ctx context.Context, channel notification.Channel) (notification.CredentialGrant, bool, error) {
	if channel.UID == "" || channel.ConfigVersion == "" || channel.Endpoint == "" {
		return notification.CredentialGrant{}, false, &CredentialError{
			Code:  CodeCredentialRequestInvalid,
			cause: fmt.Errorf("channel %s carries no uid, config version, or destination", channel.Name),
		}
	}
	attemptID, err := c.newAttemptID()
	if err != nil {
		return notification.CredentialGrant{}, false, &CredentialError{
			Code: CodeCredentialUseUnavailable, cause: err,
		}
	}
	result, err := c.Client.Use(ctx, CredentialUseRequest{
		AttemptID:     attemptID,
		ChannelUID:    channel.UID,
		ConfigVersion: channel.ConfigVersion,
		Destination:   channel.Endpoint,
	})
	if err != nil {
		return notification.CredentialGrant{}, false, err
	}
	secret, err := bearerToken(result.Credential)
	if err != nil {
		return notification.CredentialGrant{}, false, err
	}
	return notification.CredentialGrant{
		Secret:      secret,
		Destination: result.Destination,
		ExpiresAt:   result.ExpiresAt,
	}, true, nil
}

// Secret reports that the source cannot answer by name: the credential request
// names the native channel identity the delivery path reads (NOTIFY-C-10).
func (c *ChannelCredentials) Secret(context.Context, string) (string, bool, error) {
	return "", false, &CredentialError{
		Code:  CodeCredentialRequestInvalid,
		cause: fmt.Errorf("the credential source needs the channel identity"),
	}
}

// randomAttemptID makes one attempt's identity, fresh per try.
func randomAttemptID() (string, error) {
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", err
	}
	return "attempt-" + hex.EncodeToString(raw[:]), nil
}

// WebhookSender sends one message under one credential grant. It reuses the
// product's webhook sender, refuses a grant that expired before the send, and
// never follows a redirect (NOTIFY-C-11).
type WebhookSender struct {
	// Transport is the base transport; nil uses the default.
	Transport http.RoundTripper
	// Now supplies the current time; defaults to time.Now.
	Now func() time.Time
}

// Send posts one message with the plain secret; the backend uses SendGrant.
func (s WebhookSender) Send(ctx context.Context, channel notification.Channel, secret string, message notification.Message) error {
	return notification.Webhook{Client: s.client(&exchange{})}.Send(ctx, channel, secret, message)
}

// SendGrant checks the grant, sends once to the approved destination, and maps
// a failure to the code the attempt record carries (NOTIFY-C-12).
func (s WebhookSender) SendGrant(ctx context.Context, channel notification.Channel, grant notification.CredentialGrant, message notification.Message) error {
	if grant.Destination == "" {
		return &AttemptError{Code: CodeCredentialTargetMismatch}
	}
	if !grant.ExpiresAt.IsZero() && !s.now().Before(grant.ExpiresAt) {
		return &AttemptError{Code: CodeCredentialAttemptExpired}
	}
	target := channel
	target.Endpoint = grant.Destination
	observed := &exchange{}
	err := notification.Webhook{Client: s.client(observed)}.Send(ctx, target, grant.Secret, message)
	if err == nil {
		return nil
	}
	if !observed.responded {
		return &AttemptError{Code: CodeCredentialTransportFailed, cause: err}
	}
	return &AttemptError{Code: strconv.Itoa(observed.status), cause: err}
}

// client bounds one send and refuses redirects: a redirect is a response the
// attempt records, not a second destination to follow (NOTIFY-C-11).
func (s WebhookSender) client(observed *exchange) *http.Client {
	base := s.Transport
	if base == nil {
		base = http.DefaultTransport
	}
	return &http.Client{
		Timeout: notification.DeliveryTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
		Transport: &recordingTransport{base: base, exchange: observed},
	}
}

// now reads the clock.
func (s WebhookSender) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// exchange records whether the destination answered and with which status, so
// a transport failure and a response code stay distinguishable.
type exchange struct {
	responded bool
	status    int
}

// recordingTransport observes one request's response.
type recordingTransport struct {
	base     http.RoundTripper
	exchange *exchange
}

// RoundTrip forwards one request and records the response.
func (t *recordingTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	response, err := t.base.RoundTrip(request)
	if response != nil {
		t.exchange.responded = true
		t.exchange.status = response.StatusCode
	}
	return response, err
}

// AttemptError is one failed send. Reason is the stable record code: the
// response status, credential_transport_failed, or credential_attempt_expired
// (NOTIFY-C-12).
type AttemptError struct {
	Code  string
	cause error
}

// Error renders the code and the underlying failure; the credential is never
// part of either.
func (e *AttemptError) Error() string {
	if e.cause != nil {
		return e.Code + ": " + e.cause.Error()
	}
	return e.Code
}

// Reason returns the stable code a delivery record carries.
func (e *AttemptError) Reason() string { return e.Code }

// Unwrap exposes the send failure without rendering the credential.
func (e *AttemptError) Unwrap() error { return e.cause }

// bearerToken reads the webhook channel's token from the credential response.
// The credential stays opaque to the delivery path: the channel type alone
// names the field it uses.
func bearerToken(credential json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(credential)
	if len(trimmed) == 0 {
		return "", credentialShapeError()
	}
	if trimmed[0] == '"' {
		var token string
		if err := json.Unmarshal(trimmed, &token); err != nil || token == "" {
			return "", credentialShapeError()
		}
		return token, nil
	}
	if trimmed[0] != '{' {
		return "", credentialShapeError()
	}
	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(trimmed, &fields); err != nil {
		return "", credentialShapeError()
	}
	for _, name := range []string{"token", "secret", "value"} {
		raw, found := fields[name]
		if !found {
			continue
		}
		var token string
		if err := json.Unmarshal(raw, &token); err != nil || token == "" {
			continue
		}
		return token, nil
	}
	return "", credentialShapeError()
}

// credentialShapeError reports a credential object the webhook kind cannot use,
// without repeating any value.
func credentialShapeError() error {
	return &CredentialError{
		Code:  CodeCredentialRequestInvalid,
		cause: fmt.Errorf("the webhook credential object carries no token"),
	}
}
