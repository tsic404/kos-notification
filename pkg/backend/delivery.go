package backend

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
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
// (KOSD-C-112, KOSD-C-114). It names metadata.uid, the projected
// <generation>.<credentialRevision> and the original endpoint string
// (NOTIFY-C-10).
func (c *ChannelCredentials) Grant(ctx context.Context, channel notification.Channel) (notification.CredentialGrant, bool, error) {
	if !channel.Deliverable() {
		return notification.CredentialGrant{}, false, &CredentialError{Code: CodeCredentialChannelNotDeliverable}
	}
	if channel.UID == "" || channel.Endpoint == "" || !notification.ValidConfigVersion(channel.ConfigVersion) {
		return notification.CredentialGrant{}, false, &CredentialError{
			Code:  CodeCredentialRequestInvalid,
			cause: fmt.Errorf("channel %s carries no uid, valid config version, or destination", channel.Name),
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
// product's hardened webhook sender, refuses a grant that expired or names
// another destination before the send, and never follows a redirect
// (NOTIFY-C-11, NOTIFY-ADR-001).
type WebhookSender struct {
	// Resolver resolves the destination's A/AAAA records; nil uses the system
	// resolver.
	Resolver notification.IPResolver
	// DialContext dials a verified address; nil uses a bounded net.Dialer.
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	// RootCAs verifies the destination certificate; nil uses system roots.
	RootCAs *x509.CertPool
	// Now supplies the current time; defaults to time.Now.
	Now func() time.Time
}

// Send posts one message with the plain secret; the backend uses SendGrant.
func (s WebhookSender) Send(ctx context.Context, channel notification.Channel, secret string, message notification.Message) error {
	return s.webhook().Send(ctx, channel, secret, message)
}

// SendGrant checks the grant, sends once to the approved destination, and
// returns a failure carrying the stable record reason (NOTIFY-C-12).
func (s WebhookSender) SendGrant(ctx context.Context, channel notification.Channel, grant notification.CredentialGrant, message notification.Message) error {
	if grant.Destination == "" || grant.Destination != channel.Endpoint {
		return &AttemptError{Code: CodeCredentialTargetMismatch}
	}
	if !grant.ExpiresAt.IsZero() && !s.now().Before(grant.ExpiresAt) {
		return &AttemptError{Code: CodeCredentialAttemptExpired}
	}
	webhook := s.webhook()
	// The deadline travels with the send, so an authorization that lapses
	// while DNS, dialing or TLS runs stops before the request is written
	// (NOTIFY-C-11).
	webhook.NotAfter = grant.ExpiresAt
	webhook.Now = s.Now
	err := webhook.Send(ctx, channel, grant.Secret, message)
	if err == nil {
		return nil
	}
	var sendErr *notification.SendError
	if errors.As(err, &sendErr) && sendErr.Reason() == notification.ReasonCredentialAttemptExpired {
		return &AttemptError{Code: CodeCredentialAttemptExpired}
	}
	return err
}

// webhook builds the product sender with the injected transport hooks.
func (s WebhookSender) webhook() notification.Webhook {
	return notification.Webhook{
		Resolver:    s.Resolver,
		DialContext: s.DialContext,
		RootCAs:     s.RootCAs,
	}
}

// now reads the clock.
func (s WebhookSender) now() time.Time {
	if s.Now != nil {
		return s.Now()
	}
	return time.Now()
}

// AttemptError is one failed send. Reason is the stable record code: a
// credential refusal, credential_attempt_expired, or the webhook reason the
// product sender produced (NOTIFY-C-12).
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
// NOTIFY-C-10 fixes the success shape to exactly {"bearerToken":"..."}; no
// other shape or extra field is accepted.
func bearerToken(credential json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(credential)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return "", credentialShapeError()
	}
	fields := map[string]json.RawMessage{}
	if err := json.Unmarshal(trimmed, &fields); err != nil || len(fields) != 1 {
		return "", credentialShapeError()
	}
	raw, ok := fields["bearerToken"]
	if !ok {
		return "", credentialShapeError()
	}
	var token string
	if err := json.Unmarshal(raw, &token); err != nil || token == "" || len(token) > 2048 {
		return "", credentialShapeError()
	}
	for index := 0; index < len(token); index++ {
		if token[index] <= 0x20 || token[index] >= 0x7f {
			return "", credentialShapeError()
		}
	}
	return token, nil
}

// credentialShapeError reports a credential object the webhook kind cannot use,
// without repeating any value.
func credentialShapeError() error {
	return &CredentialError{
		Code:  CodeCredentialRequestInvalid,
		cause: fmt.Errorf("the webhook credential object is not {\"bearerToken\": \"...\"}"),
	}
}
