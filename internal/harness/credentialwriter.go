package harness

import (
	"context"
	"fmt"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// CredentialWriter is the control plane's channel credential store as the
// product's configuration write path sees it: a channel write registers or
// revokes the secret the private entry later delivers, and a failed object write
// restores the registration it replaced (KOSD-C-14, NOTIFY-C-5).
type CredentialWriter struct {
	Plane *CredentialPlane
}

// Put registers the channel's credential, or revokes it when it is empty.
func (w CredentialWriter) Put(_ context.Context, channel string, credential notification.Credential) (notification.Restore, error) {
	if channel == "" {
		return nil, fmt.Errorf("credential store: channel name is empty")
	}
	previous, existed := w.Plane.Credential(channel)
	if err := w.Plane.SetCredential(channel, credential.Reveal()); err != nil {
		return nil, err
	}
	return func(context.Context) error {
		if existed {
			return w.Plane.SetCredential(channel, previous)
		}
		return w.Plane.SetCredential(channel, "")
	}, nil
}

// Configured reports whether the channel has a credential.
func (w CredentialWriter) Configured(_ context.Context, channel string) (bool, error) {
	credential, _ := w.Plane.Credential(channel)
	return credential != "", nil
}
