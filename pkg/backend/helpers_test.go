package backend

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// roundRecorder is one test round runner.
type roundRecorder struct {
	mutex   sync.Mutex
	calls   int
	reports []notification.Report
	err     error
}

// Sync records one round.
func (r *roundRecorder) Sync(context.Context) (notification.Report, error) {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	r.calls++
	if r.err != nil {
		return notification.Report{}, r.err
	}
	return notification.Report{}, nil
}

// Calls returns how many rounds ran.
func (r *roundRecorder) Calls() int {
	r.mutex.Lock()
	defer r.mutex.Unlock()
	return r.calls
}

// newBareServer builds a server without TLS material for handler tests.
func newBareServer(rounder RoundRunner) *Server {
	server := &Server{rounder: rounder, log: loggerOf(nil)}
	server.handler = server.routes()
	return server
}

// roundTripFunc adapts one function to http.RoundTripper, so a sender case can
// observe the request without a socket.
type roundTripFunc func(*http.Request) (*http.Response, error)

// RoundTrip runs the scripted exchange.
func (f roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

// httpResponse builds one scripted answer.
func httpResponse(status int, body string) *http.Response {
	return &http.Response{
		StatusCode: status,
		Status:     fmt.Sprintf("%d %s", status, http.StatusText(status)),
		Header:     http.Header{},
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

// expectedTriggerUID computes NOTIFY-C-2's trigger UID independently of the
// implementation.
func expectedTriggerUID(sourceEventUID, subscriptionUID string) string {
	digest := sha256.New()
	var length [4]byte
	for _, value := range []string{sourceEventUID, subscriptionUID} {
		binary.BigEndian.PutUint32(length[:], uint32(len(value)))
		digest.Write(length[:])
		digest.Write([]byte(value))
	}
	return fmt.Sprintf("%x", digest.Sum(nil))
}
