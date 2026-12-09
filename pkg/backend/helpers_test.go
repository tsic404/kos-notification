package backend

import (
	"context"
	"net/http"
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
