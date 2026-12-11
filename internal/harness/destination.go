package harness

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
)

// Destination is a webhook channel's real endpoint. It records every delivery
// and the credential it carried, answers with a scripted status, and can hold a
// request open so a stop is observed with an attempt still in flight
// (NOTIFY-AC-8).
type Destination struct {
	server *httptest.Server

	mutex          sync.Mutex
	hits           int
	authorizations []string
	reasons        []string
	status         int
	hold           chan struct{}
	entered        chan struct{}
}

// NewDestination starts one endpoint.
func NewDestination() *Destination {
	destination := &Destination{}
	destination.server = httptest.NewServer(destination)
	return destination
}

// URL is the endpoint the channel is configured with.
func (d *Destination) URL() string { return d.server.URL }

// Close releases a held delivery and stops the endpoint, so a failed assertion
// never leaves the suite waiting on a request.
func (d *Destination) Close() {
	d.Release()
	d.server.Close()
}

// SetStatus scripts the answer's status; the default is 204.
func (d *Destination) SetStatus(status int) {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	d.status = status
}

// Hold makes every following delivery wait until Release. Entered reports each
// delivery that reached the endpoint while it is held.
func (d *Destination) Hold() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.hold == nil {
		d.hold = make(chan struct{})
	}
	d.entered = make(chan struct{}, 8)
}

// Release lets the held deliveries finish.
func (d *Destination) Release() {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	if d.hold != nil {
		close(d.hold)
		d.hold = nil
	}
}

// Entered reports the deliveries that reached a held endpoint; nil before Hold.
func (d *Destination) Entered() <-chan struct{} {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.entered
}

// Hits counts the deliveries the endpoint received.
func (d *Destination) Hits() int {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return d.hits
}

// Authorizations returns each delivery's Authorization header, oldest first.
func (d *Destination) Authorizations() []string {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]string(nil), d.authorizations...)
}

// Reasons returns each delivery message's event reason, oldest first.
func (d *Destination) Reasons() []string {
	d.mutex.Lock()
	defer d.mutex.Unlock()
	return append([]string(nil), d.reasons...)
}

// ServeHTTP records one delivery and answers with the scripted status.
func (d *Destination) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	var message struct {
		Reason string `json:"reason"`
	}
	_ = json.NewDecoder(r.Body).Decode(&message)
	d.mutex.Lock()
	hold := d.hold
	entered := d.entered
	status := d.status
	d.mutex.Unlock()
	if entered != nil {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	if hold != nil {
		<-hold
	}
	d.mutex.Lock()
	d.hits++
	d.authorizations = append(d.authorizations, r.Header.Get("Authorization"))
	d.reasons = append(d.reasons, message.Reason)
	d.mutex.Unlock()
	if status == 0 {
		status = http.StatusNoContent
	}
	w.WriteHeader(status)
}
