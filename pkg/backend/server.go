// Package backend is the notification delivery controller's independent
// backend (KOSD-C-106, NOTIFY-C-9): it serves the control plane's reconcile
// trigger over a private mTLS HTTPS endpoint, requests one delivery's
// credential from the control plane, sends it once to the approved
// destination, and writes one DeliveryRecord per attempt natively.
package backend

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tsic404/kos-notification/pkg/notification"
)

// Stable reconcile failure codes. The credential endpoint's codes are
// KOSD-C-114; these name the private trigger endpoint's own failures.
const (
	CodeReconcileForbidden   = "reconcile_forbidden"
	CodeReconcileInvalid     = "reconcile_request_invalid"
	CodeReconcileUnavailable = "reconcile_unavailable"
	CodeReconcileMethod      = "reconcile_method_not_allowed"
)

// DefaultAddress is the private HTTPS service's default port (KOSD-C-109).
const DefaultAddress = ":8443"

// ReconcileRequest is the trigger body KOSD-C-109 fixes: the object identity
// only, with the core group and cluster scope as empty strings.
type ReconcileRequest struct {
	Group     string `json:"group"`
	Resource  string `json:"resource"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
}

// RoundRunner runs one delivery round (KOSD-C-06).
type RoundRunner interface {
	Sync(ctx context.Context) (notification.Report, error)
}

// ServerConfig is the private endpoint's serving configuration.
type ServerConfig struct {
	// Address is the listen address; empty uses DefaultAddress.
	Address string
	// TLSCert and TLSKey are the backend's serving identity. The certificate
	// is also the client identity toward the control plane (KOSD-C-113).
	TLSCert string
	TLSKey  string
	// ClientCA is the CA that signs the control plane's client certificate.
	ClientCA string
}

// Server is the private reconcile endpoint. It holds the round serialization,
// the readiness evidence, and the stopped flag; it never serves business
// reads or writes beyond the delivery records the round writes.
type Server struct {
	address   string
	tlsConfig *tls.Config
	rounder   RoundRunner
	log       *slog.Logger

	ready    atomic.Bool
	stopping atomic.Bool
	rounds   sync.Mutex
	handler  http.Handler
}

// NewServer builds the private endpoint. It loads the serving identity and the
// control plane's client CA; a missing or unusable item is an error, so a
// server that cannot authenticate the control plane never starts.
func NewServer(cfg ServerConfig, rounder RoundRunner, logger *slog.Logger) (*Server, error) {
	if rounder == nil {
		return nil, fmt.Errorf("notification backend: no round runner")
	}
	address := strings.TrimSpace(cfg.Address)
	if address == "" {
		address = DefaultAddress
	}
	tlsConfig, err := ServerTLSConfig(cfg.TLSCert, cfg.TLSKey, cfg.ClientCA)
	if err != nil {
		return nil, err
	}
	server := &Server{
		address:   address,
		tlsConfig: tlsConfig,
		rounder:   rounder,
		log:       loggerOf(logger),
	}
	server.handler = server.routes()
	return server, nil
}

// ServerTLSConfig loads the shaping certificate pair and requires a client
// certificate signed by clientCAFile. A peer without a trusted certificate is
// rejected during the handshake (KOSD-C-109).
func ServerTLSConfig(certFile, keyFile, clientCAFile string) (*tls.Config, error) {
	if strings.TrimSpace(certFile) == "" || strings.TrimSpace(keyFile) == "" {
		return nil, fmt.Errorf("notification backend: the TLS certificate and key are required")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("notification backend: load the TLS identity: %w", err)
	}
	pool, err := caPool(clientCAFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    pool,
	}, nil
}

// ControlPlaneTLSConfig loads the backend's client identity toward the control
// plane and the CA that signs the control plane's server certificate. The
// backend presents the same approved identity it serves with (KOSD-C-113).
func ControlPlaneTLSConfig(certFile, keyFile, caFile string) (*tls.Config, error) {
	if strings.TrimSpace(certFile) == "" || strings.TrimSpace(keyFile) == "" {
		return nil, fmt.Errorf("notification backend: the TLS certificate and key are required")
	}
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("notification backend: load the control plane client identity: %w", err)
	}
	pool, err := caPool(caFile)
	if err != nil {
		return nil, err
	}
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
		RootCAs:      pool,
	}, nil
}

// caPool reads one PEM CA bundle.
func caPool(file string) (*x509.CertPool, error) {
	if strings.TrimSpace(file) == "" {
		return nil, fmt.Errorf("notification backend: a CA bundle is required")
	}
	encoded, err := os.ReadFile(file)
	if err != nil {
		return nil, fmt.Errorf("notification backend: read the CA bundle %s: %w", file, err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(encoded) {
		return nil, fmt.Errorf("notification backend: the CA bundle %s holds no certificate", file)
	}
	return pool, nil
}

// Run serves the private endpoint until ctx is canceled, then stops accepting
// rounds and waits for the in-flight round to finish (KOSD-C-111).
func (s *Server) Run(ctx context.Context) error {
	listener, err := net.Listen("tcp", s.address)
	if err != nil {
		return fmt.Errorf("notification backend: listen on %s: %w", s.address, err)
	}
	httpServer := &http.Server{
		Handler:           s.handler,
		TLSConfig:         s.tlsConfig,
		ReadHeaderTimeout: 10 * time.Second,
	}
	s.ready.Store(true)
	errCh := make(chan error, 1)
	go func() {
		errCh <- httpServer.ServeTLS(listener, "", "")
	}()
	select {
	case <-ctx.Done():
		s.ready.Store(false)
		s.stopping.Store(true)
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		shutdownErr := httpServer.Shutdown(shutdownCtx)
		serveErr := <-errCh
		if shutdownErr != nil {
			return fmt.Errorf("notification backend: stop the private endpoint: %w", shutdownErr)
		}
		if serveErr != nil && serveErr != http.ErrServerClosed {
			return serveErr
		}
		return nil
	case err := <-errCh:
		s.ready.Store(false)
		if err != nil && err != http.ErrServerClosed {
			return err
		}
		return nil
	}
}

// Ready reports whether the endpoint is configured and accepting rounds.
func (s *Server) Ready() bool { return s.readyForRounds() }

// Handler returns the private HTTP handler; the transport supplies the mTLS
// peer authentication.
func (s *Server) Handler() http.Handler { return s.handler }

// routes builds the two private endpoints.
func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/reconcile", s.handleReconcile)
	return mux
}

// handleReadyz reports readiness without a business write (KOSD-C-109).
func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeFailure(w, http.StatusMethodNotAllowed, CodeReconcileMethod, "就绪检查只接受 GET")
		return
	}
	if !s.readyForRounds() {
		writeFailure(w, http.StatusServiceUnavailable, CodeReconcileUnavailable, "后端当前不接受投递轮次")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleReconcile accepts one trigger, rejects an out-of-scope target, and runs
// one round serially (KOSD-C-109).
func (s *Server) handleReconcile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeFailure(w, http.StatusMethodNotAllowed, CodeReconcileMethod, "调和触发只接受 POST")
		return
	}
	if s.stopping.Load() {
		writeFailure(w, http.StatusServiceUnavailable, CodeReconcileUnavailable, "后端正在停止")
		return
	}
	request, err := decodeReconcile(r.Body)
	if err != nil {
		writeFailure(w, http.StatusBadRequest, CodeReconcileInvalid, err.Error())
		return
	}
	if !inScope(request.Group, request.Resource) {
		writeFailure(w, http.StatusForbidden, CodeReconcileForbidden,
			fmt.Sprintf("资源 %s/%s 不在投递控制器的范围内", request.Group, request.Resource))
		return
	}
	s.rounds.Lock()
	defer s.rounds.Unlock()
	if s.stopping.Load() {
		writeFailure(w, http.StatusServiceUnavailable, CodeReconcileUnavailable, "后端正在停止")
		return
	}
	if _, err := s.rounder.Sync(r.Context()); err != nil {
		s.log.Warn("notification delivery round failed", "error", err)
		writeFailure(w, http.StatusServiceUnavailable, CodeReconcileUnavailable, "投递轮次未完成，可以重试")
		return
	}
	if s.stopping.Load() || r.Context().Err() != nil {
		writeFailure(w, http.StatusServiceUnavailable, CodeReconcileUnavailable, "投递轮次随停止结束，可以重试")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// decodeReconcile reads one exact trigger body.
func decodeReconcile(body io.Reader) (ReconcileRequest, error) {
	request := ReconcileRequest{}
	decoder := json.NewDecoder(io.LimitReader(body, 1<<20))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return ReconcileRequest{}, fmt.Errorf("调和触发的 JSON 无法读取：%v", err)
	}
	if err := decoder.Decode(&struct{}{}); err != io.EOF {
		return ReconcileRequest{}, fmt.Errorf("调和触发带有多余内容")
	}
	if strings.TrimSpace(request.Resource) == "" || strings.TrimSpace(request.Name) == "" {
		return ReconcileRequest{}, fmt.Errorf("调和触发缺少 resource 或 name")
	}
	return request, nil
}

// inScope reports whether the trigger names a resource the delivery controller
// observes or writes: its own three classes and the core event group
// (KOSD-C-109, KOSD-C-107).
func inScope(group, resource string) bool {
	switch group {
	case notification.APIGroup:
		switch resource {
		case notification.ResourceChannel, notification.ResourceSubscription, notification.ResourceDeliveryRecord:
			return true
		}
	case "":
		return resource == "events"
	}
	return false
}

// readyForRounds reports whether the endpoint is ready: constructed and not
// stopping.
func (s *Server) readyForRounds() bool {
	return s.ready.Load() && !s.stopping.Load()
}

// writeFailure answers with the stable code and no credential or channel
// configuration (KOSD-C-114).
func writeFailure(w http.ResponseWriter, status int, code, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}{Code: code, Message: message})
}

// loggerOf returns the logger, or a discarding one.
func loggerOf(logger *slog.Logger) *slog.Logger {
	if logger != nil {
		return logger
	}
	return slog.New(slog.DiscardHandler)
}
