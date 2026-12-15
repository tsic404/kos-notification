package harness

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// Identity is one issued certificate and its private key, in the forms both the
// product's TLS configuration and a file-based service take.
type Identity struct {
	// Certificate is the loaded key pair.
	Certificate tls.Certificate
	// CertPEM and KeyPEM are the PEM encodings.
	CertPEM []byte
	KeyPEM  []byte
}

// Fingerprint is the SHA-256 of the leaf certificate. An installation approval
// binds this value, not the private key (KOSD-C-113).
func (i Identity) Fingerprint() string {
	sum := sha256.Sum256(i.Certificate.Certificate[0])
	return hex.EncodeToString(sum[:])
}

// Files writes the pair into dir under prefix and returns both paths.
func (i Identity) Files(dir, prefix string) (certFile, keyFile string, err error) {
	certFile = filepath.Join(dir, prefix+".crt")
	keyFile = filepath.Join(dir, prefix+".key")
	if err := os.WriteFile(certFile, i.CertPEM, 0o600); err != nil {
		return "", "", fmt.Errorf("write %s: %w", certFile, err)
	}
	if err := os.WriteFile(keyFile, i.KeyPEM, 0o600); err != nil {
		return "", "", fmt.Errorf("write %s: %w", keyFile, err)
	}
	return certFile, keyFile, nil
}

// Authority is a test certificate authority that signs the fixture's serving
// and client certificates.
type Authority struct {
	certificate *x509.Certificate
	key         ed25519.PrivateKey
	pem         []byte
}

// NewAuthority creates one authority.
func NewAuthority() (*Authority, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate the authority key: %w", err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "kos-notification acceptance authority"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, public, private)
	if err != nil {
		return nil, fmt.Errorf("create the authority certificate: %w", err)
	}
	certificate, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, fmt.Errorf("parse the authority certificate: %w", err)
	}
	return &Authority{
		certificate: certificate,
		key:         private,
		pem:         pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}, nil
}

// Issue signs one leaf certificate for localhost and 127.0.0.1.
func (a *Authority) Issue(name string, usages ...x509.ExtKeyUsage) (Identity, error) {
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return Identity{}, fmt.Errorf("generate the %s key: %w", name, err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: name},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  usages,
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, a.certificate, public, a.key)
	if err != nil {
		return Identity{}, fmt.Errorf("sign the %s certificate: %w", name, err)
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(private)
	if err != nil {
		return Identity{}, fmt.Errorf("encode the %s key: %w", name, err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: encodedKey})
	certificate, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return Identity{}, fmt.Errorf("build the %s key pair: %w", name, err)
	}
	return Identity{Certificate: certificate, CertPEM: certPEM, KeyPEM: keyPEM}, nil
}

// Pool returns a pool that trusts this authority.
func (a *Authority) Pool() *x509.CertPool {
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(a.pem)
	return pool
}

// PEM returns the authority's certificate in PEM form.
func (a *Authority) PEM() []byte {
	return append([]byte(nil), a.pem...)
}

// ClientConfig presents identity and trusts roots. The two are separate so a
// test can present a certificate that the peer's authority did not sign.
func ClientConfig(identity Identity, roots *x509.CertPool) *tls.Config {
	return &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{identity.Certificate},
		RootCAs:      roots,
	}
}
