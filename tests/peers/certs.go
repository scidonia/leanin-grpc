package peers

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// CertPaths holds the files written by Certificates.WriteDir.
type CertPaths struct {
	CA   string
	Cert string
	Key  string
}

// Certificates is a fresh per-run CA and server leaf certificate for loopback
// TLS HTTP/2 peers. The leaf is valid for 127.0.0.1 and localhost.
type Certificates struct {
	CAPEM         []byte
	ServerCertPEM []byte
	ServerKeyPEM  []byte

	caPool     *x509.CertPool
	serverCert tls.Certificate
}

// GenerateCertificates creates a new CA and leaf key pair on every call.
func GenerateCertificates() (*Certificates, error) {
	now := time.Now()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate CA key: %w", err)
	}
	caSerial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	caTemplate := &x509.Certificate{
		SerialNumber:          caSerial,
		Subject:               pkix.Name{CommonName: "LeanIn loopback test CA"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		return nil, fmt.Errorf("create CA certificate: %w", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return nil, fmt.Errorf("parse CA certificate: %w", err)
	}

	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("generate server key: %w", err)
	}
	leafSerial, err := randomSerial()
	if err != nil {
		return nil, err
	}
	leafTemplate := &x509.Certificate{
		SerialNumber:          leafSerial,
		Subject:               pkix.Name{CommonName: "LeanIn loopback peer"},
		NotBefore:             now.Add(-time.Minute),
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTemplate, caCert, &leafKey.PublicKey, caKey)
	if err != nil {
		return nil, fmt.Errorf("create server certificate: %w", err)
	}
	leafKeyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		return nil, fmt.Errorf("marshal server key: %w", err)
	}

	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})
	leafPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: leafKeyDER})

	serverCert, err := tls.X509KeyPair(leafPEM, keyPEM)
	if err != nil {
		return nil, fmt.Errorf("load server key pair: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("build CA pool: PEM not accepted")
	}

	return &Certificates{
		CAPEM:         caPEM,
		ServerCertPEM: leafPEM,
		ServerKeyPEM:  keyPEM,
		caPool:        pool,
		serverCert:    serverCert,
	}, nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("generate serial number: %w", err)
	}
	if n.Sign() == 0 {
		n = big.NewInt(1)
	}
	return n, nil
}

// CAPool returns a certificate pool trusting this certificate's CA.
func (c *Certificates) CAPool() *x509.CertPool {
	return c.caPool
}

// ServerTLSConfig returns a server TLS configuration presenting the per-run
// leaf certificate and negotiating ALPN h2.
func (c *Certificates) ServerTLSConfig() *tls.Config {
	return &tls.Config{
		Certificates: []tls.Certificate{c.serverCert},
		NextProtos:   []string{"h2"},
		MinVersion:   tls.VersionTLS12,
	}
}

// ClientTLSConfig returns a client TLS configuration trusting the per-run CA
// and negotiating ALPN h2.
func (c *Certificates) ClientTLSConfig() *tls.Config {
	return &tls.Config{
		RootCAs:    c.caPool,
		NextProtos: []string{"h2"},
		MinVersion: tls.VersionTLS12,
	}
}

// WriteDir writes ca.pem, server.pem and server.key.pem into dir, creating it
// when needed, and returns their paths.
func (c *Certificates) WriteDir(dir string) (CertPaths, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return CertPaths{}, fmt.Errorf("create certificate directory %q: %w", dir, err)
	}
	paths := CertPaths{
		CA:   filepath.Join(dir, "ca.pem"),
		Cert: filepath.Join(dir, "server.pem"),
		Key:  filepath.Join(dir, "server.key.pem"),
	}
	files := []struct {
		path string
		data []byte
		mode os.FileMode
	}{
		{paths.CA, c.CAPEM, 0o644},
		{paths.Cert, c.ServerCertPEM, 0o644},
		{paths.Key, c.ServerKeyPEM, 0o600},
	}
	for _, f := range files {
		if err := os.WriteFile(f.path, f.data, f.mode); err != nil {
			return CertPaths{}, fmt.Errorf("write %q: %w", f.path, err)
		}
	}
	return paths, nil
}
