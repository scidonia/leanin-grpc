package peers

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"testing"
)

func TestGenerateCertificatesPerRun(t *testing.T) {
	first, err := GenerateCertificates()
	if err != nil {
		t.Fatalf("GenerateCertificates first: %v", err)
	}
	second, err := GenerateCertificates()
	if err != nil {
		t.Fatalf("GenerateCertificates second: %v", err)
	}
	if bytes.Equal(first.CAPEM, second.CAPEM) {
		t.Fatal("two runs produced the same CA certificate")
	}
	if bytes.Equal(first.ServerCertPEM, second.ServerCertPEM) {
		t.Fatal("two runs produced the same server certificate")
	}
	if bytes.Equal(first.ServerKeyPEM, second.ServerKeyPEM) {
		t.Fatal("two runs produced the same server key")
	}

	block, _ := pem.Decode(first.ServerCertPEM)
	if block == nil {
		t.Fatal("server certificate is not PEM")
	}
	leaf, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse server certificate: %v", err)
	}
	if err := leaf.VerifyHostname("127.0.0.1"); err != nil {
		t.Errorf("leaf does not cover 127.0.0.1: %v", err)
	}
	if err := leaf.VerifyHostname("localhost"); err != nil {
		t.Errorf("leaf does not cover localhost: %v", err)
	}
	if err := leaf.VerifyHostname("example.com"); err == nil {
		t.Error("leaf unexpectedly covers example.com")
	}
	foundServerAuth := false
	for _, eku := range leaf.ExtKeyUsage {
		if eku == x509.ExtKeyUsageServerAuth {
			foundServerAuth = true
		}
	}
	if !foundServerAuth {
		t.Error("leaf is missing ServerAuth extended key usage")
	}
	if _, err := tls.X509KeyPair(first.ServerCertPEM, first.ServerKeyPEM); err != nil {
		t.Errorf("server certificate and key do not form a key pair: %v", err)
	}

	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(first.CAPEM) {
		t.Fatal("CA PEM not accepted by x509 pool")
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		Roots:     roots,
		DNSName:   "localhost",
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Errorf("leaf does not verify under its per-run CA: %v", err)
	}

	serverCfg := first.ServerTLSConfig()
	if len(serverCfg.NextProtos) != 1 || serverCfg.NextProtos[0] != "h2" {
		t.Errorf("server NextProtos = %v, want [h2]", serverCfg.NextProtos)
	}
	if len(serverCfg.Certificates) != 1 {
		t.Errorf("server certificates = %d, want 1", len(serverCfg.Certificates))
	}
	clientCfg := first.ClientTLSConfig()
	if clientCfg.InsecureSkipVerify {
		t.Error("client TLS config must verify certificates")
	}
	if len(clientCfg.NextProtos) != 1 || clientCfg.NextProtos[0] != "h2" {
		t.Errorf("client NextProtos = %v, want [h2]", clientCfg.NextProtos)
	}
	if clientCfg.RootCAs == nil {
		t.Error("client TLS config has no RootCAs")
	}

	dir := t.TempDir()
	paths, err := first.WriteDir(dir)
	if err != nil {
		t.Fatalf("WriteDir: %v", err)
	}
	for _, p := range []string{paths.CA, paths.Cert, paths.Key} {
		info, err := os.Stat(p)
		if err != nil {
			t.Errorf("stat %s: %v", p, err)
			continue
		}
		if info.Size() == 0 {
			t.Errorf("%s is empty", p)
		}
		if filepath.Dir(p) != dir {
			t.Errorf("%s not inside %s", p, dir)
		}
	}
}
