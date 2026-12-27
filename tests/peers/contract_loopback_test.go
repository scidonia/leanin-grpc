package peers_test

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"leanin-grpc/tests/peers"
)

type t0l1Peer struct {
	addr  string
	certs *peers.Certificates
}

func t0l1CheckAddr(t *testing.T, addr string) int {
	t.Helper()
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split address %q: %v", addr, err)
	}
	if host != "127.0.0.1" {
		t.Errorf("address host = %q in %q, want exact 127.0.0.1", host, addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		t.Errorf("address port = %q in %q, want nonzero 1..65535", portStr, addr)
	}
	return port
}

func TestT0L1LoopbackEphemeralAddresses(t *testing.T) {
	factories := []struct {
		name  string
		start func(t *testing.T) t0l1Peer
	}{
		{
			name: "grpc",
			start: func(t *testing.T) t0l1Peer {
				peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
				if err != nil {
					t.Fatalf("StartGRPCPeer: %v", err)
				}
				t.Cleanup(func() { _ = peer.Close() })
				return t0l1Peer{addr: peer.Addr(), certs: peer.Certificates()}
			},
		},
		{
			name: "raw",
			start: func(t *testing.T) t0l1Peer {
				peer, err := peers.StartRawPeer(peers.RawPeerOptions{})
				if err != nil {
					t.Fatalf("StartRawPeer: %v", err)
				}
				t.Cleanup(func() { _ = peer.Close() })
				return t0l1Peer{addr: peer.Addr(), certs: peer.Certificates()}
			},
		},
	}
	for _, fac := range factories {
		t.Run(fac.name, func(t *testing.T) {
			first := fac.start(t)
			second := fac.start(t)
			port1 := t0l1CheckAddr(t, first.addr)
			port2 := t0l1CheckAddr(t, second.addr)
			if first.addr == second.addr || port1 == port2 {
				t.Errorf("simultaneous peers share address/port: %q and %q", first.addr, second.addr)
			}
			for _, item := range []struct {
				label string
				peer  t0l1Peer
			}{
				{"first", first},
				{"second", second},
			} {
				conn, err := tls.Dial("tcp", item.peer.addr, item.peer.certs.ClientTLSConfig())
				if err != nil {
					t.Errorf("%s peer TLS dial %s: %v", item.label, item.peer.addr, err)
					continue
				}
				if proto := conn.ConnectionState().NegotiatedProtocol; proto != "h2" {
					t.Errorf("%s peer ALPN = %q, want h2", item.label, proto)
				}
				_ = conn.Close()
			}
		})
	}
}

func t0l2ParseLeaf(t *testing.T, certPEM []byte) *x509.Certificate {
	t.Helper()
	block, _ := pem.Decode(certPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		t.Fatalf("failed to decode certificate PEM block (type %v)", block)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatalf("parse certificate: %v", err)
	}
	return cert
}

func t0l2ParsePool(t *testing.T, caPEM []byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("CA PEM not accepted into cert pool")
	}
	return pool
}

func t0l2AssertNextProtosH2(t *testing.T, label string, cfg *tls.Config) {
	t.Helper()
	if cfg == nil {
		t.Errorf("%s is nil", label)
		return
	}
	if len(cfg.NextProtos) != 1 || cfg.NextProtos[0] != "h2" {
		t.Errorf("%s NextProtos = %v, want [h2]", label, cfg.NextProtos)
	}
}

func t0l2AssertCertsDiffer(t *testing.T, label string, a, b *peers.Certificates) {
	t.Helper()
	if bytes.Equal(a.CAPEM, b.CAPEM) {
		t.Errorf("%s: CAPEM bytes are identical across runs", label)
	}
	if bytes.Equal(a.ServerCertPEM, b.ServerCertPEM) {
		t.Errorf("%s: ServerCertPEM bytes are identical across runs", label)
	}
	if bytes.Equal(a.ServerKeyPEM, b.ServerKeyPEM) {
		t.Errorf("%s: ServerKeyPEM bytes are identical across runs", label)
	}
}

func TestT0L2PerRunCertificates(t *testing.T) {
	c1, err := peers.GenerateCertificates()
	if err != nil {
		t.Fatalf("GenerateCertificates first: %v", err)
	}
	c2, err := peers.GenerateCertificates()
	if err != nil {
		t.Fatalf("GenerateCertificates second: %v", err)
	}
	t0l2AssertCertsDiffer(t, "GenerateCertificates pair", c1, c2)

	leaf := t0l2ParseLeaf(t, c1.ServerCertPEM)
	if err := leaf.VerifyHostname("127.0.0.1"); err != nil {
		t.Errorf("leaf VerifyHostname(127.0.0.1): %v", err)
	}
	if err := leaf.VerifyHostname("localhost"); err != nil {
		t.Errorf("leaf VerifyHostname(localhost): %v", err)
	}
	if err := leaf.VerifyHostname("example.com"); err == nil {
		t.Error("leaf VerifyHostname(example.com) succeeded, want failure")
	}
	hasIP := false
	for _, ip := range leaf.IPAddresses {
		if ip.Equal(net.ParseIP("127.0.0.1")) {
			hasIP = true
		}
	}
	if !hasIP {
		t.Errorf("leaf IP SANs = %v, want 127.0.0.1", leaf.IPAddresses)
	}
	hasDNS := false
	for _, name := range leaf.DNSNames {
		if name == "localhost" {
			hasDNS = true
		}
	}
	if !hasDNS {
		t.Errorf("leaf DNS SANs = %v, want localhost", leaf.DNSNames)
	}
	hasServerAuth := false
	for _, usage := range leaf.ExtKeyUsage {
		if usage == x509.ExtKeyUsageServerAuth {
			hasServerAuth = true
		}
	}
	if !hasServerAuth {
		t.Errorf("leaf ExtKeyUsage = %v, want ExtKeyUsageServerAuth", leaf.ExtKeyUsage)
	}

	if _, err := tls.X509KeyPair(c1.ServerCertPEM, c1.ServerKeyPEM); err != nil {
		t.Errorf("tls.X509KeyPair(cert, key): %v", err)
	}
	roots := t0l2ParsePool(t, c1.CAPEM)
	for _, name := range []string{"127.0.0.1", "localhost"} {
		if _, err := leaf.Verify(x509.VerifyOptions{
			DNSName:   name,
			Roots:     roots,
			KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		}); err != nil {
			t.Errorf("leaf does not verify under own CAPEM for %q: %v", name, err)
		}
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		DNSName:   "example.com",
		Roots:     roots,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err == nil {
		t.Error("leaf verified for example.com under own CA, want failure")
	}

	serverCfg := c1.ServerTLSConfig()
	t0l2AssertNextProtosH2(t, "ServerTLSConfig", serverCfg)
	if len(serverCfg.Certificates) == 0 || len(serverCfg.Certificates[0].Certificate) == 0 || !bytes.Equal(serverCfg.Certificates[0].Certificate[0], leaf.Raw) {
		t.Errorf("ServerTLSConfig does not present the generated leaf certificate")
	}
	clientCfg := c1.ClientTLSConfig()
	t0l2AssertNextProtosH2(t, "ClientTLSConfig", clientCfg)
	if clientCfg.RootCAs == nil {
		t.Error("ClientTLSConfig RootCAs is nil, want per-run CA pool")
	}
	if clientCfg.InsecureSkipVerify {
		t.Error("ClientTLSConfig InsecureSkipVerify = true, want false")
	}
	if _, err := leaf.Verify(x509.VerifyOptions{
		DNSName:   "127.0.0.1",
		Roots:     clientCfg.RootCAs,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Errorf("leaf does not verify under ClientTLSConfig RootCAs: %v", err)
	}

	grpcPeer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		t.Fatalf("StartGRPCPeer zero options: %v", err)
	}
	t.Cleanup(func() { _ = grpcPeer.Close() })
	rawPeer, err := peers.StartRawPeer(peers.RawPeerOptions{})
	if err != nil {
		t.Fatalf("StartRawPeer zero options: %v", err)
	}
	t.Cleanup(func() { _ = rawPeer.Close() })
	grpcCerts := grpcPeer.Certificates()
	rawCerts := rawPeer.Certificates()
	t0l2AssertCertsDiffer(t, "zero-option gRPC peer vs raw peer", grpcCerts, rawCerts)
	t0l2AssertCertsDiffer(t, "GenerateCertificates vs gRPC peer", c1, grpcCerts)
	t0l2AssertCertsDiffer(t, "GenerateCertificates vs raw peer", c1, rawCerts)

	conn, err := tls.Dial("tcp", grpcPeer.Addr(), grpcCerts.ClientTLSConfig())
	if err != nil {
		t.Fatalf("same-run TLS handshake to gRPC peer: %v", err)
	}
	if proto := conn.ConnectionState().NegotiatedProtocol; proto != "h2" {
		t.Errorf("same-run TLS ALPN = %q, want h2", proto)
	}
	_ = conn.Close()

	crossCerts, err := peers.GenerateCertificates()
	if err != nil {
		t.Fatalf("GenerateCertificates cross-run: %v", err)
	}
	crossConn, err := tls.Dial("tcp", grpcPeer.Addr(), crossCerts.ClientTLSConfig())
	if err == nil {
		_ = crossConn.Close()
		t.Fatal("cross-run TLS handshake succeeded, want certificate verification failure")
	}
	var unknown x509.UnknownAuthorityError
	var verifyErr *tls.CertificateVerificationError
	if !errors.As(err, &unknown) && !errors.As(err, &verifyErr) {
		t.Errorf("cross-run TLS handshake error = %v, want certificate verification failure", err)
	}

	dir := t.TempDir()
	paths, err := c1.WriteDir(dir)
	if err != nil {
		t.Fatalf("WriteDir: %v", err)
	}
	if paths.CA != filepath.Join(dir, "ca.pem") {
		t.Errorf("WriteDir CA path = %q, want %q", paths.CA, filepath.Join(dir, "ca.pem"))
	}
	if paths.Cert != filepath.Join(dir, "server.pem") {
		t.Errorf("WriteDir Cert path = %q, want %q", paths.Cert, filepath.Join(dir, "server.pem"))
	}
	if paths.Key != filepath.Join(dir, "server.key.pem") {
		t.Errorf("WriteDir Key path = %q, want %q", paths.Key, filepath.Join(dir, "server.key.pem"))
	}
	caFile, err := os.ReadFile(paths.CA)
	if err != nil {
		t.Fatalf("read written ca.pem: %v", err)
	}
	certFile, err := os.ReadFile(paths.Cert)
	if err != nil {
		t.Fatalf("read written server.pem: %v", err)
	}
	keyFile, err := os.ReadFile(paths.Key)
	if err != nil {
		t.Fatalf("read written server.key.pem: %v", err)
	}
	if len(caFile) == 0 || len(certFile) == 0 || len(keyFile) == 0 {
		t.Errorf("written certificate files must be non-empty: ca=%d cert=%d key=%d", len(caFile), len(certFile), len(keyFile))
	}
	if !bytes.Equal(caFile, c1.CAPEM) {
		t.Error("written ca.pem bytes differ from Certificates.CAPEM")
	}
	if !bytes.Equal(certFile, c1.ServerCertPEM) {
		t.Error("written server.pem bytes differ from Certificates.ServerCertPEM")
	}
	if !bytes.Equal(keyFile, c1.ServerKeyPEM) {
		t.Error("written server.key.pem bytes differ from Certificates.ServerKeyPEM")
	}
	info, err := os.Stat(paths.Key)
	if err != nil {
		t.Fatalf("stat server.key.pem: %v", err)
	}
	if mode := info.Mode().Perm(); mode != 0o600 {
		t.Errorf("server.key.pem mode = %o, want 600", mode)
	}
	caBlock, _ := pem.Decode(caFile)
	if caBlock == nil {
		t.Fatal("written ca.pem is not parseable PEM")
	}
	if _, err := x509.ParseCertificate(caBlock.Bytes); err != nil {
		t.Errorf("written ca.pem certificate parse: %v", err)
	}
	_ = t0l2ParseLeaf(t, certFile)
	if _, err := tls.X509KeyPair(certFile, keyFile); err != nil {
		t.Errorf("written server.pem/server.key.pem do not parse as TLS key pair: %v", err)
	}
}

const (
	t0l3FrameHeaders   uint8 = 0x1
	t0l3FrameSettings  uint8 = 0x4
	t0l3FlagEndHeaders uint8 = 0x4
)

func t0l3AppendString(dst []byte, s string) []byte {
	l := len(s)
	if l < 127 {
		dst = append(dst, byte(l))
	} else {
		dst = append(dst, 127)
		l -= 127
		for l >= 128 {
			dst = append(dst, byte(l&0x7f)|0x80)
			l >>= 7
		}
		dst = append(dst, byte(l))
	}
	return append(dst, s...)
}

func t0l3EncodeHeaders(fields [][2]string) []byte {
	var out []byte
	for _, f := range fields {
		out = append(out, 0x00)
		out = t0l3AppendString(out, f[0])
		out = t0l3AppendString(out, f[1])
	}
	return out
}

func t0l3WriteFrame(w io.Writer, typ, flags uint8, streamID uint32, payload []byte) error {
	var hdr [9]byte
	n := len(payload)
	hdr[0] = byte(n >> 16)
	hdr[1] = byte(n >> 8)
	hdr[2] = byte(n)
	hdr[3] = typ
	hdr[4] = flags
	binary.BigEndian.PutUint32(hdr[5:9], streamID&0x7fffffff)
	buf := append(hdr[:], payload...)
	for len(buf) > 0 {
		written, err := w.Write(buf)
		if err != nil {
			return err
		}
		if written == 0 {
			return io.ErrShortWrite
		}
		buf = buf[written:]
	}
	return nil
}

func t0l3FrameMessage(payload []byte) []byte {
	out := make([]byte, 5+len(payload))
	binary.BigEndian.PutUint32(out[1:5], uint32(len(payload)))
	copy(out[5:], payload)
	return out
}

func t0l3SendHangingHeaders(t *testing.T, addr string, certs *peers.Certificates) {
	t.Helper()
	conn, err := tls.Dial("tcp", addr, certs.ClientTLSConfig())
	if err != nil {
		t.Fatalf("dial hanging raw client %s: %v", addr, err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	if proto := conn.ConnectionState().NegotiatedProtocol; proto != "h2" {
		t.Fatalf("raw client ALPN = %q, want h2", proto)
	}
	if _, err := conn.Write([]byte("PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")); err != nil {
		t.Fatalf("write client preface: %v", err)
	}
	if err := t0l3WriteFrame(conn, t0l3FrameSettings, 0, 0, nil); err != nil {
		t.Fatalf("write client SETTINGS: %v", err)
	}
	fields := [][2]string{
		{":method", "POST"},
		{":scheme", "https"},
		{":authority", addr},
		{":path", "/hang"},
	}
	if err := t0l3WriteFrame(conn, t0l3FrameHeaders, t0l3FlagEndHeaders, 1, t0l3EncodeHeaders(fields)); err != nil {
		t.Fatalf("write hanging request HEADERS: %v", err)
	}
}

func TestT0L3CleanShutdown(t *testing.T) {
	t.Run("grpc", func(t *testing.T) {
		peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
		if err != nil {
			t.Fatalf("StartGRPCPeer: %v", err)
		}
		certs := peer.Certificates()
		tr := &http.Transport{
			TLSClientConfig:   certs.ClientTLSConfig(),
			ForceAttemptHTTP2: true,
		}
		t.Cleanup(tr.CloseIdleConnections)
		client := &http.Client{Transport: tr}

		type callResult struct {
			resp *http.Response
			err  error
		}
		callCh := make(chan callResult, 1)
		go func() {
			req, err := http.NewRequest(http.MethodPost, "https://"+peer.Addr()+"/leanin.grpc.test.Interop/Unary", bytes.NewReader(t0l3FrameMessage([]byte("slow"))))
			if err != nil {
				callCh <- callResult{err: err}
				return
			}
			req.Header.Set("Content-Type", "application/grpc")
			req.Header.Set("x-grpc-test-delay-ms", "5000")
			resp, err := client.Do(req)
			if err != nil {
				callCh <- callResult{err: err}
				return
			}
			_, readErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if readErr != nil {
				callCh <- callResult{resp: resp, err: readErr}
				return
			}
			callCh <- callResult{resp: resp}
		}()
		time.Sleep(200 * time.Millisecond)

		closeCh := make(chan error, 1)
		go func() { closeCh <- peer.Close() }()
		select {
		case err := <-closeCh:
			if err != nil {
				t.Fatalf("GRPCPeer.Close: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("GRPCPeer.Close did not return within 2s (awaited delayed handler?)")
		}
		select {
		case res := <-callCh:
			if res.err == nil {
				t.Error("in-flight delayed unary call unexpectedly succeeded after Close")
			}
		case <-time.After(5 * time.Second):
			t.Fatal("in-flight delayed unary call did not end after Close")
		}
		if err := peer.Close(); err != nil {
			t.Errorf("second GRPCPeer.Close = %v, want nil", err)
		}
		if conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", peer.Addr(), certs.ClientTLSConfig()); err == nil {
			_ = conn.Close()
			t.Errorf("dial to closed gRPC peer address %s succeeded, want failure", peer.Addr())
		}
	})

	t.Run("raw", func(t *testing.T) {
		peer, err := peers.StartRawPeer(peers.RawPeerOptions{
			Handler: func(s *peers.RawStream) error {
				_, err := s.NextEvent(s.Context())
				if err != nil {
					return nil
				}
				return nil
			},
		})
		if err != nil {
			t.Fatalf("StartRawPeer: %v", err)
		}
		certs := peer.Certificates()
		t0l3SendHangingHeaders(t, peer.Addr(), certs)

		deadline := time.Now().Add(3 * time.Second)
		seen := false
		for time.Now().Before(deadline) {
			for _, f := range peer.Frames() {
				if f.Direction == peers.FrameReceived && f.Type == "HEADERS" && f.StreamID == 1 {
					seen = true
					break
				}
			}
			if seen {
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
		if !seen {
			t.Fatal("raw peer did not record the request HEADERS frame")
		}

		closeCh := make(chan error, 1)
		go func() { closeCh <- peer.Close() }()
		select {
		case err := <-closeCh:
			if err != nil {
				t.Fatalf("RawPeer.Close: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("RawPeer.Close did not return within 2s (handler did not unblock)")
		}
		if err := peer.Close(); err != nil {
			t.Errorf("second RawPeer.Close = %v, want nil", err)
		}
		if conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", peer.Addr(), certs.ClientTLSConfig()); err == nil {
			_ = conn.Close()
			t.Errorf("dial to closed raw peer address %s succeeded, want failure", peer.Addr())
		}
	})
}
