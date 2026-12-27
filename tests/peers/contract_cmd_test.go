package peers_test

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type t0s1SyncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *t0s1SyncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *t0s1SyncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func t0s1OfflineEnv() []string {
	return append(os.Environ(),
		"GOPROXY=off",
		"GOSUMDB=off",
		"GOWORK=off",
		"GOTOOLCHAIN=local",
	)
}

func t0s1Build(t *testing.T, moduleRoot, pkg string) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), filepath.Base(pkg))
	cmd := exec.Command("go", "build", "-o", bin, pkg)
	cmd.Dir = moduleRoot
	cmd.Env = t0s1OfflineEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("offline go build %s failed: %v\n%s", pkg, err, out)
	}
	return bin
}

type t0s1Process struct {
	t             *testing.T
	cmd           *exec.Cmd
	stdin         io.WriteCloser
	reader        *bufio.Reader
	stderr        *t0s1SyncBuffer
	ready         map[string]string
	finished      bool
	stdoutDone    chan struct{}
	stdoutRest    []byte
	stdoutRestErr error
}

func t0s1Start(t *testing.T, bin string, args ...string) *t0s1Process {
	t.Helper()
	cmd := exec.Command(bin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("create stdin pipe for %s: %v", bin, err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("create stdout pipe for %s: %v", bin, err)
	}
	stderr := &t0s1SyncBuffer{}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", bin, err)
	}
	p := &t0s1Process{
		t:      t,
		cmd:    cmd,
		stdin:  stdin,
		reader: bufio.NewReader(stdout),
		stderr: stderr,
	}
	t.Cleanup(func() {
		if p.finished {
			return
		}
		_ = p.stdin.Close()
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
		_ = p.cmd.Wait()
	})

	type lineResult struct {
		line string
		err  error
	}
	readyCh := make(chan lineResult, 1)
	go func() {
		line, err := p.reader.ReadString('\n')
		readyCh <- lineResult{line: line, err: err}
	}()
	select {
	case res := <-readyCh:
		if res.err != nil {
			t.Fatalf("read ready line from %s: %v (stderr: %s)", bin, res.err, stderr.String())
		}
		line := strings.TrimRight(res.line, "\r\n")
		rec := map[string]string{}
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("decode ready line %q from %s: %v (stderr: %s)", line, bin, err, stderr.String())
		}
		p.ready = rec
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting 5s for ready line from %s (stderr: %s)", bin, stderr.String())
	}
	p.stdoutDone = make(chan struct{})
	go func() {
		data, err := io.ReadAll(p.reader)
		p.stdoutRest = data
		p.stdoutRestErr = err
		close(p.stdoutDone)
	}()
	return p
}

func (p *t0s1Process) closeStdin() {
	p.t.Helper()
	if err := p.stdin.Close(); err != nil {
		p.t.Fatalf("close stdin: %v", err)
	}
}

func (p *t0s1Process) wait(timeout time.Duration) {
	p.t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	// Drain stdout to EOF before Wait reaps the process, bounded by the
	// scenario's stdin-EOF-to-exit timeout.
	select {
	case <-p.stdoutDone:
	case <-timer.C:
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
		_ = p.cmd.Wait()
		p.finished = true
		p.t.Fatalf("peer process did not close stdout within %v after stdin EOF (stderr: %s)", timeout, p.stderr.String())
	}

	waitCh := make(chan error, 1)
	go func() { waitCh <- p.cmd.Wait() }()
	select {
	case err := <-waitCh:
		p.finished = true
		if err != nil {
			p.t.Fatalf("peer process exited with error: %v (stderr: %s)", err, p.stderr.String())
		}
	case <-timer.C:
		if p.cmd.Process != nil {
			_ = p.cmd.Process.Kill()
		}
		<-waitCh
		p.finished = true
		p.t.Fatalf("peer process did not exit within %v after stdin EOF (stderr: %s)", timeout, p.stderr.String())
	}

	if p.stdoutRestErr != nil {
		p.t.Fatalf("read remaining stdout after process exit: %v (stderr: %s)", p.stdoutRestErr, p.stderr.String())
	}
	if len(p.stdoutRest) != 0 {
		p.t.Errorf("peer process wrote extra stdout bytes after ready line: %q", p.stdoutRest)
	}
}

func t0s1ParseCert(t *testing.T, certPEM []byte) *x509.Certificate {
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

func t0s1ValidateReady(t *testing.T, rec map[string]string, wantFramesPath string) (caPEM, certPEM, keyPEM []byte) {
	t.Helper()
	addr := rec["addr"]
	if addr == "" {
		t.Fatal("ready record addr field missing or empty")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("split ready addr %q: %v", addr, err)
	}
	if host != "127.0.0.1" {
		t.Errorf("ready addr host = %q, want 127.0.0.1", host)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		t.Errorf("ready addr port = %q, want nonzero 1..65535", portStr)
	}

	var paths [3]string
	for i, field := range []string{"ca", "cert", "key"} {
		p := rec[field]
		if p == "" {
			t.Fatalf("ready record %s field missing or empty", field)
		}
		info, err := os.Stat(p)
		if err != nil {
			t.Fatalf("ready record %s path %q: %v", field, p, err)
		}
		if info.Size() == 0 {
			t.Errorf("ready record %s path %q is empty", field, p)
		}
		paths[i] = p
	}
	caPEM, err = os.ReadFile(paths[0])
	if err != nil {
		t.Fatalf("read ca file %q: %v", paths[0], err)
	}
	certPEM, err = os.ReadFile(paths[1])
	if err != nil {
		t.Fatalf("read cert file %q: %v", paths[1], err)
	}
	keyPEM, err = os.ReadFile(paths[2])
	if err != nil {
		t.Fatalf("read key file %q: %v", paths[2], err)
	}
	if len(caPEM) == 0 || len(certPEM) == 0 || len(keyPEM) == 0 {
		t.Errorf("ready certificate files must be non-empty: ca=%d cert=%d key=%d", len(caPEM), len(certPEM), len(keyPEM))
	}
	if _, err := tls.X509KeyPair(certPEM, keyPEM); err != nil {
		t.Errorf("ready cert/key do not parse as TLS key pair: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		t.Fatal("ready ca file is not parseable CA PEM")
	}
	leaf := t0s1ParseCert(t, certPEM)
	if _, err := leaf.Verify(x509.VerifyOptions{
		DNSName:   host,
		Roots:     pool,
		KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}); err != nil {
		t.Errorf("ready CA does not verify server certificate for %q: %v", host, err)
	}
	if wantFramesPath != "" {
		got, ok := rec["frames"]
		if !ok {
			t.Errorf("ready record missing frames field, want %q", wantFramesPath)
		} else if got != wantFramesPath {
			t.Errorf("ready record frames = %q, want %q", got, wantFramesPath)
		}
	}
	return caPEM, certPEM, keyPEM
}

func t0s1ValidateFramesFile(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read frames JSONL %q: %v", path, err)
	}
	if len(data) == 0 {
		t.Fatal("frames JSONL file is empty")
	}
	type frameRecord struct {
		Direction string `json:"direction"`
		Seq       uint64 `json:"seq"`
		Type      string `json:"type"`
		Headers   []struct {
			Name  string `json:"name"`
			Value string `json:"value"`
		} `json:"headers"`
	}
	text := strings.TrimRight(string(data), "\n")
	if text == "" {
		t.Fatal("frames JSONL file contains no lines")
	}
	lines := strings.Split(text, "\n")
	var prevSeq uint64
	recvHeaders := false
	echoPath := false
	sentFrames := false
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			t.Errorf("frames JSONL line %d is empty, want valid JSON", i+1)
			continue
		}
		var rec frameRecord
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("frames JSONL line %d invalid JSON: %v", i+1, err)
		}
		if rec.Direction != "recv" && rec.Direction != "send" {
			t.Errorf("frames line %d direction = %q, want recv or send", i+1, rec.Direction)
		}
		if rec.Seq == 0 {
			t.Errorf("frames line %d seq = 0, want nonzero", i+1)
		}
		if prevSeq != 0 && rec.Seq <= prevSeq {
			t.Errorf("frames line %d seq = %d not increasing after %d", i+1, rec.Seq, prevSeq)
		}
		prevSeq = rec.Seq
		if rec.Type == "" {
			t.Errorf("frames line %d type is empty", i+1)
		}
		if rec.Direction == "recv" && rec.Type == "HEADERS" {
			recvHeaders = true
			for _, h := range rec.Headers {
				if h.Name == ":path" && h.Value == "/script/echo" {
					echoPath = true
				}
			}
		}
		if rec.Direction == "send" && (rec.Type == "DATA" || rec.Type == "HEADERS") {
			sentFrames = true
		}
	}
	if !recvHeaders {
		t.Error("frames JSONL has no recorded received request HEADERS frame")
	}
	if !echoPath {
		t.Error("frames JSONL has no received HEADERS with :path /script/echo")
	}
	if !sentFrames {
		t.Error("frames JSONL has no recorded sent DATA or HEADERS frame")
	}
}

func TestT0S1StandaloneReadyLineProtocol(t *testing.T) {
	moduleRoot, err := os.Getwd()
	if err != nil {
		t.Fatalf("get module root: %v", err)
	}
	grpcBin := t0s1Build(t, moduleRoot, "./cmd/grpcpeer")
	rawBin := t0s1Build(t, moduleRoot, "./cmd/rawpeer")

	t.Run("grpcpeer", func(t *testing.T) {
		proc := t0s1Start(t, grpcBin)
		t0s1ValidateReady(t, proc.ready, "")
		proc.closeStdin()
		proc.wait(5 * time.Second)
	})

	t.Run("rawpeer", func(t *testing.T) {
		framesPath := filepath.Join(t.TempDir(), "frames.jsonl")
		proc := t0s1Start(t, rawBin, "-frames", framesPath)
		caPEM, _, _ := t0s1ValidateReady(t, proc.ready, framesPath)

		addr := proc.ready["addr"]
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			t.Fatal("ready ca file not accepted into root pool")
		}
		tr := &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:    pool,
				NextProtos: []string{"h2"},
				MinVersion: tls.VersionTLS12,
			},
			ForceAttemptHTTP2: true,
		}
		t.Cleanup(tr.CloseIdleConnections)
		client := &http.Client{Transport: tr, Timeout: 5 * time.Second}

		payload := "ready-line-echo"
		req, err := http.NewRequest(http.MethodPost, "https://"+addr+"/script/echo", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("build echo request: %v", err)
		}
		req.Header.Set("Content-Type", "text/plain")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("HTTP/2 echo request via ready-line address %s: %v", addr, err)
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			t.Fatalf("read echo response: %v", readErr)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("echo HTTP status = %d, want 200", resp.StatusCode)
		}
		if string(body) != payload {
			t.Errorf("echo response body = %q, want %q", body, payload)
		}

		deadline := time.Now().Add(2 * time.Second)
		for {
			info, err := os.Stat(framesPath)
			if err == nil && info.Size() > 0 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("frames log %q did not become non-empty before stdin EOF (stderr: %s)", framesPath, proc.stderr.String())
			}
			time.Sleep(10 * time.Millisecond)
		}

		proc.closeStdin()
		proc.wait(5 * time.Second)
		t0s1ValidateFramesFile(t, framesPath)
	})
}
