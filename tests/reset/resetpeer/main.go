// Command resetpeer serves the loopback HTTP/2 reset and GOAWAY fixture used by the reset-mapping
// checks. It listens on 127.0.0.1:0 over TLS ALPN h2, scripts typed RST_STREAM codes for the
// /reset/* paths, sends a GOAWAY below the request stream id for /goaway/unprocessed, and prints
// one JSON ready line with its address and certificate paths.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"

	"leanin-grpc/tests/peers"
)

type readyRecord struct {
	Addr string `json:"addr"`
	CA   string `json:"ca"`
	Cert string `json:"cert"`
	Key  string `json:"key"`
}

func resetHandler(code uint32) peers.RawScriptFunc {
	return func(s *peers.RawStream) error {
		return s.ResetStream(code)
	}
}

func goAwayUnprocessedHandler(s *peers.RawStream) error {
	return s.SendGoAway(0, 0)
}

func main() {
	log.SetOutput(os.Stderr)
	log.SetFlags(0)

	certDir := flag.String("cert-dir", "", "directory for ca.pem, server.pem and server.key.pem (default: per-run temporary directory)")
	flag.Parse()

	peer, err := peers.StartRawPeer(peers.RawPeerOptions{
		Scripts: map[string]peers.RawScriptFunc{
			"/reset/cancel":       resetHandler(0x8),
			"/reset/refused":      resetHandler(0x7),
			"/reset/calm":         resetHandler(0xb),
			"/reset/security":     resetHandler(0xc),
			"/reset/default":      resetHandler(0x2),
			"/goaway/unprocessed": goAwayUnprocessedHandler,
		},
	})
	if err != nil {
		log.Fatalf("resetpeer: start: %v", err)
	}

	dir := *certDir
	cleanupDir := false
	if dir == "" {
		dir, err = os.MkdirTemp("", "resetpeer-*")
		if err != nil {
			_ = peer.Close()
			log.Fatalf("resetpeer: create certificate directory: %v", err)
		}
		cleanupDir = true
	}
	paths, err := peer.Certificates().WriteDir(dir)
	if err != nil {
		_ = peer.Close()
		if cleanupDir {
			_ = os.RemoveAll(dir)
		}
		log.Fatalf("resetpeer: write certificates: %v", err)
	}
	if cleanupDir {
		defer os.RemoveAll(dir)
	}

	rec := readyRecord{
		Addr: peer.Addr(),
		CA:   paths.CA,
		Cert: paths.Cert,
		Key:  paths.Key,
	}
	line, err := json.Marshal(rec)
	if err != nil {
		_ = peer.Close()
		log.Fatalf("resetpeer: encode ready record: %v", err)
	}
	if _, err := fmt.Fprintln(os.Stdout, string(line)); err != nil {
		_ = peer.Close()
		log.Fatalf("resetpeer: write ready record: %v", err)
	}

	stdinDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(io.Discard, os.Stdin)
		close(stdinDone)
	}()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)

	select {
	case <-stdinDone:
	case <-sig:
	}
	if err := peer.Close(); err != nil {
		log.Printf("resetpeer: close: %v", err)
	}
}
