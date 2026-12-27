// Command statuspeer serves the loopback HTTP status fixture used by the client status-mapping
// checks. It listens on 127.0.0.1:0 over TLS ALPN h2, answers /notfound with HTTP 404 and
// /unavailable with HTTP 503 as plain text, and prints one JSON ready line with its address and
// certificate paths.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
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

func main() {
	log.SetOutput(os.Stderr)
	log.SetFlags(0)

	certDir := flag.String("cert-dir", "", "directory for ca.pem, server.pem and server.key.pem (default: per-run temporary directory)")
	flag.Parse()

	certs, err := peers.GenerateCertificates()
	if err != nil {
		log.Fatalf("statuspeer: generate certificates: %v", err)
	}

	dir := *certDir
	cleanupDir := false
	if dir == "" {
		dir, err = os.MkdirTemp("", "statuspeer-*")
		if err != nil {
			log.Fatalf("statuspeer: create certificate directory: %v", err)
		}
		cleanupDir = true
	}
	paths, err := certs.WriteDir(dir)
	if err != nil {
		if cleanupDir {
			_ = os.RemoveAll(dir)
		}
		log.Fatalf("statuspeer: write certificates: %v", err)
	}
	if cleanupDir {
		defer os.RemoveAll(dir)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		log.Fatalf("statuspeer: listen: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/notfound", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "not found\n")
	})
	mux.HandleFunc("/unavailable", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, "unavailable\n")
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusNotFound)
		_, _ = io.WriteString(w, "not found\n")
	})

	srv := &http.Server{
		TLSConfig: certs.ServerTLSConfig(),
		Handler:   mux,
	}
	go func() {
		if err := srv.ServeTLS(ln, "", ""); err != nil && err != http.ErrServerClosed {
			log.Printf("statuspeer: serve: %v", err)
		}
	}()

	rec := readyRecord{
		Addr: ln.Addr().String(),
		CA:   paths.CA,
		Cert: paths.Cert,
		Key:  paths.Key,
	}
	line, err := json.Marshal(rec)
	if err != nil {
		_ = srv.Close()
		log.Fatalf("statuspeer: encode ready record: %v", err)
	}
	if _, err := fmt.Fprintln(os.Stdout, string(line)); err != nil {
		_ = srv.Close()
		log.Fatalf("statuspeer: write ready record: %v", err)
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
	if err := srv.Close(); err != nil {
		log.Printf("statuspeer: close: %v", err)
	}
}
