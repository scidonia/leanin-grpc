// Command grpcpeer runs the loopback gRPC interop peer and prints one JSON
// ready line on stdout with its address and certificate paths.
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

func main() {
	log.SetOutput(os.Stderr)
	log.SetFlags(0)

	certDir := flag.String("cert-dir", "", "directory for ca.pem, server.pem and server.key.pem (default: per-run temporary directory)")
	flag.Parse()

	peer, err := peers.StartGRPCPeer(peers.GRPCPeerOptions{})
	if err != nil {
		log.Fatalf("grpcpeer: start: %v", err)
	}

	dir := *certDir
	cleanupDir := false
	if dir == "" {
		dir, err = os.MkdirTemp("", "grpcpeer-*")
		if err != nil {
			_ = peer.Close()
			log.Fatalf("grpcpeer: create certificate directory: %v", err)
		}
		cleanupDir = true
	}
	paths, err := peer.Certificates().WriteDir(dir)
	if err != nil {
		_ = peer.Close()
		if cleanupDir {
			_ = os.RemoveAll(dir)
		}
		log.Fatalf("grpcpeer: write certificates: %v", err)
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
		log.Fatalf("grpcpeer: encode ready record: %v", err)
	}
	if _, err := fmt.Fprintln(os.Stdout, string(line)); err != nil {
		_ = peer.Close()
		log.Fatalf("grpcpeer: write ready record: %v", err)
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
		log.Printf("grpcpeer: close: %v", err)
	}
}
