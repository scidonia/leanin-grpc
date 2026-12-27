// Command rawpeer runs the loopback raw HTTP/2 TLS peer with built-in script
// paths and prints one JSON ready line on stdout.
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"leanin-grpc/tests/peers"
)

type readyRecord struct {
	Addr   string `json:"addr"`
	CA     string `json:"ca"`
	Cert   string `json:"cert"`
	Key    string `json:"key"`
	Frames string `json:"frames,omitempty"`
}

func main() {
	log.SetOutput(os.Stderr)
	log.SetFlags(0)

	certDir := flag.String("cert-dir", "", "directory for ca.pem, server.pem and server.key.pem (default: per-run temporary directory)")
	framesPath := flag.String("frames", "", "write JSONL frame records to this path")
	streamWindow := flag.Uint("stream-window", 0, "advertised HTTP/2 initial stream receive window in bytes (0 = protocol default)")
	connWindow := flag.Uint("conn-window", 0, "HTTP/2 connection receive window in bytes (0 = protocol default)")
	manualCredit := flag.Bool("manual-credit", false, "withhold automatic WINDOW_UPDATE credit so scripts control it")
	flag.Parse()

	if uint64(*streamWindow) > 0x7fffffff {
		log.Fatalf("rawpeer: -stream-window %d exceeds 2^31-1", *streamWindow)
	}
	if uint64(*connWindow) > 0xffffffff {
		log.Fatalf("rawpeer: -conn-window %d exceeds 2^32-1", *connWindow)
	}

	peer, err := peers.StartRawPeer(peers.RawPeerOptions{
		InitialStreamWindow: uint32(*streamWindow),
		InitialConnWindow:   uint32(*connWindow),
		ManualCredit:        *manualCredit,
		Scripts:             peers.DefaultRawScripts(),
		ErrorLog:            os.Stderr,
	})
	if err != nil {
		log.Fatalf("rawpeer: start: %v", err)
	}

	dir := *certDir
	cleanupDir := false
	if dir == "" {
		dir, err = os.MkdirTemp("", "rawpeer-*")
		if err != nil {
			_ = peer.Close()
			log.Fatalf("rawpeer: create certificate directory: %v", err)
		}
		cleanupDir = true
	}
	paths, err := peer.Certificates().WriteDir(dir)
	if err != nil {
		_ = peer.Close()
		if cleanupDir {
			_ = os.RemoveAll(dir)
		}
		log.Fatalf("rawpeer: write certificates: %v", err)
	}
	if cleanupDir {
		defer os.RemoveAll(dir)
	}

	var frameLogStop chan struct{}
	var frameLogDone chan struct{}
	if *framesPath != "" {
		f, err := os.Create(*framesPath)
		if err != nil {
			_ = peer.Close()
			log.Fatalf("rawpeer: create frame log %q: %v", *framesPath, err)
		}
		writer := bufio.NewWriter(f)
		frameLogStop = make(chan struct{})
		frameLogDone = make(chan struct{})
		go func() {
			defer close(frameLogDone)
			defer func() {
				_ = writer.Flush()
				_ = f.Close()
			}()
			written := 0
			flushNew := func() {
				frames := peer.Frames()
				for written < len(frames) {
					b, err := json.Marshal(frames[written])
					if err != nil {
						log.Printf("rawpeer: encode frame %d: %v", written, err)
						written++
						continue
					}
					_, _ = writer.Write(b)
					_ = writer.WriteByte('\n')
					written++
				}
				_ = writer.Flush()
			}
			ticker := time.NewTicker(10 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					flushNew()
				case <-frameLogStop:
					flushNew()
					return
				}
			}
		}()
	}

	rec := readyRecord{
		Addr:   peer.Addr(),
		CA:     paths.CA,
		Cert:   paths.Cert,
		Key:    paths.Key,
		Frames: *framesPath,
	}
	line, err := json.Marshal(rec)
	if err != nil {
		_ = peer.Close()
		log.Fatalf("rawpeer: encode ready record: %v", err)
	}
	if _, err := fmt.Fprintln(os.Stdout, string(line)); err != nil {
		_ = peer.Close()
		log.Fatalf("rawpeer: write ready record: %v", err)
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
		log.Printf("rawpeer: close: %v", err)
	}
	if frameLogStop != nil {
		close(frameLogStop)
		<-frameLogDone
	}
}
