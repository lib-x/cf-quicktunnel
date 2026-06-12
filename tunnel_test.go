package quicktunnel

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestNewAppliesDefaults(t *testing.T) {
	tunnel, err := New(Config{})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	if tunnel.cfg.LocalAddr != defaultLocalAddr {
		t.Fatalf("LocalAddr = %q, want %q", tunnel.cfg.LocalAddr, defaultLocalAddr)
	}
	if tunnel.cfg.HAConnections != defaultHAConns {
		t.Fatalf("HAConnections = %d, want %d", tunnel.cfg.HAConnections, defaultHAConns)
	}
	if tunnel.cfg.GracePeriod != defaultGrace {
		t.Fatalf("GracePeriod = %s, want %s", tunnel.cfg.GracePeriod, defaultGrace)
	}
	if tunnel.cfg.Protocol != "quic" {
		t.Fatalf("Protocol = %q, want quic", tunnel.cfg.Protocol)
	}
	if tunnel.cfg.Log == nil {
		t.Fatal("Log is nil")
	}
}

func TestNewRejectsInvalidConfig(t *testing.T) {
	tests := []struct {
		name    string
		cfg     Config
		wantErr string
	}{
		{
			name:    "negative HA connections",
			cfg:     Config{HAConnections: -1},
			wantErr: "HAConnections",
		},
		{
			name:    "invalid shutdown mode",
			cfg:     Config{Mode: ShutdownMode(99)},
			wantErr: "shutdown mode",
		},
		{
			name:    "invalid protocol",
			cfg:     Config{Protocol: "spdy"},
			wantErr: "protocol",
		},
		{
			name:    "invalid local address",
			cfg:     Config{LocalAddr: "not a url"},
			wantErr: "LocalAddr",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := New(tt.cfg)
			if err == nil {
				t.Fatal("New() error = nil")
			}
			if !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("New() error = %q, want substring %q", err, tt.wantErr)
			}
		})
	}
}

func TestNewAcceptsSupportedProtocols(t *testing.T) {
	for _, protocol := range []string{ProtocolQUIC, ProtocolHTTP2, ProtocolAuto} {
		t.Run(protocol, func(t *testing.T) {
			tunnel, err := New(Config{Protocol: protocol})
			if err != nil {
				t.Fatalf("New() error = %v", err)
			}
			if tunnel.cfg.Protocol != protocol {
				t.Fatalf("Protocol = %q, want %q", tunnel.cfg.Protocol, protocol)
			}
		})
	}
}

func TestStartRejectsConcurrentRun(t *testing.T) {
	tunnel := newTestTunnel(t, ShutdownGraceful)
	release := make(chan struct{})
	tunnel.run = func(ctx context.Context, graceC <-chan struct{}, urlCh chan<- string) error {
		urlCh <- "https://example.trycloudflare.com"
		<-release
		return nil
	}

	urlCh, errCh := tunnel.Start(context.Background())
	waitForURL(t, urlCh)

	_, secondErrCh := tunnel.Start(context.Background())
	select {
	case err := <-secondErrCh:
		if err == nil || !strings.Contains(err.Error(), "already running") {
			t.Fatalf("second Start() error = %v, want already running", err)
		}
	case <-time.After(time.Second):
		t.Fatal("second Start() did not report an error")
	}

	close(release)
	if err := waitForErr(t, errCh); err != nil {
		t.Fatalf("first tunnel exit error = %v", err)
	}
}

func TestStopGracefulIsIdempotent(t *testing.T) {
	tunnel := newTestTunnel(t, ShutdownGraceful)
	graceClosed := make(chan struct{})
	release := make(chan struct{})
	tunnel.run = func(ctx context.Context, graceC <-chan struct{}, urlCh chan<- string) error {
		urlCh <- "https://example.trycloudflare.com"
		<-graceC
		close(graceClosed)
		<-release
		return nil
	}

	urlCh, errCh := tunnel.Start(context.Background())
	waitForURL(t, urlCh)

	tunnel.Stop(time.Second)
	tunnel.Stop(time.Second)

	select {
	case <-graceClosed:
	case <-time.After(time.Second):
		t.Fatal("Stop() did not close graceful shutdown channel")
	}

	close(release)
	if err := waitForErr(t, errCh); err != nil {
		t.Fatalf("tunnel exit error = %v", err)
	}
}

func TestStopImmediateCancelsContext(t *testing.T) {
	tunnel := newTestTunnel(t, ShutdownImmediate)
	cancelled := make(chan struct{})
	tunnel.run = func(ctx context.Context, graceC <-chan struct{}, urlCh chan<- string) error {
		urlCh <- "https://example.trycloudflare.com"
		<-ctx.Done()
		close(cancelled)
		return nil
	}

	urlCh, errCh := tunnel.Start(context.Background())
	waitForURL(t, urlCh)
	tunnel.Stop(0)

	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("Stop() did not cancel context")
	}
	if err := waitForErr(t, errCh); err != nil {
		t.Fatalf("tunnel exit error = %v", err)
	}
}

func newTestTunnel(t *testing.T, mode ShutdownMode) *Tunnel {
	t.Helper()

	tunnel, err := New(Config{
		LocalAddr:   "http://localhost:8080",
		Mode:        mode,
		GracePeriod: time.Second,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}
	return tunnel
}

func waitForURL(t *testing.T, urlCh <-chan string) string {
	t.Helper()

	select {
	case url := <-urlCh:
		if url == "" {
			t.Fatal("received empty URL")
		}
		return url
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for URL")
		return ""
	}
}

func waitForErr(t *testing.T, errCh <-chan error) error {
	t.Helper()

	select {
	case err := <-errCh:
		return err
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for tunnel exit")
		return nil
	}
}
