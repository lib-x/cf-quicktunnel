// Package quicktunnel provides a lightweight wrapper around Cloudflare's
// Quick Tunnel feature (trycloudflare.com), allowing Go programs to expose
// a local HTTP server via a temporary public HTTPS URL without any
// Cloudflare account or configuration.
//
// Usage:
//
//	t, err := quicktunnel.New(quicktunnel.Config{
//	    LocalAddr: "http://localhost:8080",
//	})
//	if err != nil { ... }
//
//	ctx, cancel := context.WithCancel(context.Background())
//	defer cancel()
//
//	url, errCh := t.Start(ctx)
//	fmt.Println("Public URL:", <-url)
//	// ...
//	cancel() // graceful shutdown
//	<-errCh  // wait for daemon to exit
package quicktunnel

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/cloudflare/cloudflared/client"
	"github.com/cloudflare/cloudflared/config"
	"github.com/cloudflare/cloudflared/connection"
	"github.com/cloudflare/cloudflared/edgediscovery"
	"github.com/cloudflare/cloudflared/edgediscovery/allregions"
	"github.com/cloudflare/cloudflared/features"
	"github.com/cloudflare/cloudflared/ingress"
	"github.com/cloudflare/cloudflared/ingress/origins"
	"github.com/cloudflare/cloudflared/orchestration"
	"github.com/cloudflare/cloudflared/signal"
	"github.com/cloudflare/cloudflared/supervisor"
	"github.com/cloudflare/cloudflared/tlsconfig"
	"github.com/cloudflare/cloudflared/tunnelrpc/pogs"
	"github.com/google/uuid"
	"github.com/pkg/errors"
	"github.com/rs/zerolog"
)

const (
	quickTunnelAPI    = "https://api.trycloudflare.com/tunnel"
	defaultLocalAddr  = "http://localhost:8080"
	defaultHAConns    = 1
	defaultGrace      = 30 * time.Second
	defaultRetries    = 5
	defaultRPCTimeout = 5 * time.Second
	httpTimeout       = 15 * time.Second

	// libraryVersion is reported to Cloudflare's edge as the connector version.
	libraryVersion = "quicktunnel-go/1.0"
)

const (
	// ProtocolAuto lets cloudflared choose the edge protocol.
	ProtocolAuto = "auto"

	// ProtocolQUIC uses QUIC for edge connections.
	ProtocolQUIC = "quic"

	// ProtocolHTTP2 uses HTTP/2 for edge connections.
	ProtocolHTTP2 = "http2"
)

// ShutdownMode controls how the tunnel handles in-flight requests on Stop/ctx cancel.
type ShutdownMode int

const (
	// ShutdownGraceful waits for active connections to finish before exiting.
	// This is the default.
	ShutdownGraceful ShutdownMode = iota

	// ShutdownImmediate tears down all connections right away.
	ShutdownImmediate
)

// Config holds all options for a Tunnel. Zero values use sensible defaults.
type Config struct {
	// LocalAddr is the origin the tunnel forwards traffic to.
	// Defaults to "http://localhost:8080".
	LocalAddr string

	// HAConnections is the number of parallel connections to Cloudflare's edge.
	// Defaults to 1, matching cloudflared's Quick Tunnel mode.
	HAConnections int

	// GracePeriod is how long to wait for in-flight requests when shutting
	// down gracefully. Defaults to 30 seconds. Ignored when Mode is ShutdownImmediate.
	GracePeriod time.Duration

	// Mode controls whether shutdown waits for active requests.
	// Defaults to ShutdownGraceful.
	Mode ShutdownMode

	// Log is an optional zerolog.Logger for tunnel internals.
	// If nil, logs are discarded.
	Log *zerolog.Logger

	// Protocol selects the edge protocol. Valid values: "quic", "http2", "auto".
	// Defaults to "quic", matching cloudflared's Quick Tunnel mode.
	Protocol string
}

func (c *Config) withDefaults() Config {
	out := *c
	if out.LocalAddr == "" {
		out.LocalAddr = defaultLocalAddr
	}
	if out.HAConnections == 0 {
		out.HAConnections = defaultHAConns
	}
	if out.GracePeriod == 0 {
		out.GracePeriod = defaultGrace
	}
	if out.Protocol == "" {
		out.Protocol = ProtocolQUIC
	}
	if out.Log == nil {
		nop := zerolog.Nop()
		out.Log = &nop
	}
	return out
}

// Tunnel is a single Quick Tunnel instance.
// Create one with New, then call Start to connect.
type Tunnel struct {
	cfg Config

	mu         sync.Mutex
	cancelFunc context.CancelFunc
	graceC     chan struct{}
	stopOnce   *sync.Once
	running    bool
	run        tunnelRunner
}

type tunnelRunner func(context.Context, <-chan struct{}, chan<- string) error

// New creates a new Tunnel with the given Config.
// It does not connect to Cloudflare yet; call Start for that.
func New(cfg Config) (*Tunnel, error) {
	cfg = cfg.withDefaults()
	if err := validateConfig(cfg); err != nil {
		return nil, err
	}
	t := &Tunnel{cfg: cfg}
	t.run = t.runCloudflared
	return t, nil
}

func validateConfig(cfg Config) error {
	if cfg.HAConnections < 1 {
		return fmt.Errorf("HAConnections must be at least 1")
	}
	if cfg.Mode != ShutdownGraceful && cfg.Mode != ShutdownImmediate {
		return fmt.Errorf("invalid shutdown mode %d", cfg.Mode)
	}
	switch cfg.Protocol {
	case ProtocolAuto, ProtocolQUIC, ProtocolHTTP2:
	default:
		return fmt.Errorf("invalid protocol %q", cfg.Protocol)
	}
	u, err := url.Parse(cfg.LocalAddr)
	if err != nil || u.Scheme == "" {
		return fmt.Errorf("invalid LocalAddr %q", cfg.LocalAddr)
	}
	if _, err := ingress.ParseIngress(&config.Configuration{
		Ingress: []config.UnvalidatedIngressRule{
			{Service: cfg.LocalAddr},
		},
	}); err != nil {
		return fmt.Errorf("invalid LocalAddr %q: %w", cfg.LocalAddr, err)
	}
	return nil
}

// Start connects the tunnel and returns two channels:
//
//   - urlCh receives exactly one value: the public HTTPS URL (e.g.
//     "https://random-name.trycloudflare.com"). It is sent as soon as the
//     quick tunnel registration succeeds, before the first edge connection.
//
//   - errCh receives exactly one value when the tunnel daemon exits
//     (either because ctx was cancelled, or a fatal error occurred).
//     A nil error means clean shutdown.
//
// Cancelling ctx triggers a graceful shutdown (or immediate, depending on
// Config.Mode). Call Stop for an explicit shutdown with timeout control.
func (t *Tunnel) Start(ctx context.Context) (<-chan string, <-chan error) {
	urlCh := make(chan string, 1)
	errCh := make(chan error, 1)

	t.mu.Lock()
	if t.running {
		t.mu.Unlock()
		errCh <- errors.New("tunnel is already running")
		return urlCh, errCh
	}
	t.running = true
	graceC := make(chan struct{})
	t.graceC = graceC
	t.stopOnce = &sync.Once{}
	innerCtx, cancel := context.WithCancel(ctx)
	t.cancelFunc = cancel
	t.mu.Unlock()

	go func() {
		defer func() {
			t.mu.Lock()
			t.running = false
			t.cancelFunc = nil
			t.graceC = nil
			t.stopOnce = nil
			t.mu.Unlock()
		}()

		err := t.run(innerCtx, graceC, urlCh)
		cancel() // ensure inner ctx is always cancelled
		errCh <- err
	}()

	return urlCh, errCh
}

// Stop signals the tunnel to shut down. If Config.Mode is ShutdownGraceful,
// cloudflared drains in-flight requests until timeout; pass 0 to use the
// configured GracePeriod.
//
// Stop returns after signalling shutdown. Wait on the errCh returned by Start
// to observe the final daemon exit status. Callers can also just cancel the
// context passed to Start.
func (t *Tunnel) Stop(timeout time.Duration) {
	t.mu.Lock()
	graceC := t.graceC
	cancel := t.cancelFunc
	mode := t.cfg.Mode
	stopOnce := t.stopOnce
	t.mu.Unlock()

	if cancel == nil {
		return // not running
	}

	if mode == ShutdownGraceful && graceC != nil {
		if timeout == 0 {
			timeout = t.cfg.GracePeriod
		}
		stopOnce.Do(func() {
			// Signal graceful shutdown; cloudflared will drain then exit.
			close(graceC)
			// Give it time, then force via context cancel.
			time.AfterFunc(timeout, cancel)
		})
	} else {
		cancel()
	}
}

// run is the internal goroutine that builds all cloudflared internals and
// calls StartTunnelDaemon. It sends the public URL on urlCh before blocking.
func (t *Tunnel) runCloudflared(ctx context.Context, graceC <-chan struct{}, urlCh chan<- string) error {
	cfg := t.cfg
	log := cfg.Log

	// ── 1. Quick Tunnel registration ──────────────────────────────────────
	props, publicURL, err := registerQuickTunnel(ctx, log)
	if err != nil {
		return fmt.Errorf("quick tunnel registration: %w", err)
	}
	urlCh <- publicURL

	// ── 2. client.Config (connector identity) ──────────────────────────────
	featureSelector, err := features.NewFeatureSelector(
		ctx,
		props.Credentials.AccountTag,
		nil,
		false,
		log,
	)
	if err != nil {
		return fmt.Errorf("feature selector: %w", err)
	}

	clientCfg, err := client.NewConfig(
		libraryVersion,
		runtime.GOOS+"_"+runtime.GOARCH,
		featureSelector,
	)
	if err != nil {
		return fmt.Errorf("client config: %w", err)
	}

	// ── 3. Ingress ─────────────────────────────────────────────────────────
	ing, err := ingress.ParseIngress(&config.Configuration{
		Ingress: []config.UnvalidatedIngressRule{
			{Service: cfg.LocalAddr},
		},
	})
	if err != nil {
		return fmt.Errorf("parse ingress: %w", err)
	}
	warpRouting := ingress.NewWarpRoutingConfig(&config.WarpRoutingConfig{})
	originDialerService, originDNSService := newOriginServices(warpRouting, log)

	// ── 4. Orchestrator ────────────────────────────────────────────────────
	orchestrator, err := orchestration.NewOrchestrator(
		ctx,
		&orchestration.Config{
			Ingress:             &ing,
			WarpRouting:         warpRouting,
			OriginDialerService: originDialerService,
			ConfigurationFlags:  map[string]string{},
		},
		[]pogs.Tag{},
		[]ingress.Rule{},
		log,
	)
	if err != nil {
		return fmt.Errorf("orchestrator: %w", err)
	}

	// ── 5. Protocol selector ───────────────────────────────────────────────
	protocolSelector, err := connection.NewProtocolSelector(
		cfg.Protocol,
		props.Credentials.AccountTag,
		false,
		edgediscovery.ProtocolPercentage,
		connection.ResolveTTL,
		log,
	)
	if err != nil {
		return fmt.Errorf("protocol selector: %w", err)
	}

	// ── 6. TLS configs per protocol ────────────────────────────────────────
	edgeTLSConfigs, err := buildEdgeTLSConfigs()
	if err != nil {
		return err
	}

	// ── 7. TunnelConfig ────────────────────────────────────────────────────
	tunnelCfg := &supervisor.TunnelConfig{
		ClientConfig:    clientCfg,
		GracePeriod:     cfg.GracePeriod,
		EdgeAddrs:       []string{},
		Region:          "",
		EdgeIPVersion:   allregions.Auto,
		EdgeBindAddr:    nil,
		HAConnections:   cfg.HAConnections,
		IsAutoupdated:   false,
		LBPool:          "",
		Tags:            []pogs.Tag{},
		Log:             log,
		LogTransport:    log,
		Observer:        connection.NewObserver(log, log),
		ReportedVersion: libraryVersion,
		Retries:         defaultRetries,
		RunFromTerminal: false,

		NamedTunnel:         props,
		ProtocolSelector:    protocolSelector,
		EdgeTLSConfigs:      edgeTLSConfigs,
		OriginDNSService:    originDNSService,
		OriginDialerService: originDialerService,

		RPCTimeout:                          defaultRPCTimeout,
		WriteStreamTimeout:                  0,
		DisableQUICPathMTUDiscovery:         false,
		QUICConnectionLevelFlowControlLimit: 30 * (1 << 20),
		QUICStreamLevelFlowControlLimit:     6 * (1 << 20),
	}

	// ── 8. Start daemon ────────────────────────────────────────────────────
	connectedSignal := signal.New(make(chan struct{}))
	reconnectCh := make(chan supervisor.ReconnectSignal, cfg.HAConnections)

	return supervisor.StartTunnelDaemon(ctx, tunnelCfg, orchestrator, connectedSignal, reconnectCh, graceC)
}

// ─── helpers ──────────────────────────────────────────────────────────────────

type noopOriginMetrics struct{}

func (noopOriginMetrics) IncrementDNSUDPRequests() {}

func (noopOriginMetrics) IncrementDNSTCPRequests() {}

func newOriginServices(warpRouting ingress.WarpRoutingConfig, log *zerolog.Logger) (*ingress.OriginDialerService, *origins.DNSResolverService) {
	originDialerService := ingress.NewOriginDialer(ingress.OriginConfig{
		DefaultDialer: ingress.NewDialer(warpRouting),
	}, log)
	dnsService := origins.NewDNSResolverService(origins.NewDNSDialer(), log, noopOriginMetrics{})
	originDialerService.AddReservedService(dnsService, []netip.AddrPort{origins.VirtualDNSServiceAddr})
	return originDialerService, dnsService
}

func buildEdgeTLSConfigs() (map[connection.Protocol]*tls.Config, error) {
	edgeTLSConfigs := make(map[connection.Protocol]*tls.Config, len(connection.ProtocolList))
	for _, p := range connection.ProtocolList {
		tlsSettings := p.TLSSettings()
		if tlsSettings == nil {
			return nil, fmt.Errorf("unknown TLS settings for protocol %s", p)
		}
		tlsCfg, err := tlsconfig.CreateTunnelConfig(
			"",
			tlsSettings.ServerName,
		)
		if err != nil {
			return nil, errors.Wrap(err, "create edge TLS config")
		}
		if len(tlsSettings.NextProtos) > 0 {
			tlsCfg.NextProtos = tlsSettings.NextProtos
		}
		edgeTLSConfigs[p] = tlsCfg
	}
	return edgeTLSConfigs, nil
}

func registerQuickTunnel(ctx context.Context, log *zerolog.Logger) (*connection.TunnelProperties, string, error) {
	httpClient := &http.Client{
		Transport: &http.Transport{
			TLSHandshakeTimeout:   httpTimeout,
			ResponseHeaderTimeout: httpTimeout,
		},
		Timeout: httpTimeout,
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, quickTunnelAPI, nil)
	if err != nil {
		return nil, "", errors.Wrap(err, "build request")
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", libraryVersion)

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, "", errors.Wrap(err, "POST quick tunnel")
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", errors.Wrap(err, "read response")
	}
	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("quick tunnel API returned HTTP %d: %s", resp.StatusCode, body)
	}

	var data quickTunnelResponse
	if err := json.Unmarshal(body, &data); err != nil {
		return nil, "", errors.Wrap(err, "unmarshal response")
	}
	if !data.Success || len(data.Errors) > 0 {
		return nil, "", fmt.Errorf("quick tunnel API error: %+v", data.Errors)
	}

	tunnelID, err := uuid.Parse(data.Result.ID)
	if err != nil {
		return nil, "", errors.Wrap(err, "parse tunnel ID")
	}

	publicURL := data.Result.Hostname
	if !strings.HasPrefix(publicURL, "https://") {
		publicURL = "https://" + publicURL
	}

	log.Info().Str("url", publicURL).Msg("quick tunnel registered")

	props := &connection.TunnelProperties{
		Credentials: connection.Credentials{
			AccountTag:   data.Result.AccountTag,
			TunnelSecret: data.Result.Secret,
			TunnelID:     tunnelID,
		},
		QuickTunnelUrl: data.Result.Hostname,
	}
	return props, publicURL, nil
}

// ─── API types ────────────────────────────────────────────────────────────────

type quickTunnelResponse struct {
	Success bool               `json:"success"`
	Result  quickTunnelResult  `json:"result"`
	Errors  []quickTunnelError `json:"errors"`
}

type quickTunnelError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type quickTunnelResult struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Hostname   string `json:"hostname"`
	AccountTag string `json:"account_tag"`
	Secret     []byte `json:"secret"`
}
