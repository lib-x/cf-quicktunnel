# quicktunnel

Expose a local HTTP server through a temporary [Cloudflare Quick Tunnel](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/do-more-with-tunnels/trycloudflare/) URL. No account, no config file, embedded directly in your Go program.

```
local:8080  ->  cloudflared edge  ->  https://random-name.trycloudflare.com
```

## Install

```bash
go get github.com/lib-x/cf-quicktunnel
```

> **Note:** This library wraps cloudflare/cloudflared internals directly. Cloudflared does not expose a stable Go API, so pin to a known-good version and test when upgrading.

## Quick start

```go
t, err := quicktunnel.New(quicktunnel.Config{
    LocalAddr: "http://localhost:8080",
    Protocol:  quicktunnel.ProtocolQUIC, // or ProtocolHTTP2 / ProtocolAuto
})

ctx, cancel := context.WithCancel(context.Background())
defer cancel()

urlCh, errCh := t.Start(ctx)

url := <-urlCh
fmt.Println("Public URL:", url) // https://xxxxx.trycloudflare.com

// ... do work ...

t.Stop(0)      // graceful shutdown (uses GracePeriod from config)
<-errCh        // wait for clean exit
```

## Config

| Field | Default | Description |
|-------|---------|-------------|
| `LocalAddr` | `http://localhost:8080` | Origin the tunnel proxies to |
| `HAConnections` | `1` | Parallel connections to Cloudflare edge |
| `GracePeriod` | `30s` | How long to drain connections on graceful stop |
| `Mode` | `ShutdownGraceful` | `ShutdownGraceful` or `ShutdownImmediate` |
| `Protocol` | `"quic"` | `"quic"`, `"http2"`, or `"auto"` |
| `Log` | discard | `*zerolog.Logger` for tunnel internals |

Use the exported protocol constants instead of spelling strings in callers:

```go
quicktunnel.ProtocolQUIC
quicktunnel.ProtocolHTTP2
quicktunnel.ProtocolAuto
```

## Shutdown modes

**Graceful (default):** `t.Stop(timeout)` signals cloudflared to drain existing
connections. If they don't finish within `timeout` (or `GracePeriod` if 0), the
context is force-cancelled.

**Immediate:** cancelling the context or calling `t.Stop(0)` tears down all
connections immediately.

## Using your own `http.Handler` in-process

You don't need a separately running server — bind to a random port and pass the
address:

```go
ln, _ := net.Listen("tcp", "127.0.0.1:0")
go http.Serve(ln, myHandler)

t, _ := quicktunnel.New(quicktunnel.Config{
    LocalAddr: "http://" + ln.Addr().String(),
})
```

See [`examples/basic`](examples/basic/main.go) for a fixed-port demo and
[`examples/proxy`](examples/proxy/main.go) for the full in-process handler
pattern.

Both examples accept a protocol flag:

```bash
go run ./examples/basic -protocol quic
go run ./examples/basic -protocol http2
go run ./examples/proxy -protocol auto
```

## Tests

Default tests avoid external network calls:

```bash
go test ./...
```

Run the real forwarding test explicitly. It starts a local HTTP server, creates
a Quick Tunnel, fetches the temporary public URL, and verifies that a request
through Cloudflare reaches the local server:

```bash
QUICKTUNNEL_INTEGRATION=1 QUICKTUNNEL_PROTOCOL=quic go test -run TestQuickTunnelForwardsHTTP -v
QUICKTUNNEL_INTEGRATION=1 QUICKTUNNEL_PROTOCOL=http2 go test -run TestQuickTunnelForwardsHTTP -v
```

## Caveats

- Quick Tunnel URLs are **temporary** and **public** — anyone with the URL can access your server.
- Cloudflare may rate-limit or block tunnel creation; don't use this for production traffic.
- The library embeds cloudflared as a library dependency. The cloudflared team does not officially support this usage pattern; internal APIs may change between versions.
- Tunnels are not guaranteed to stay up indefinitely; cloudflared handles reconnection automatically up to `Retries` attempts.
