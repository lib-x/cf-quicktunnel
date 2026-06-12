package quicktunnel

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

type testingLogWriter struct {
	t *testing.T
}

func (w testingLogWriter) Write(p []byte) (int, error) {
	w.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

func TestQuickTunnelForwardsHTTP(t *testing.T) {
	if os.Getenv("QUICKTUNNEL_INTEGRATION") != "1" {
		t.Skip("set QUICKTUNNEL_INTEGRATION=1 to create a real trycloudflare.com tunnel")
	}
	protocol := os.Getenv("QUICKTUNNEL_PROTOCOL")
	if protocol == "" {
		protocol = ProtocolQUIC
	}

	token := fmt.Sprintf("quicktunnel-%d", time.Now().UnixNano())
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/probe" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "ok token=%s path=%s query=%s\n", token, r.URL.Path, r.URL.RawQuery)
	}))
	t.Cleanup(origin.Close)
	logger := zerolog.New(testingLogWriter{t: t}).With().Timestamp().Logger()

	tunnel, err := New(Config{
		LocalAddr:     origin.URL,
		HAConnections: 1,
		GracePeriod:   2 * time.Second,
		Mode:          ShutdownImmediate,
		Log:           &logger,
		Protocol:      protocol,
	})
	if err != nil {
		t.Fatalf("New() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	urlCh, errCh := tunnel.Start(ctx)
	defer func() {
		if errCh == nil {
			return
		}
		tunnel.Stop(2 * time.Second)
		select {
		case err := <-errCh:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Logf("tunnel cleanup error: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Log("timed out waiting for tunnel cleanup")
		}
	}()

	var publicURL string
	select {
	case publicURL = <-urlCh:
		if !strings.HasPrefix(publicURL, "https://") {
			t.Fatalf("public URL = %q, want https URL", publicURL)
		}
		t.Logf("public URL: %s", publicURL)
	case err := <-errCh:
		errCh = nil
		t.Fatalf("tunnel failed before URL: %v", err)
	case <-ctx.Done():
		t.Fatalf("timed out waiting for public URL: %v", ctx.Err())
	}

	endpoint := strings.TrimRight(publicURL, "/") + "/probe?token=" + url.QueryEscape(token)
	body := waitForForwardedResponse(t, ctx, endpoint, token)
	t.Logf("forwarded response: %s", strings.TrimSpace(body))

	tunnel.Stop(2 * time.Second)
	select {
	case err := <-errCh:
		errCh = nil
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("tunnel exit error = %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for tunnel exit")
	}
}

func waitForForwardedResponse(t *testing.T, ctx context.Context, endpoint string, token string) string {
	t.Helper()

	client := &http.Client{Timeout: 10 * time.Second}
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	var lastErr error
	for {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			t.Fatalf("build public request: %v", err)
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
		} else {
			bodyBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
			closeErr := resp.Body.Close()
			body := string(bodyBytes)
			switch {
			case readErr != nil:
				lastErr = readErr
			case closeErr != nil:
				lastErr = closeErr
			case resp.StatusCode == http.StatusOK && strings.Contains(body, token):
				return body
			default:
				lastErr = fmt.Errorf("status %d body %q", resp.StatusCode, truncate(body, 240))
			}
		}

		select {
		case <-ctx.Done():
			t.Fatalf("public URL did not forward to origin before timeout; last error: %v", lastErr)
		case <-ticker.C:
		}
	}
}

func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max] + "..."
}
