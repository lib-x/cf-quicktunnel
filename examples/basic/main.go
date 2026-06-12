// Example: expose a local HTTP server via a temporary Cloudflare URL.
//
// Run with:
//
//	go run .
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	quicktunnel "github.com/lib-x/cf-quicktunnel"
)

func main() {
	listenAddr := flag.String("listen", "127.0.0.1:8080", "local HTTP listen address")
	protocol := flag.String("protocol", quicktunnel.ProtocolQUIC, "edge protocol: quic, http2, or auto")
	flag.Parse()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "Hello from quicktunnel! path=%s\n", r.URL.Path)
	})

	server := &http.Server{
		Addr:    *listenAddr,
		Handler: mux,
	}
	serverErr := make(chan error, 1)
	go func() {
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	t, err := quicktunnel.New(quicktunnel.Config{
		LocalAddr:   "http://" + server.Addr,
		GracePeriod: 30 * time.Second,
		Mode:        quicktunnel.ShutdownGraceful,
		Protocol:    *protocol,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "quicktunnel.New:", err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	urlCh, errCh := t.Start(ctx)

	// Wait for public URL
	select {
	case url := <-urlCh:
		fmt.Println("Public URL:", url)
	case err := <-errCh:
		fmt.Fprintln(os.Stderr, "tunnel failed before URL:", err)
		os.Exit(1)
	case err := <-serverErr:
		fmt.Fprintln(os.Stderr, "local server failed:", err)
		os.Exit(1)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("\nShutting down...")
	t.Stop(0) // uses GracePeriod from config
	_ = server.Shutdown(context.Background())

	if err := <-errCh; err != nil {
		fmt.Fprintln(os.Stderr, "tunnel exit error:", err)
	}
	if err := <-serverErr; err != nil {
		fmt.Fprintln(os.Stderr, "local server exit error:", err)
	}
	fmt.Println("Done.")
}
