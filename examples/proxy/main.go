// Example: embed an http.Handler and expose it as a temporary public URL,
// all in-process, with no separately managed local server.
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
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	quicktunnel "github.com/lib-x/cf-quicktunnel"
)

func main() {
	protocol := flag.String("protocol", quicktunnel.ProtocolQUIC, "edge protocol: quic, http2, or auto")
	flag.Parse()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Fprintln(os.Stderr, "listen:", err)
		os.Exit(1)
	}
	addr := "http://" + ln.Addr().String()

	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "served from in-process handler at %s\n", r.URL.Path)
	})
	server := &http.Server{Handler: mux}
	serverErr := make(chan error, 1)
	go func() {
		if err := server.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- err
		}
		close(serverErr)
	}()

	t, err := quicktunnel.New(quicktunnel.Config{
		LocalAddr:   addr,
		GracePeriod: 10 * time.Second,
		Protocol:    *protocol,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	urlCh, errCh := t.Start(ctx)

	select {
	case url := <-urlCh:
		fmt.Printf("Handler is live at: %s\n", url)
	case err := <-errCh:
		fmt.Fprintln(os.Stderr, "startup error:", err)
		os.Exit(1)
	case err := <-serverErr:
		fmt.Fprintln(os.Stderr, "local server failed:", err)
		os.Exit(1)
	}

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	fmt.Println("shutting down...")
	t.Stop(0)
	_ = server.Shutdown(context.Background())
	if err := <-errCh; err != nil {
		fmt.Fprintln(os.Stderr, "exit:", err)
	}
	if err := <-serverErr; err != nil {
		fmt.Fprintln(os.Stderr, "local server exit error:", err)
	}
	cancel()
}
