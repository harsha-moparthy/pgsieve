// pgsieve serves permission-scoped sync subscriptions over SSE, driven by
// Postgres logical replication.
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/harsha-moparthy/pgsieve/internal/server"
)

func main() {
	dsn := flag.String("dsn", os.Getenv("PGSIEVE_DSN"), "Postgres connection string (or PGSIEVE_DSN)")
	pub := flag.String("publication", "pgsieve_pub", "publication name")
	slot := flag.String("slot", "pgsieve_slot", "replication slot name (temporary)")
	addr := flag.String("addr", "127.0.0.1:8080", "listen address")
	flag.Parse()

	if *dsn == "" {
		log.Fatal("missing -dsn / PGSIEVE_DSN")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	svc, err := server.New(ctx, *dsn, *pub, *slot, server.DefaultConfig)
	if err != nil {
		log.Fatalf("start: %v", err)
	}
	defer svc.Close(context.Background())

	httpSrv := &http.Server{Addr: *addr, Handler: svc.Handler()}
	go func() {
		<-ctx.Done()
		httpSrv.Shutdown(context.Background())
	}()
	fmt.Printf("pgsieve listening on http://%s  (GET /sync?user=<id>, GET /stats)\n", *addr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatal(err)
	}
}
