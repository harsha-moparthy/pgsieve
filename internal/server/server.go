// Package server exposes subscriptions over Server-Sent Events and wires
// together the replication consumer, engine, and snapshotter.
package server

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harsha-moparthy/pgsieve/internal/engine"
	"github.com/harsha-moparthy/pgsieve/internal/repl"
)

// DefaultConfig is the demo schema mapping (projects/tasks/members).
var DefaultConfig = engine.Config{
	Membership: "project_members",
	MemberCol:  "user_id",
	ScopeCol:   "project_id",
	Resources: map[string]engine.Resource{
		"projects": {PK: "id", Scope: "id"},
		"tasks":    {PK: "id", Scope: "project_id"},
	},
}

// Service owns the full pipeline.
type Service struct {
	engine    *engine.Engine
	consumer  *repl.Consumer
	pool      *pgxpool.Pool
	engineErr atomic.Value // error from Run, if any
	runDone   chan struct{}
}

// New connects to Postgres, creates the replication slot, seeds the
// membership index from the slot's exported snapshot, and starts streaming.
func New(ctx context.Context, dsn, publication, slot string, cfg engine.Config) (*Service, error) {
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		return nil, fmt.Errorf("pool: %w", err)
	}
	consumer, err := repl.Connect(ctx, dsn, publication, slot)
	if err != nil {
		pool.Close()
		return nil, err
	}
	snap := engine.NewPgSnapshotter(pool, cfg)
	eng := engine.New(cfg, snap)
	if err := eng.Seed(ctx, consumer.SnapshotName()); err != nil {
		consumer.Close(ctx)
		pool.Close()
		return nil, err
	}
	changes, replErrs := consumer.Start(ctx)
	svc := &Service{engine: eng, consumer: consumer, pool: pool, runDone: make(chan struct{})}
	go func() {
		defer close(svc.runDone)
		if err := eng.Run(ctx, changes); err != nil && ctx.Err() == nil {
			svc.engineErr.Store(err)
		}
	}()
	go func() {
		if err, ok := <-replErrs; ok && err != nil {
			svc.engineErr.Store(fmt.Errorf("replication: %w", err))
		}
	}()
	return svc, nil
}

// Err reports a fatal pipeline error, if one occurred.
func (s *Service) Err() error {
	if v := s.engineErr.Load(); v != nil {
		return v.(error)
	}
	return nil
}

func (s *Service) Engine() *engine.Engine { return s.engine }

// Close tears the pipeline down.
func (s *Service) Close(ctx context.Context) {
	s.consumer.Close(ctx)
	<-s.runDone
	s.pool.Close()
}

// Handler returns the HTTP mux: GET /sync?user=U streams SSE batches,
// GET /stats returns engine counters.
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /sync", s.handleSync)
	mux.HandleFunc("GET /stats", s.handleStats)
	return mux
}

func (s *Service) handleSync(w http.ResponseWriter, r *http.Request) {
	user := r.URL.Query().Get("user")
	if user == "" {
		http.Error(w, "missing user parameter", http.StatusBadRequest)
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	sub, err := s.engine.Subscribe(r.Context(), user)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer s.engine.Unsubscribe(sub)

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	ctx := r.Context()
	for {
		batch := sub.Next(ctx)
		if batch == nil {
			return // ctx done or engine closed the sub
		}
		payload, err := json.Marshal(batch)
		if err != nil {
			return
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", payload); err != nil {
			return
		}
		flusher.Flush()
	}
}

func (s *Service) handleStats(w http.ResponseWriter, r *http.Request) {
	st := s.engine.Stats()
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]uint64{
		"changes_processed":  st.ChangesProcessed.Load(),
		"events_emitted":     st.EventsEmitted.Load(),
		"unauthorized_drops": st.UnauthorizedDrops.Load(),
		"move_ins":           st.MoveIns.Load(),
		"move_outs":          st.MoveOuts.Load(),
	})
}
