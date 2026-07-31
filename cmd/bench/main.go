// bench measures pgsieve fan-out. It boots a scratch Postgres cluster and the
// sync service in-process, but all delivery happens over real HTTP/SSE on
// loopback.
//
// Scenarios:
//
//	fanout:  N subscribers all watch one project; one writer inserts tasks.
//	         Every insert must reach every subscriber -> worst-case fan-out.
//	         Reports commit-to-delivery latency percentiles per N.
//	sharded: N users each watch their own project; writes round-robin ->
//	         fan-out of 1 per write. Reports pipeline throughput and latency.
//
// Latency is measured end to end: the writer embeds time.Now() in the row
// just before INSERT; subscribers timestamp each received event. Writer and
// subscribers share one process clock.
package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"sort"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harsha-moparthy/pgsieve/internal/client"
	"github.com/harsha-moparthy/pgsieve/internal/pgtest"
	"github.com/harsha-moparthy/pgsieve/internal/server"
)

func main() {
	outDir := flag.String("out", "results", "output directory")
	fanoutCounts := flag.String("fanout", "100,500,1000,2500,5000", "subscriber counts for the fanout scenario")
	writes := flag.Int("writes", 100, "measured writes per fanout run")
	spacing := flag.Duration("spacing", 20*time.Millisecond, "gap between fanout writes")
	shardedUsers := flag.Int("sharded-users", 1000, "users/projects in the sharded scenario")
	shardedWrites := flag.Int("sharded-writes", 5000, "writes in the sharded scenario")
	flag.Parse()

	raiseNoFile()
	if err := os.MkdirAll(*outDir, 0o755); err != nil {
		log.Fatal(err)
	}

	cluster, err := pgtest.Start()
	if err != nil {
		log.Fatalf("start postgres: %v", err)
	}
	defer cluster.Stop()

	var fanoutRows []fanoutResult
	for _, s := range splitInts(*fanoutCounts) {
		r := runFanout(cluster, s, *writes, *spacing)
		fanoutRows = append(fanoutRows, r)
		fmt.Printf("fanout n=%-5d p50=%.2fms p90=%.2fms p99=%.2fms max=%.2fms deliveries=%d rate=%.0f/s heap=%dMB\n",
			r.Subscribers, r.P50ms, r.P90ms, r.P99ms, r.Maxms, r.Deliveries, r.DeliveriesPerSec, r.HeapMB)
	}
	writeJSON(*outDir+"/fanout.json", fanoutRows)
	writeFanoutCSV(*outDir+"/fanout.csv", fanoutRows)

	sh := runSharded(cluster, *shardedUsers, *shardedWrites)
	fmt.Printf("sharded users=%d writes=%d throughput=%.0f writes/s p50=%.2fms p99=%.2fms\n",
		sh.Users, sh.Writes, sh.WritesPerSec, sh.P50ms, sh.P99ms)
	writeJSON(*outDir+"/sharded.json", sh)
}

type fanoutResult struct {
	Subscribers       int     `json:"subscribers"`
	Writes            int     `json:"writes"`
	Deliveries        int     `json:"deliveries"`
	P50ms             float64 `json:"p50_ms"`
	P90ms             float64 `json:"p90_ms"`
	P99ms             float64 `json:"p99_ms"`
	Maxms             float64 `json:"max_ms"`
	DeliveriesPerSec  float64 `json:"deliveries_per_sec"`
	UnauthorizedDrops uint64  `json:"unauthorized_drops"`
	HeapMB            uint64  `json:"heap_mb"`
}

type shardedResult struct {
	Users        int     `json:"users"`
	Writes       int     `json:"writes"`
	WritesPerSec float64 `json:"writes_per_sec"`
	P50ms        float64 `json:"p50_ms"`
	P90ms        float64 `json:"p90_ms"`
	P99ms        float64 `json:"p99_ms"`
	Maxms        float64 `json:"max_ms"`
}

// env is one scenario environment: fresh database, service, HTTP server.
type env struct {
	pool *pgxpool.Pool
	svc  *server.Service
	ts   *httptest.Server
	stop func()
}

var dbSeq int

func newEnv(cluster *pgtest.Cluster) *env {
	ctx, cancel := context.WithCancel(context.Background())
	dbSeq++
	db := fmt.Sprintf("bench%d", dbSeq)
	admin, err := pgxpool.New(ctx, cluster.DSN("postgres"))
	if err != nil {
		log.Fatal(err)
	}
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		log.Fatal(err)
	}
	admin.Close()
	cfg, err := pgxpool.ParseConfig(cluster.DSN(db))
	if err != nil {
		log.Fatal(err)
	}
	cfg.MaxConns = 16
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := pool.Exec(ctx, pgtest.Schema); err != nil {
		log.Fatal(err)
	}
	svc, err := server.New(ctx, cluster.DSN(db), "pgsieve_pub", fmt.Sprintf("slot%d", dbSeq), server.DefaultConfig)
	if err != nil {
		log.Fatal(err)
	}
	ts := httptest.NewServer(svc.Handler())
	return &env{pool: pool, svc: svc, ts: ts, stop: func() {
		cancel()
		svc.Close(context.Background())
		ts.Close()
		pool.Close()
	}}
}

func runFanout(cluster *pgtest.Cluster, subscribers, writes int, spacing time.Duration) fanoutResult {
	e := newEnv(cluster)
	defer e.stop()
	ctx := context.Background()

	mustExec(e.pool, `INSERT INTO projects VALUES (1,'shared')`)
	mustExec(e.pool, `INSERT INTO project_members
		SELECT 1, 'u' || g::text FROM generate_series(0, $1::int - 1) g`, subscribers)

	httpc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256}}

	// Per-client latency capture: parse the send-timestamp out of the title.
	lat := make([][]float64, subscribers)
	var received int64
	var recvMu sync.Mutex
	clients := make([]*client.Client, subscribers)
	sem := make(chan struct{}, 128)
	var wg sync.WaitGroup
	for i := 0; i < subscribers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			lat[i] = make([]float64, 0, writes)
			// lat[i] is written only by this client's reader goroutine and
			// read only after every delivery has arrived.
			onEvent := func(te client.TimedEvent) {
				if te.Op != "upsert" || te.Table != "tasks" {
					return
				}
				ns, err := strconv.ParseInt(te.Row["title"], 10, 64)
				if err != nil {
					return // warmup rows
				}
				lat[i] = append(lat[i], float64(te.ReceivedAt.Sub(time.Unix(0, ns)).Microseconds())/1000)
				recvMu.Lock()
				received++
				recvMu.Unlock()
			}
			c, err := client.Connect(ctx, e.ts.URL, "u"+strconv.Itoa(i), httpc, onEvent)
			if err != nil {
				log.Fatalf("connect u%d: %v", i, err)
			}
			clients[i] = c
			wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if err := c.WaitReady(wctx); err != nil {
				log.Fatalf("ready u%d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	// Warmup (excluded from stats: non-numeric title) lets the replication
	// slot, connection pools, and delivery paths reach steady state.
	for w := 0; w < 10; w++ {
		mustExec(e.pool, `INSERT INTO tasks VALUES ($1, 1, 'warmup', 'open')`, 900000+w)
		time.Sleep(spacing)
	}
	time.Sleep(300 * time.Millisecond)

	firstWrite := time.Now()
	for w := 0; w < writes; w++ {
		mustExec(e.pool, `INSERT INTO tasks VALUES ($1, 1, $2, 'open')`,
			w+1, strconv.FormatInt(time.Now().UnixNano(), 10))
		time.Sleep(spacing)
	}

	// Wait for full delivery.
	want := int64(subscribers * writes)
	deadline := time.Now().Add(120 * time.Second)
	for {
		recvMu.Lock()
		got := received
		recvMu.Unlock()
		if got >= want {
			break
		}
		if time.Now().After(deadline) {
			log.Fatalf("fanout n=%d: delivered %d/%d before timeout", subscribers, got, want)
		}
		time.Sleep(2 * time.Millisecond)
	}
	span := time.Since(firstWrite) // first write to last delivery: honest rate base
	// lat[i] slices are written by reader goroutines; readers are done once
	// all deliveries arrived and no further writes occur.
	time.Sleep(50 * time.Millisecond)
	for _, c := range clients {
		c.Close()
	}

	var all []float64
	for _, l := range lat {
		all = append(all, l...)
	}
	sort.Float64s(all)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return fanoutResult{
		Subscribers:       subscribers,
		Writes:            writes,
		Deliveries:        len(all),
		P50ms:             pct(all, 50),
		P90ms:             pct(all, 90),
		P99ms:             pct(all, 99),
		Maxms:             all[len(all)-1],
		DeliveriesPerSec:  float64(len(all)) / span.Seconds(),
		UnauthorizedDrops: e.svc.Engine().Stats().UnauthorizedDrops.Load(),
		HeapMB:            ms.HeapAlloc / (1 << 20),
	}
}

func runSharded(cluster *pgtest.Cluster, users, writes int) shardedResult {
	e := newEnv(cluster)
	defer e.stop()
	ctx := context.Background()

	mustExec(e.pool, `INSERT INTO projects SELECT g, 'p'||g::text FROM generate_series(0,$1::int-1) g`, users)
	mustExec(e.pool, `INSERT INTO project_members SELECT g, 'u'||g::text FROM generate_series(0,$1::int-1) g`, users)

	httpc := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 256}}
	var mu sync.Mutex
	var all []float64
	var received int64
	clients := make([]*client.Client, users)
	sem := make(chan struct{}, 128)
	var wg sync.WaitGroup
	for i := 0; i < users; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			onEvent := func(te client.TimedEvent) {
				if te.Op != "upsert" || te.Table != "tasks" {
					return
				}
				ns, err := strconv.ParseInt(te.Row["title"], 10, 64)
				if err != nil {
					return
				}
				l := float64(te.ReceivedAt.Sub(time.Unix(0, ns)).Microseconds()) / 1000
				mu.Lock()
				all = append(all, l)
				received++
				mu.Unlock()
			}
			c, err := client.Connect(ctx, e.ts.URL, "u"+strconv.Itoa(i), httpc, onEvent)
			if err != nil {
				log.Fatalf("connect u%d: %v", i, err)
			}
			clients[i] = c
			wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			if err := c.WaitReady(wctx); err != nil {
				log.Fatalf("ready u%d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()

	start := time.Now()
	for w := 0; w < writes; w++ {
		mustExec(e.pool, `INSERT INTO tasks VALUES ($1, $2, $3, 'open')`,
			w+1, w%users, strconv.FormatInt(time.Now().UnixNano(), 10))
	}
	writeDur := time.Since(start)

	deadline := time.Now().Add(120 * time.Second)
	for {
		mu.Lock()
		got := received
		mu.Unlock()
		if got >= int64(writes) {
			break
		}
		if time.Now().After(deadline) {
			log.Fatalf("sharded: delivered %d/%d before timeout", got, writes)
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, c := range clients {
		c.Close()
	}
	sort.Float64s(all)
	return shardedResult{
		Users:        users,
		Writes:       writes,
		WritesPerSec: float64(writes) / writeDur.Seconds(),
		P50ms:        pct(all, 50),
		P90ms:        pct(all, 90),
		P99ms:        pct(all, 99),
		Maxms:        all[len(all)-1],
	}
}

func pct(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p / 100)
	return sorted[idx]
}

func mustExec(pool *pgxpool.Pool, sql string, args ...any) {
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		log.Fatalf("exec %q: %v", sql, err)
	}
}

func splitInts(s string) []int {
	var out []int
	for _, part := range splitComma(s) {
		n, err := strconv.Atoi(part)
		if err != nil {
			log.Fatalf("bad count %q", part)
		}
		out = append(out, n)
	}
	return out
}

func splitComma(s string) []string {
	var out []string
	cur := ""
	for _, r := range s {
		if r == ',' {
			if cur != "" {
				out = append(out, cur)
			}
			cur = ""
			continue
		}
		cur += string(r)
	}
	if cur != "" {
		out = append(out, cur)
	}
	return out
}

func writeJSON(path string, v any) {
	b, _ := json.MarshalIndent(v, "", "  ")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		log.Fatal(err)
	}
}

func writeFanoutCSV(path string, rows []fanoutResult) {
	f, err := os.Create(path)
	if err != nil {
		log.Fatal(err)
	}
	defer f.Close()
	w := csv.NewWriter(f)
	w.Write([]string{"subscribers", "writes", "deliveries", "p50_ms", "p90_ms", "p99_ms", "max_ms", "deliveries_per_sec"})
	for _, r := range rows {
		w.Write([]string{
			strconv.Itoa(r.Subscribers), strconv.Itoa(r.Writes), strconv.Itoa(r.Deliveries),
			fmt.Sprintf("%.3f", r.P50ms), fmt.Sprintf("%.3f", r.P90ms),
			fmt.Sprintf("%.3f", r.P99ms), fmt.Sprintf("%.3f", r.Maxms),
			fmt.Sprintf("%.1f", r.DeliveriesPerSec),
		})
	}
	w.Flush()
}

// raiseNoFile lifts the fd limit for thousands of concurrent SSE connections.
func raiseNoFile() {
	var rl syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_NOFILE, &rl); err != nil {
		return
	}
	for _, target := range []uint64{1 << 18, 1 << 16, 20480, 10240} {
		rl.Cur = target
		if rl.Max != 0 && target > rl.Max {
			continue
		}
		if syscall.Setrlimit(syscall.RLIMIT_NOFILE, &rl) == nil {
			return
		}
	}
}
