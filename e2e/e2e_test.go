// Package e2e runs the leak suite against a real Postgres: a scratch cluster
// with wal_level=logical is booted per test binary, and each test gets a
// fresh database, publication, replication slot, engine, and HTTP server.
package e2e

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/harsha-moparthy/pgsieve/internal/client"
	"github.com/harsha-moparthy/pgsieve/internal/pgtest"
	"github.com/harsha-moparthy/pgsieve/internal/server"
)

var (
	cluster    *pgtest.Cluster
	clusterErr error
	dbSeq      atomic.Int64
)

func TestMain(m *testing.M) {
	cluster, clusterErr = pgtest.Start()
	code := m.Run()
	if cluster != nil {
		cluster.Stop()
	}
	os.Exit(code)
}

// env is one isolated test environment.
type env struct {
	t    *testing.T
	pool *pgxpool.Pool // writer pool
	base string        // HTTP base URL
	svc  *server.Service
}

func newEnv(t *testing.T) *env {
	t.Helper()
	if cluster == nil {
		t.Skipf("no local postgres: %v", clusterErr)
	}
	ctx := context.Background()
	db := fmt.Sprintf("t%d_%d", dbSeq.Add(1), time.Now().UnixNano()%1e6)

	admin, err := pgxpool.New(ctx, cluster.DSN("postgres"))
	if err != nil {
		t.Fatalf("admin pool: %v", err)
	}
	defer admin.Close()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+db); err != nil {
		t.Fatalf("create db: %v", err)
	}

	dsn := cluster.DSN(db)
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	if _, err := pool.Exec(ctx, pgtest.Schema); err != nil {
		t.Fatalf("schema: %v", err)
	}

	e := &env{t: t, pool: pool}
	t.Cleanup(pool.Close)
	return e
}

// start boots the sync service; call after seeding initial data.
func (e *env) start() {
	e.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	dsn := e.pool.Config().ConnString()
	svc, err := server.New(ctx, dsn, "pgsieve_pub", fmt.Sprintf("slot_%d", dbSeq.Load()), server.DefaultConfig)
	if err != nil {
		cancel()
		e.t.Fatalf("service: %v", err)
	}
	ts := httptest.NewServer(svc.Handler())
	e.base = ts.URL
	e.svc = svc
	e.t.Cleanup(func() {
		cancel()
		svc.Close(context.Background())
		ts.Close()
	})
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("exec %q: %v", sql, err)
	}
}

func (e *env) connect(user string) *client.Client {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c, err := client.Connect(context.Background(), e.base, user, nil, nil)
	if err != nil {
		e.t.Fatalf("connect %s: %v", user, err)
	}
	e.t.Cleanup(c.Close)
	if err := c.WaitReady(ctx); err != nil {
		e.t.Fatalf("ready %s: %v", user, err)
	}
	return c
}

// sqlTaskIDs is the ground truth: task ids visible to user right now.
func (e *env) sqlTaskIDs(user string) map[string]bool {
	e.t.Helper()
	rows, err := e.pool.Query(context.Background(),
		`SELECT t.id::text FROM tasks t JOIN project_members m ON m.project_id = t.project_id
		 WHERE m.user_id = $1`, user)
	if err != nil {
		e.t.Fatalf("ground truth query: %v", err)
	}
	defer rows.Close()
	out := map[string]bool{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			e.t.Fatalf("scan: %v", err)
		}
		out[id] = true
	}
	return out
}

// waitForKey polls until the client's table state contains key.
func waitForKey(t *testing.T, c *client.Client, table, key string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, ok := c.Rows(table)[key]; ok {
			return
		}
		if err := c.Err(); err != nil {
			t.Fatalf("client error while waiting for %s/%s: %v", table, key, err)
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s/%s (have %d rows)", table, key, len(c.Rows(table)))
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitGone polls until key disappears from the client's table state.
func waitGone(t *testing.T, c *client.Client, table, key string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		if _, ok := c.Rows(table)[key]; !ok {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s/%s to be removed", table, key)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestInitialSnapshotIsScoped(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO projects VALUES (1,'alpha'), (2,'beta')`)
	e.exec(`INSERT INTO project_members VALUES (1,'alice'), (2,'bob')`)
	e.exec(`INSERT INTO tasks VALUES (10,1,'a-task','open'), (11,1,'a-task-2','open'), (20,2,'b-task','open')`)
	e.start()

	alice := e.connect("alice")
	bob := e.connect("bob")

	aliceTasks := alice.Rows("tasks")
	if len(aliceTasks) != 2 {
		t.Fatalf("alice should have 2 tasks, got %v", aliceTasks)
	}
	if _, leaked := aliceTasks["20"]; leaked {
		t.Fatal("LEAK: alice received bob's task")
	}
	if len(bob.Rows("tasks")) != 1 || len(bob.Rows("projects")) != 1 {
		t.Fatalf("bob state wrong: %v %v", bob.Rows("tasks"), bob.Rows("projects"))
	}
	if _, leaked := bob.Rows("projects")["1"]; leaked {
		t.Fatal("LEAK: bob received alice's project")
	}
}

func TestLiveChangesAreScoped(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO projects VALUES (1,'alpha'), (2,'beta')`)
	e.exec(`INSERT INTO project_members VALUES (1,'alice'), (2,'bob')`)
	e.start()

	alice := e.connect("alice")
	bob := e.connect("bob")

	e.exec(`INSERT INTO tasks VALUES (10,1,'a','open')`)
	e.exec(`INSERT INTO tasks VALUES (20,2,'b','open')`)
	waitForKey(t, alice, "tasks", "10", 5*time.Second)
	waitForKey(t, bob, "tasks", "20", 5*time.Second)

	e.exec(`UPDATE tasks SET status='done' WHERE id=10`)
	deadline := time.Now().Add(5 * time.Second)
	for alice.Rows("tasks")["10"]["status"] != "done" {
		if time.Now().After(deadline) {
			t.Fatalf("update not applied: %v", alice.Rows("tasks")["10"])
		}
		time.Sleep(5 * time.Millisecond)
	}
	e.exec(`DELETE FROM tasks WHERE id=10`)
	waitGone(t, alice, "tasks", "10", 5*time.Second)

	if _, leaked := alice.Rows("tasks")["20"]; leaked {
		t.Fatal("LEAK: alice received bob's task")
	}
	if n := len(bob.Events()); n != 3 { // project 2 snapshot + ready + task 20
		t.Fatalf("bob should have seen exactly 3 events, got %+v", bob.Events())
	}
}

func TestGrantAndRevokeTransitions(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO projects VALUES (1,'alpha')`)
	e.exec(`INSERT INTO tasks VALUES (10,1,'t1','open'), (11,1,'t2','open')`)
	e.start()

	alice := e.connect("alice")
	if n := len(alice.Rows("tasks")); n != 0 {
		t.Fatalf("alice should start empty, got %d tasks", n)
	}

	// Grant: synthetic inserts for the project and all its existing tasks.
	e.exec(`INSERT INTO project_members VALUES (1,'alice')`)
	waitForKey(t, alice, "projects", "1", 5*time.Second)
	waitForKey(t, alice, "tasks", "10", 5*time.Second)
	waitForKey(t, alice, "tasks", "11", 5*time.Second)

	// Scope-row-first ordering across the move-in.
	var sawProject bool
	for _, ev := range alice.Events() {
		if ev.Op == "upsert" && ev.Table == "projects" && ev.Key == "1" {
			sawProject = true
		}
		if ev.Op == "upsert" && ev.Table == "tasks" && !sawProject {
			t.Fatalf("task upsert before project upsert: %+v", alice.Events())
		}
	}

	// Revoke: synthetic deletes, children before scope row.
	e.exec(`DELETE FROM project_members WHERE project_id=1 AND user_id='alice'`)
	waitGone(t, alice, "projects", "1", 5*time.Second)
	if n := len(alice.Rows("tasks")); n != 0 {
		t.Fatalf("tasks should be removed on revoke, got %d", n)
	}

	// Quiescence: post-revocation writes must never arrive.
	before := alice.EventCount()
	e.exec(`INSERT INTO tasks VALUES (12,1,'secret','open')`)
	e.exec(`UPDATE tasks SET title='secret2' WHERE id=10`)
	time.Sleep(300 * time.Millisecond)
	if after := alice.EventCount(); after != before {
		t.Fatalf("LEAK: %d events after revocation: %+v", after-before, alice.Events()[before:])
	}
}

func TestTaskMovedBetweenProjects(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO projects VALUES (1,'alpha'), (2,'beta')`)
	e.exec(`INSERT INTO project_members VALUES (1,'alice'), (2,'bob')`)
	e.exec(`INSERT INTO tasks VALUES (10,1,'movable','open')`)
	e.start()

	alice := e.connect("alice")
	bob := e.connect("bob")
	waitForKey(t, alice, "tasks", "10", 5*time.Second)

	e.exec(`UPDATE tasks SET project_id=2 WHERE id=10`)
	waitGone(t, alice, "tasks", "10", 5*time.Second)
	waitForKey(t, bob, "tasks", "10", 5*time.Second)
	if bob.Rows("tasks")["10"]["project_id"] != "2" {
		t.Fatalf("bob's copy has wrong scope: %v", bob.Rows("tasks")["10"])
	}
}

// TestRevocationRaceHammer floods a project with writes while membership for
// one user flaps concurrently, then checks two things:
//  1. Ordering invariant: the client never receives a task upsert for the
//     contested project while it does not hold the project row.
//  2. Convergence: after quiescing, the client state equals SQL ground truth.
func TestRevocationRaceHammer(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO projects VALUES (1,'contested'), (999,'control')`)
	e.exec(`INSERT INTO project_members VALUES (999,'alice')`)
	e.start()

	alice := e.connect("alice")

	ctx, stopWriters := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var nextTask atomic.Int64
	nextTask.Store(1000)

	// Writer: continuous inserts/updates into the contested project.
	wg.Add(1)
	go func() {
		defer wg.Done()
		for ctx.Err() == nil {
			id := nextTask.Add(1)
			e.pool.Exec(context.Background(),
				`INSERT INTO tasks VALUES ($1, 1, 'hammer', 'open')`, id)
			e.pool.Exec(context.Background(),
				`UPDATE tasks SET status='churn' WHERE id=$1`, id-1)
		}
	}()

	// Flapper: grant/revoke alice on the contested project.
	const cycles = 30
	for i := 0; i < cycles; i++ {
		e.exec(`INSERT INTO project_members VALUES (1,'alice')`)
		time.Sleep(time.Duration(1+i%7) * time.Millisecond) // vary interleaving
		e.exec(`DELETE FROM project_members WHERE project_id=1 AND user_id='alice'`)
		time.Sleep(time.Duration(1+i%5) * time.Millisecond)
	}
	stopWriters()
	wg.Wait()

	// End on a grant so convergence must include every hammered task.
	e.exec(`INSERT INTO project_members VALUES (1,'alice')`)

	// Quiesce: sentinel through the control project flushes the pipeline.
	e.exec(`INSERT INTO tasks VALUES (1,999,'sentinel','open')`)
	waitForKey(t, alice, "tasks", "1", 10*time.Second)

	// Invariant 1: no task upsert for project 1 while not holding project 1.
	holding := false
	violations := 0
	for _, ev := range alice.Events() {
		switch {
		case ev.Table == "projects" && ev.Key == "1" && ev.Op == "upsert":
			holding = true
		case ev.Table == "projects" && ev.Key == "1" && ev.Op == "remove":
			holding = false
		case ev.Table == "tasks" && ev.Op == "upsert" && ev.Scope == "1" && !holding:
			violations++
		}
	}
	if violations > 0 {
		t.Fatalf("LEAK: %d task upserts delivered while project not visible", violations)
	}

	// Invariant 2: convergence with ground truth.
	truth := e.sqlTaskIDs("alice")
	got := alice.Rows("tasks")
	for id := range truth {
		if _, ok := got[id]; !ok {
			t.Fatalf("missing task %s (truth has %d, client has %d)", id, len(truth), len(got))
		}
	}
	for id := range got {
		if !truth[id] {
			t.Fatalf("LEAK: client holds task %s not in ground truth", id)
		}
	}
	if err := alice.Err(); err != nil {
		t.Fatalf("client transport error: %v", err)
	}
	t.Logf("hammer: %d events, %d tasks converged, %d grant/revoke cycles",
		len(alice.Events()), len(got), cycles)
}

// TestSubscribeUnderLoad connects a client while writes are in flight and
// verifies the snapshot+stream join converges without gaps or leaks.
func TestSubscribeUnderLoad(t *testing.T) {
	e := newEnv(t)
	e.exec(`INSERT INTO projects VALUES (1,'alpha'), (2,'other')`)
	e.exec(`INSERT INTO project_members VALUES (1,'alice'), (2,'bob')`)
	e.start()

	ctx, stop := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var id atomic.Int64
	for w := 0; w < 3; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for ctx.Err() == nil {
				n := id.Add(1)
				project := 1 + n%2 // interleave both projects
				e.pool.Exec(context.Background(),
					`INSERT INTO tasks VALUES ($1, $2, 'load', 'open')`, n, project)
			}
		}(w)
	}
	time.Sleep(100 * time.Millisecond) // let the storm build

	alice := e.connect("alice") // subscribes mid-storm
	time.Sleep(200 * time.Millisecond)
	stop()
	wg.Wait()

	e.exec(`INSERT INTO tasks VALUES (900001, 1, 'sentinel', 'open')`)
	waitForKey(t, alice, "tasks", "900001", 10*time.Second)

	truth := e.sqlTaskIDs("alice")
	got := alice.Rows("tasks")
	if len(got) != len(truth) {
		t.Fatalf("converged size mismatch: client %d vs truth %d", len(got), len(truth))
	}
	for idStr := range got {
		if !truth[idStr] {
			t.Fatalf("LEAK: client holds %s not in truth", idStr)
		}
	}
	t.Logf("subscribe-under-load: converged on %d tasks", len(got))
}
