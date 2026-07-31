package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/harsha-moparthy/pgsieve/internal/repl"
)

var testCfg = Config{
	Membership: "project_members",
	MemberCol:  "user_id",
	ScopeCol:   "project_id",
	Resources: map[string]Resource{
		"projects": {PK: "id", Scope: "id"},
		"tasks":    {PK: "id", Scope: "project_id"},
	},
}

// fakeSnap is an in-memory Snapshotter with scriptable contents.
type fakeSnap struct {
	scopeRows   map[string][]TableRow // scope -> rows, scope row first
	userRows    map[string][]TableRow // user -> rows
	memberships [][2]string
}

func (f *fakeSnap) ScopeRows(_ context.Context, scope string) ([]TableRow, error) {
	return f.scopeRows[scope], nil
}
func (f *fakeSnap) UserRows(_ context.Context, user string) ([]TableRow, error) {
	return f.userRows[user], nil
}
func (f *fakeSnap) Memberships(_ context.Context, _ string) ([][2]string, error) {
	return f.memberships, nil
}

type harness struct {
	t       *testing.T
	eng     *Engine
	changes chan repl.Change
	cancel  context.CancelFunc
	done    chan struct{}
	sent    uint64
}

func newHarness(t *testing.T, snap *fakeSnap) *harness {
	t.Helper()
	eng := New(testCfg, snap)
	if err := eng.Seed(context.Background(), ""); err != nil {
		t.Fatalf("seed: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{t: t, eng: eng, changes: make(chan repl.Change, 64), cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(h.done)
		eng.Run(ctx, h.changes)
	}()
	t.Cleanup(func() {
		cancel()
		<-h.done
	})
	return h
}

// send pushes a change and waits until the engine has processed it, so tests
// observe deterministic state.
func (h *harness) send(ch repl.Change) {
	h.t.Helper()
	h.changes <- ch
	h.sent++
	deadline := time.Now().Add(5 * time.Second)
	for h.eng.Stats().ChangesProcessed.Load() < h.sent {
		if time.Now().After(deadline) {
			h.t.Fatalf("engine did not process change %d", h.sent)
		}
		time.Sleep(time.Millisecond)
	}
}

func (h *harness) subscribe(user string) *Sub {
	h.t.Helper()
	sub, err := h.eng.Subscribe(context.Background(), user)
	if err != nil {
		h.t.Fatalf("subscribe %s: %v", user, err)
	}
	return sub
}

// drain collects exactly n events (or fails after a timeout).
func drain(t *testing.T, sub *Sub, n int) []Event {
	t.Helper()
	var out []Event
	for len(out) < n {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		batch := sub.Next(ctx)
		cancel()
		if batch == nil {
			t.Fatalf("expected %d events, got %d before stream ended", n, len(out))
		}
		out = append(out, batch...)
	}
	if len(out) > n {
		t.Fatalf("expected exactly %d events, got %d: %+v", n, len(out), out)
	}
	return out
}

// assertQuiet asserts no events arrive within the window.
func assertQuiet(t *testing.T, sub *Sub, window time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), window)
	defer cancel()
	if batch := sub.Next(ctx); batch != nil {
		t.Fatalf("expected no events, got %+v", batch)
	}
}

func memIns(project, user string) repl.Change {
	return repl.Change{Kind: repl.Insert, Table: "project_members",
		New: repl.Row{"project_id": project, "user_id": user}}
}
func memDel(project, user string) repl.Change {
	return repl.Change{Kind: repl.Delete, Table: "project_members",
		Old: repl.Row{"project_id": project, "user_id": user}}
}
func taskIns(id, project string) repl.Change {
	return repl.Change{Kind: repl.Insert, Table: "tasks",
		New: repl.Row{"id": id, "project_id": project, "title": "t" + id}}
}
func taskDel(id, project string) repl.Change {
	return repl.Change{Kind: repl.Delete, Table: "tasks",
		Old: repl.Row{"id": id, "project_id": project, "title": "t" + id}}
}
func projIns(id string) repl.Change {
	return repl.Change{Kind: repl.Insert, Table: "projects",
		New: repl.Row{"id": id, "name": "p" + id}}
}
func projDel(id string) repl.Change {
	return repl.Change{Kind: repl.Delete, Table: "projects",
		Old: repl.Row{"id": id, "name": "p" + id}}
}

func TestLiveScoping(t *testing.T) {
	snap := &fakeSnap{memberships: [][2]string{{"1", "alice"}, {"2", "bob"}}}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	bob := h.subscribe("bob")
	drain(t, alice, 1) // ready
	drain(t, bob, 1)   // ready

	h.send(taskIns("10", "1"))
	h.send(taskIns("20", "2"))

	got := drain(t, alice, 1)[0]
	if got.Table != "tasks" || got.Key != "10" || got.Op != "upsert" {
		t.Fatalf("alice got wrong event: %+v", got)
	}
	got = drain(t, bob, 1)[0]
	if got.Key != "20" {
		t.Fatalf("bob got wrong event: %+v", got)
	}
	assertQuiet(t, alice, 100*time.Millisecond)
	assertQuiet(t, bob, 100*time.Millisecond)
	if d := h.eng.Stats().UnauthorizedDrops.Load(); d != 0 {
		t.Fatalf("unauthorized drops: %d", d)
	}
}

func TestGrantMoveInOrdering(t *testing.T) {
	snap := &fakeSnap{
		scopeRows: map[string][]TableRow{
			"1": {
				{Table: "projects", Row: map[string]string{"id": "1", "name": "p1"}},
				{Table: "tasks", Row: map[string]string{"id": "10", "project_id": "1"}},
				{Table: "tasks", Row: map[string]string{"id": "11", "project_id": "1"}},
			},
		},
	}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	drain(t, alice, 1) // ready

	h.send(memIns("1", "alice"))
	evts := drain(t, alice, 3)
	if evts[0].Table != "projects" || evts[0].Key != "1" {
		t.Fatalf("scope row must be first, got %+v", evts[0])
	}
	for _, e := range evts[1:] {
		if e.Table != "tasks" || e.Op != "upsert" || e.Scope != "1" {
			t.Fatalf("bad move-in child event: %+v", e)
		}
	}
}

func TestRevokeMoveOutOrderingAndQuiescence(t *testing.T) {
	snap := &fakeSnap{
		memberships: [][2]string{{"1", "alice"}},
		userRows: map[string][]TableRow{
			"alice": {
				{Table: "projects", Row: map[string]string{"id": "1", "name": "p1"}},
				{Table: "tasks", Row: map[string]string{"id": "10", "project_id": "1"}},
				{Table: "tasks", Row: map[string]string{"id": "11", "project_id": "1"}},
			},
		},
	}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	drain(t, alice, 4) // 3 rows + ready

	h.send(memDel("1", "alice"))
	evts := drain(t, alice, 3)
	last := evts[len(evts)-1]
	if last.Table != "projects" || last.Op != "remove" || last.Key != "1" {
		t.Fatalf("scope row remove must be last, got %+v", evts)
	}
	for _, e := range evts[:2] {
		if e.Table != "tasks" || e.Op != "remove" {
			t.Fatalf("expected task removes first, got %+v", evts)
		}
	}

	// Post-revocation writes to the scope must not leak.
	h.send(taskIns("12", "1"))
	h.send(taskIns("13", "1"))
	assertQuiet(t, alice, 150*time.Millisecond)
}

func TestTaskMovedBetweenScopes(t *testing.T) {
	snap := &fakeSnap{memberships: [][2]string{{"1", "alice"}, {"2", "bob"}, {"1", "carol"}, {"2", "carol"}}}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	bob := h.subscribe("bob")
	carol := h.subscribe("carol")
	drain(t, alice, 1)
	drain(t, bob, 1)
	drain(t, carol, 1)

	h.send(taskIns("10", "1")) // visible to alice + carol
	drain(t, alice, 1)
	drain(t, carol, 1)

	// Move task 10 from project 1 to project 2.
	h.send(repl.Change{Kind: repl.Update, Table: "tasks",
		Old: repl.Row{"id": "10", "project_id": "1", "title": "t10"},
		New: repl.Row{"id": "10", "project_id": "2", "title": "t10"}})

	if e := drain(t, alice, 1)[0]; e.Op != "remove" || e.Key != "10" {
		t.Fatalf("alice should see remove, got %+v", e)
	}
	if e := drain(t, bob, 1)[0]; e.Op != "upsert" || e.Key != "10" || e.Scope != "2" {
		t.Fatalf("bob should see upsert in scope 2, got %+v", e)
	}
	if e := drain(t, carol, 1)[0]; e.Op != "upsert" || e.Scope != "2" {
		t.Fatalf("carol (member of both) should see upsert, got %+v", e)
	}
	assertQuiet(t, alice, 100*time.Millisecond)
}

func TestSnapshotAuthorizationSuppression(t *testing.T) {
	// UserRows claims a row in scope 9, but the index (stream position) does
	// not authorize it: the engine must suppress it and count the drop.
	snap := &fakeSnap{
		userRows: map[string][]TableRow{
			"alice": {{Table: "tasks", Row: map[string]string{"id": "90", "project_id": "9"}}},
		},
	}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	evts := drain(t, alice, 1)
	if evts[0].Op != "ready" {
		t.Fatalf("expected only ready, got %+v", evts)
	}
	if d := h.eng.Stats().UnauthorizedDrops.Load(); d != 1 {
		t.Fatalf("expected 1 unauthorized drop, got %d", d)
	}
}

func TestProjectDeleteCascadeBothOrders(t *testing.T) {
	for name, order := range map[string][]repl.Change{
		"members-first": {memDel("1", "alice"), taskDel("10", "1"), projDel("1")},
		"tasks-first":   {taskDel("10", "1"), memDel("1", "alice"), projDel("1")},
	} {
		t.Run(name, func(t *testing.T) {
			snap := &fakeSnap{
				memberships: [][2]string{{"1", "alice"}},
				userRows: map[string][]TableRow{
					"alice": {
						{Table: "projects", Row: map[string]string{"id": "1", "name": "p1"}},
						{Table: "tasks", Row: map[string]string{"id": "10", "project_id": "1"}},
					},
				},
			}
			h := newHarness(t, snap)
			alice := h.subscribe("alice")
			drain(t, alice, 3) // 2 rows + ready
			for _, ch := range order {
				h.send(ch)
			}
			// Both orders converge to: task 10 removed, project 1 removed,
			// exactly once each.
			evts := drain(t, alice, 2)
			seen := map[string]int{}
			for _, e := range evts {
				if e.Op != "remove" {
					t.Fatalf("expected removes only, got %+v", evts)
				}
				seen[e.Table+"/"+e.Key]++
			}
			if seen["tasks/10"] != 1 || seen["projects/1"] != 1 {
				t.Fatalf("wrong removes: %+v", seen)
			}
			assertQuiet(t, alice, 100*time.Millisecond)
		})
	}
}

func TestMembershipUpdateActsAsRevokeGrant(t *testing.T) {
	snap := &fakeSnap{
		memberships: [][2]string{{"1", "alice"}},
		userRows: map[string][]TableRow{
			"alice": {{Table: "projects", Row: map[string]string{"id": "1", "name": "p1"}}},
		},
		scopeRows: map[string][]TableRow{
			"2": {{Table: "projects", Row: map[string]string{"id": "2", "name": "p2"}}},
		},
	}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	drain(t, alice, 2) // project 1 + ready

	h.send(repl.Change{Kind: repl.Update, Table: "project_members",
		Old: repl.Row{"project_id": "1", "user_id": "alice"},
		New: repl.Row{"project_id": "2", "user_id": "alice"}})
	evts := drain(t, alice, 2)
	if evts[0].Op != "remove" || evts[0].Key != "1" {
		t.Fatalf("expected remove of project 1 first, got %+v", evts)
	}
	if evts[1].Op != "upsert" || evts[1].Key != "2" {
		t.Fatalf("expected upsert of project 2, got %+v", evts)
	}
}

func TestUpsertIdempotency(t *testing.T) {
	snap := &fakeSnap{memberships: [][2]string{{"1", "alice"}}}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	drain(t, alice, 1)
	h.send(taskIns("10", "1"))
	h.send(repl.Change{Kind: repl.Update, Table: "tasks",
		Old: repl.Row{"id": "10", "project_id": "1", "title": "t10"},
		New: repl.Row{"id": "10", "project_id": "1", "title": "renamed"}})
	evts := drain(t, alice, 2)
	if evts[1].Row["title"] != "renamed" {
		t.Fatalf("update payload wrong: %+v", evts[1])
	}
}

func TestGrantRevokeFlapNeverLeaks(t *testing.T) {
	snap := &fakeSnap{
		scopeRows: map[string][]TableRow{
			"1": {{Table: "projects", Row: map[string]string{"id": "1", "name": "p1"}}},
		},
	}
	h := newHarness(t, snap)
	alice := h.subscribe("alice")
	drain(t, alice, 1)

	const cycles = 50
	for i := 0; i < cycles; i++ {
		h.send(memIns("1", "alice"))
		h.send(taskIns(fmt.Sprint(100+i), "1")) // visible
		h.send(memDel("1", "alice"))
		h.send(taskIns(fmt.Sprint(1000+i), "1")) // must NOT be visible
	}
	// Per cycle: project upsert, task upsert, task remove + project remove.
	evts := drain(t, alice, cycles*4)
	have := false
	for _, e := range evts {
		switch {
		case e.Table == "projects" && e.Op == "upsert":
			have = true
		case e.Table == "projects" && e.Op == "remove":
			have = false
		case e.Table == "tasks" && e.Op == "upsert":
			if !have {
				t.Fatalf("task upsert while project not visible: %+v", e)
			}
		}
	}
	assertQuiet(t, alice, 150*time.Millisecond)
	if d := h.eng.Stats().UnauthorizedDrops.Load(); d != 0 {
		t.Fatalf("engine relied on the authorization backstop %d times", d)
	}
}

func TestIndex(t *testing.T) {
	ix := NewIndex()
	ix.Add("1", "a")
	ix.Add("1", "b")
	if !ix.Has("1", "a") || !ix.Has("1", "b") || ix.Has("2", "a") {
		t.Fatal("index membership wrong")
	}
	ix.Remove("1", "a")
	if ix.Has("1", "a") || !ix.Has("1", "b") {
		t.Fatal("remove wrong")
	}
	if len(ix.Members("1")) != 1 || len(ix.Scopes("b")) != 1 {
		t.Fatal("cardinalities wrong")
	}
	ix.Remove("1", "b")
	if len(ix.Members("1")) != 0 {
		t.Fatal("empty scope should have no members")
	}
}

func TestSubBatchingAndClose(t *testing.T) {
	s := newSub(1, "u")
	s.enqueue(Event{Op: "upsert", Key: "1"})
	s.enqueue(Event{Op: "upsert", Key: "2"}, Event{Op: "remove", Key: "1"})
	batch := s.Next(context.Background())
	if len(batch) != 3 || batch[0].Key != "1" || batch[2].Op != "remove" {
		t.Fatalf("batch wrong: %+v", batch)
	}
	done := make(chan []Event, 1)
	go func() { done <- s.Next(context.Background()) }()
	time.Sleep(20 * time.Millisecond)
	s.close()
	if b := <-done; b != nil {
		t.Fatalf("expected nil after close, got %+v", b)
	}
}
