// Package engine is the subscription matcher: it consumes the ordered change
// stream, maintains the membership index, and fans permission-scoped events
// out to subscribers.
//
// All state (index, subscriber shapes) is owned by a single goroutine that
// processes changes and subscribe/unsubscribe commands serially. That makes
// the authorization decision for every emitted event well-defined: an upsert
// is emitted if and only if the membership index authorizes (scope, user) at
// that position in the stream. Permission changes and data changes cannot
// race inside the engine because they are points on the same total order.
//
// Visibility transitions:
//   - membership insert (grant)  -> synthetic upserts: the scope row and all
//     its child rows, fetched from Postgres ("move-in").
//   - membership delete (revoke) -> synthetic removes for every row of that
//     scope in the subscriber's shape ("move-out").
//   - child row changing scope   -> removes for members of the old scope,
//     upserts for members of the new one.
//
// Move-in and subscribe snapshots query Postgres at "now", which is at or
// ahead of the engine's stream position. Any change committed in that window
// is applied twice (once from the snapshot, once from the stream); upserts
// are idempotent by key and removes of absent keys are dropped, so the double
// apply converges. Nothing can be missed, because the snapshot is a superset
// of the stream position.
package engine

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/harsha-moparthy/pgsieve/internal/repl"
)

// Resource describes one synced table.
type Resource struct {
	PK    string // primary key column
	Scope string // column holding the owning scope id
}

// Config maps a demo-agnostic schema onto the engine:
// a membership table (scope id, member id) plus resource tables whose rows
// belong to a scope. The table whose Scope column equals its PK column is the
// scope table itself (e.g. projects).
type Config struct {
	Membership string // membership table name
	MemberCol  string // user column in the membership table
	ScopeCol   string // scope column in the membership table
	Resources  map[string]Resource
}

// ScopeTable returns the resource table whose rows are the scopes.
func (c Config) ScopeTable() string {
	for t, r := range c.Resources {
		if r.PK == r.Scope {
			return t
		}
	}
	return ""
}

// TableRow is a fetched row with its table.
type TableRow struct {
	Table string
	Row   map[string]string
}

// Snapshotter fetches current rows from the source database. Implementations
// must order scope-table rows before child rows.
type Snapshotter interface {
	// ScopeRows returns the scope row and all child rows of one scope.
	ScopeRows(ctx context.Context, scope string) ([]TableRow, error)
	// UserRows returns every row visible to user via the membership table.
	UserRows(ctx context.Context, user string) ([]TableRow, error)
	// Memberships returns all (scope, user) pairs, read from the exported
	// snapshot so they align exactly with the change stream start.
	Memberships(ctx context.Context, snapshotName string) ([][2]string, error)
}

// Stats are engine counters, readable concurrently.
type Stats struct {
	ChangesProcessed  atomic.Uint64
	EventsEmitted     atomic.Uint64
	UnauthorizedDrops atomic.Uint64 // upserts suppressed by the authorization check
	MoveIns           atomic.Uint64
	MoveOuts          atomic.Uint64
}

type subscribeCmd struct {
	user  string
	reply chan *Sub
	err   chan error
}

type unsubscribeCmd struct{ sub *Sub }

// Engine wires the change stream to subscribers.
type Engine struct {
	cfg   Config
	snap  Snapshotter
	index *Index
	subs  map[string][]*Sub // user -> subs
	cmds  chan any
	stats *Stats
	subID uint64
}

func New(cfg Config, snap Snapshotter) *Engine {
	return &Engine{
		cfg:   cfg,
		snap:  snap,
		index: NewIndex(),
		subs:  map[string][]*Sub{},
		cmds:  make(chan any, 64),
		stats: &Stats{},
	}
}

func (e *Engine) Stats() *Stats { return e.stats }

// Seed loads the membership index from the exported snapshot. Call before Run.
func (e *Engine) Seed(ctx context.Context, snapshotName string) error {
	pairs, err := e.snap.Memberships(ctx, snapshotName)
	if err != nil {
		return fmt.Errorf("seed memberships: %w", err)
	}
	for _, p := range pairs {
		e.index.Add(p[0], p[1])
	}
	return nil
}

// Run processes changes and commands until ctx is done or changes closes.
func (e *Engine) Run(ctx context.Context, changes <-chan repl.Change) error {
	for {
		select {
		case <-ctx.Done():
			e.closeAll()
			return ctx.Err()
		case cmd := <-e.cmds:
			if err := e.handleCmd(ctx, cmd); err != nil {
				e.closeAll()
				return err
			}
		case ch, ok := <-changes:
			if !ok {
				e.closeAll()
				return nil
			}
			if err := e.handleChange(ctx, ch); err != nil {
				e.closeAll()
				return err
			}
			e.stats.ChangesProcessed.Add(1)
		}
	}
}

// Subscribe registers a subscriber for user, delivers the initial snapshot
// followed by a "ready" event, and returns the subscription.
func (e *Engine) Subscribe(ctx context.Context, user string) (*Sub, error) {
	cmd := subscribeCmd{user: user, reply: make(chan *Sub, 1), err: make(chan error, 1)}
	select {
	case e.cmds <- cmd:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	select {
	case s := <-cmd.reply:
		return s, nil
	case err := <-cmd.err:
		return nil, err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// Unsubscribe removes a subscriber. Safe to call multiple times.
func (e *Engine) Unsubscribe(sub *Sub) {
	select {
	case e.cmds <- unsubscribeCmd{sub: sub}:
	default:
		// Engine stopping; close directly so transports unblock.
		sub.close()
	}
}

func (e *Engine) handleCmd(ctx context.Context, cmd any) error {
	switch c := cmd.(type) {
	case subscribeCmd:
		sub := newSub(atomic.AddUint64(&e.subID, 1), c.user)
		rows, err := e.snap.UserRows(ctx, c.user)
		if err != nil {
			c.err <- fmt.Errorf("initial snapshot for %s: %w", c.user, err)
			return nil // subscriber fails; engine survives
		}
		evts := make([]Event, 0, len(rows)+1)
		for _, tr := range rows {
			r := e.cfg.Resources[tr.Table]
			pk, scope := tr.Row[r.PK], tr.Row[r.Scope]
			// Strict authorization: the SQL join authorized this row at query
			// time, but the engine only emits upserts its own index (at
			// stream position) authorizes. A row granted after the stream
			// position is suppressed here and re-delivered by the move-in
			// when the grant arrives in the stream.
			if !e.index.Has(scope, c.user) {
				e.stats.UnauthorizedDrops.Add(1)
				continue
			}
			sub.shapeAdd(tr.Table, pk, scope)
			evts = append(evts, Event{Op: "upsert", Table: tr.Table, Key: pk, Scope: scope, Row: tr.Row})
		}
		evts = append(evts, Event{Op: "ready"})
		sub.enqueue(evts...)
		e.stats.EventsEmitted.Add(uint64(len(evts)))
		e.subs[c.user] = append(e.subs[c.user], sub)
		c.reply <- sub
	case unsubscribeCmd:
		list := e.subs[c.sub.User]
		for i, s := range list {
			if s == c.sub {
				e.subs[c.sub.User] = append(list[:i], list[i+1:]...)
				break
			}
		}
		if len(e.subs[c.sub.User]) == 0 {
			delete(e.subs, c.sub.User)
		}
		c.sub.close()
	}
	return nil
}

func (e *Engine) handleChange(ctx context.Context, ch repl.Change) error {
	if ch.Table == e.cfg.Membership {
		return e.handleMembership(ctx, ch)
	}
	r, ok := e.cfg.Resources[ch.Table]
	if !ok {
		return nil // untracked table
	}
	switch ch.Kind {
	case repl.Insert:
		e.emitUpsert(ch.Table, r, ch.New)
	case repl.Delete:
		e.emitRemove(ch.Table, r, ch.Old)
	case repl.Update:
		oldScope, newScope := ch.Old[r.Scope], ch.New[r.Scope]
		if oldScope == newScope {
			e.emitUpsert(ch.Table, r, ch.New)
			return nil
		}
		// Row moved between scopes: members of the old scope that are not
		// members of the new one must see a remove; members of the new scope
		// see an upsert (which also covers users in both).
		newMembers := e.index.Members(newScope)
		for user := range e.index.Members(oldScope) {
			if _, still := newMembers[user]; still {
				continue
			}
			e.removeForUser(user, ch.Table, ch.Old[r.PK])
		}
		// Users tracking the row under the old scope but no longer members
		// of either scope (shape lag) keep a stale row only if they were
		// revoked, in which case move-out already removed it.
		e.emitUpsert(ch.Table, r, ch.New)
	}
	return nil
}

func (e *Engine) handleMembership(ctx context.Context, ch repl.Change) error {
	switch ch.Kind {
	case repl.Insert:
		return e.grant(ctx, ch.New[e.cfg.ScopeCol], ch.New[e.cfg.MemberCol])
	case repl.Delete:
		e.revoke(ch.Old[e.cfg.ScopeCol], ch.Old[e.cfg.MemberCol])
	case repl.Update: // membership rows are keys; treat as delete+insert
		e.revoke(ch.Old[e.cfg.ScopeCol], ch.Old[e.cfg.MemberCol])
		return e.grant(ctx, ch.New[e.cfg.ScopeCol], ch.New[e.cfg.MemberCol])
	}
	return nil
}

// grant adds (scope, user) to the index and moves the scope into every
// subscription of that user.
func (e *Engine) grant(ctx context.Context, scope, user string) error {
	e.index.Add(scope, user)
	subs := e.subs[user]
	if len(subs) == 0 {
		return nil
	}
	e.stats.MoveIns.Add(1)
	rows, err := e.snap.ScopeRows(ctx, scope)
	if err != nil {
		return fmt.Errorf("move-in fetch for scope %s: %w", scope, err)
	}
	if !e.index.Has(scope, user) {
		// Cannot happen: the engine is serial and nothing between Add and
		// here removes it. Kept as an explicit invariant.
		e.stats.UnauthorizedDrops.Add(1)
		return nil
	}
	for _, sub := range subs {
		evts := make([]Event, 0, len(rows))
		for _, tr := range rows {
			r := e.cfg.Resources[tr.Table]
			pk := tr.Row[r.PK]
			sub.shapeAdd(tr.Table, pk, scope)
			evts = append(evts, Event{Op: "upsert", Table: tr.Table, Key: pk, Scope: scope, Row: tr.Row})
		}
		sub.enqueue(evts...)
		e.stats.EventsEmitted.Add(uint64(len(evts)))
	}
	return nil
}

// revoke removes (scope, user) from the index and moves the scope out of
// every subscription of that user: child removes first, scope row last.
func (e *Engine) revoke(scope, user string) {
	e.index.Remove(scope, user)
	subs := e.subs[user]
	if len(subs) == 0 {
		return
	}
	e.stats.MoveOuts.Add(1)
	scopeTable := e.cfg.ScopeTable()
	for _, sub := range subs {
		var evts []Event
		for table := range e.cfg.Resources {
			if table == scopeTable {
				continue
			}
			for _, pk := range sub.shapeKeysInScope(table, scope) {
				sub.shapeRemove(table, pk)
				evts = append(evts, Event{Op: "remove", Table: table, Key: pk, Scope: scope})
			}
		}
		if sub.shapeRemove(scopeTable, scope) {
			evts = append(evts, Event{Op: "remove", Table: scopeTable, Key: scope, Scope: scope})
		}
		sub.enqueue(evts...)
		e.stats.EventsEmitted.Add(uint64(len(evts)))
	}
}

// emitUpsert delivers a live row change to every authorized subscriber.
func (e *Engine) emitUpsert(table string, r Resource, row map[string]string) {
	scope, pk := row[r.Scope], row[r.PK]
	for user := range e.index.Members(scope) {
		for _, sub := range e.subs[user] {
			if !e.index.Has(scope, user) { // defense in depth; serial => always true here
				e.stats.UnauthorizedDrops.Add(1)
				continue
			}
			sub.shapeAdd(table, pk, scope)
			sub.enqueue(Event{Op: "upsert", Table: table, Key: pk, Scope: scope, Row: row})
			e.stats.EventsEmitted.Add(1)
		}
	}
}

// emitRemove delivers a live row deletion to subscribers that have the row.
func (e *Engine) emitRemove(table string, r Resource, old map[string]string) {
	scope, pk := old[r.Scope], old[r.PK]
	for user := range e.index.Members(scope) {
		for _, sub := range e.subs[user] {
			if sub.shapeRemove(table, pk) {
				sub.enqueue(Event{Op: "remove", Table: table, Key: pk, Scope: scope})
				e.stats.EventsEmitted.Add(1)
			}
		}
	}
}

func (e *Engine) closeAll() {
	for _, list := range e.subs {
		for _, s := range list {
			s.close()
		}
	}
	e.subs = map[string][]*Sub{}
}

// removeForUser removes one row from every subscription of user, if present.
func (e *Engine) removeForUser(user, table, pk string) {
	for _, sub := range e.subs[user] {
		if sub.shapeRemove(table, pk) {
			sub.enqueue(Event{Op: "remove", Table: table, Key: pk})
			e.stats.EventsEmitted.Add(1)
		}
	}
}
