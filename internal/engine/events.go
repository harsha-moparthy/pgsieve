package engine

// Event is one sync message delivered to a subscriber.
//
// Ordering guarantees, on which clients may rely:
//   - When a scope becomes visible (initial snapshot or a grant), the scope
//     row's upsert is delivered before any child rows of that scope.
//   - When a scope becomes invisible (a revoke), child removes are delivered
//     before the scope row's remove.
//   - "ready" is sent once, after the initial snapshot.
//
// Every upsert carries row data and is emitted only if the engine's
// membership index authorizes (scope, user) at that point in the serialized
// stream. Removes carry no row data.
type Event struct {
	Op    string            `json:"op"`              // "upsert" | "remove" | "ready"
	Table string            `json:"table,omitempty"` // resource table
	Key   string            `json:"key,omitempty"`   // primary key value
	Scope string            `json:"scope,omitempty"` // owning scope (e.g. project id)
	Row   map[string]string `json:"row,omitempty"`   // full row, upserts only
}
