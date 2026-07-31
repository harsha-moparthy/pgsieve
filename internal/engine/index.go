package engine

// Index is the in-memory membership index: which users can see which scopes.
// It is seeded from the replication slot's exported snapshot and then
// maintained exclusively from the change stream, so it is always exact with
// respect to the engine's position in the stream.
type Index struct {
	byScope map[string]map[string]struct{} // scope -> set of users
	byUser  map[string]map[string]struct{} // user -> set of scopes
}

func NewIndex() *Index {
	return &Index{
		byScope: map[string]map[string]struct{}{},
		byUser:  map[string]map[string]struct{}{},
	}
}

func (ix *Index) Add(scope, user string) {
	if ix.byScope[scope] == nil {
		ix.byScope[scope] = map[string]struct{}{}
	}
	ix.byScope[scope][user] = struct{}{}
	if ix.byUser[user] == nil {
		ix.byUser[user] = map[string]struct{}{}
	}
	ix.byUser[user][scope] = struct{}{}
}

func (ix *Index) Remove(scope, user string) {
	if s := ix.byScope[scope]; s != nil {
		delete(s, user)
		if len(s) == 0 {
			delete(ix.byScope, scope)
		}
	}
	if s := ix.byUser[user]; s != nil {
		delete(s, scope)
		if len(s) == 0 {
			delete(ix.byUser, user)
		}
	}
}

func (ix *Index) Has(scope, user string) bool {
	_, ok := ix.byScope[scope][user]
	return ok
}

// Members returns the set of users who can see scope. The returned map must
// not be mutated.
func (ix *Index) Members(scope string) map[string]struct{} { return ix.byScope[scope] }

// Scopes returns the set of scopes user can see. Must not be mutated.
func (ix *Index) Scopes(user string) map[string]struct{} { return ix.byUser[user] }
