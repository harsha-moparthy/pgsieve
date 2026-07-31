package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PgSnapshotter implements Snapshotter against the source database, deriving
// its SQL from the engine Config. All row values are fetched as JSON and
// normalized to strings so snapshot rows and replication rows share keys.
type PgSnapshotter struct {
	pool *pgxpool.Pool
	cfg  Config
}

func NewPgSnapshotter(pool *pgxpool.Pool, cfg Config) *PgSnapshotter {
	return &PgSnapshotter{pool: pool, cfg: cfg}
}

// orderedTables returns resource tables with the scope table first, so
// snapshot emission preserves the scope-row-before-children guarantee.
func (s *PgSnapshotter) orderedTables() []string {
	scopeTable := s.cfg.ScopeTable()
	tables := make([]string, 0, len(s.cfg.Resources))
	for t := range s.cfg.Resources {
		if t != scopeTable {
			tables = append(tables, t)
		}
	}
	sort.Strings(tables)
	return append([]string{scopeTable}, tables...)
}

func (s *PgSnapshotter) ScopeRows(ctx context.Context, scope string) ([]TableRow, error) {
	var out []TableRow
	for _, table := range s.orderedTables() {
		r := s.cfg.Resources[table]
		q := fmt.Sprintf(`SELECT to_jsonb(t) FROM %s t WHERE t.%s = $1`, table, r.Scope)
		rows, err := s.queryRows(ctx, table, q, scope)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func (s *PgSnapshotter) UserRows(ctx context.Context, user string) ([]TableRow, error) {
	var out []TableRow
	for _, table := range s.orderedTables() {
		r := s.cfg.Resources[table]
		q := fmt.Sprintf(
			`SELECT to_jsonb(t) FROM %s t JOIN %s m ON m.%s::text = t.%s::text WHERE m.%s::text = $1`,
			table, s.cfg.Membership, s.cfg.ScopeCol, r.Scope, s.cfg.MemberCol)
		rows, err := s.queryRows(ctx, table, q, user)
		if err != nil {
			return nil, err
		}
		out = append(out, rows...)
	}
	return out, nil
}

func (s *PgSnapshotter) Memberships(ctx context.Context, snapshotName string) ([][2]string, error) {
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	tx, err := conn.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(ctx)
	if snapshotName != "" {
		if _, err := tx.Exec(ctx, fmt.Sprintf("SET TRANSACTION SNAPSHOT '%s'", snapshotName)); err != nil {
			return nil, fmt.Errorf("import snapshot: %w", err)
		}
	}
	q := fmt.Sprintf(`SELECT %s::text, %s::text FROM %s`,
		s.cfg.ScopeCol, s.cfg.MemberCol, s.cfg.Membership)
	rows, err := tx.Query(ctx, q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out [][2]string
	for rows.Next() {
		var scope, user string
		if err := rows.Scan(&scope, &user); err != nil {
			return nil, err
		}
		out = append(out, [2]string{scope, user})
	}
	return out, rows.Err()
}

func (s *PgSnapshotter) queryRows(ctx context.Context, table, q string, arg any) ([]TableRow, error) {
	rows, err := s.pool.Query(ctx, q, arg)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", table, err)
	}
	defer rows.Close()
	var out []TableRow
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var m map[string]any
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.UseNumber() // preserve int64 ids exactly
		if err := dec.Decode(&m); err != nil {
			return nil, err
		}
		row := make(map[string]string, len(m))
		for k, v := range m {
			if v == nil {
				continue // match replication semantics: NULLs absent
			}
			row[k] = jsonValueToString(v)
		}
		out = append(out, TableRow{Table: table, Row: row})
	}
	return out, rows.Err()
}

func jsonValueToString(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case bool:
		return strconv.FormatBool(x)
	case json.Number:
		return x.String()
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	default:
		b, _ := json.Marshal(x)
		return string(b)
	}
}
