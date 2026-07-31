// Package repl consumes a Postgres logical replication stream (pgoutput
// plugin) and turns it into a totally ordered stream of row changes.
//
// The consumer creates a temporary replication slot with an exported
// snapshot. Callers seed any derived state (e.g. the membership index) from
// that snapshot, then start streaming from the slot's consistent point. This
// guarantees the seeded state and the change stream line up exactly: no
// change is missed and none is double-counted.
package repl

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// Kind is the type of a row change.
type Kind int

const (
	Insert Kind = iota
	Update
	Delete
)

func (k Kind) String() string {
	switch k {
	case Insert:
		return "insert"
	case Update:
		return "update"
	case Delete:
		return "delete"
	}
	return "unknown"
}

// Row is a decoded tuple: column name -> text-format value. NULL columns are
// absent from the map.
type Row map[string]string

// Change is one row change, in commit order.
type Change struct {
	Kind  Kind
	Table string
	// New is the row after the change (nil for deletes).
	New Row
	// Old is the row before the change (nil for inserts). Tables must have
	// REPLICA IDENTITY FULL so updates and deletes carry the full old row.
	Old Row
	// LSN is the commit LSN of the containing transaction.
	LSN pglogrepl.LSN
}

// Consumer owns the replication connection and slot.
type Consumer struct {
	conn        *pgconn.PgConn
	slot        string
	publication string
	snapshot    string
	consistent  pglogrepl.LSN
	cancel      context.CancelFunc
	done        chan struct{}
}

// Connect opens a replication connection, creates a temporary slot and
// exports its snapshot. The returned consumer is not streaming yet: read any
// seed state using SnapshotName first, then call Start.
func Connect(ctx context.Context, dsn, publication, slot string) (*Consumer, error) {
	cfg, err := pgconn.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.RuntimeParams["replication"] = "database"
	conn, err := pgconn.ConnectConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect (replication): %w", err)
	}
	res, err := pglogrepl.CreateReplicationSlot(ctx, conn, slot, "pgoutput",
		pglogrepl.CreateReplicationSlotOptions{Temporary: true, SnapshotAction: "EXPORT_SNAPSHOT"})
	if err != nil {
		conn.Close(ctx)
		return nil, fmt.Errorf("create replication slot: %w", err)
	}
	lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint)
	if err != nil {
		conn.Close(ctx)
		return nil, fmt.Errorf("parse consistent point: %w", err)
	}
	return &Consumer{
		conn:        conn,
		slot:        slot,
		publication: publication,
		snapshot:    res.SnapshotName,
		consistent:  lsn,
	}, nil
}

// SnapshotName is the exported snapshot matching the slot's consistent point.
// It stays importable until Start is called.
func (c *Consumer) SnapshotName() string { return c.snapshot }

// ConsistentPoint is the LSN the stream will start from.
func (c *Consumer) ConsistentPoint() pglogrepl.LSN { return c.consistent }

// Start begins streaming. Changes are delivered in commit order on the
// returned channel. The error channel receives at most one error; the change
// channel is closed when streaming stops.
func (c *Consumer) Start(ctx context.Context) (<-chan Change, <-chan error) {
	ctx, c.cancel = context.WithCancel(ctx)
	c.done = make(chan struct{})
	changes := make(chan Change, 4096)
	errs := make(chan error, 1)
	go func() {
		defer close(c.done)
		defer close(changes)
		if err := c.run(ctx, changes); err != nil && ctx.Err() == nil {
			errs <- err
		}
	}()
	return changes, errs
}

// Close stops streaming, waits for the stream goroutine to exit, and closes
// the replication connection (dropping the temporary slot).
func (c *Consumer) Close(ctx context.Context) error {
	if c.cancel != nil {
		c.cancel()
		<-c.done
	}
	return c.conn.Close(ctx)
}

func (c *Consumer) run(ctx context.Context, out chan<- Change) error {
	opts := pglogrepl.StartReplicationOptions{PluginArgs: []string{
		"proto_version '1'",
		fmt.Sprintf("publication_names '%s'", c.publication),
	}}
	if err := pglogrepl.StartReplication(ctx, c.conn, c.slot, c.consistent, opts); err != nil {
		return fmt.Errorf("start replication: %w", err)
	}

	relations := map[uint32]*pglogrepl.RelationMessage{}
	var txLSN pglogrepl.LSN // commit LSN of the transaction being decoded
	written := c.consistent
	standbyDeadline := time.Now().Add(5 * time.Second)

	for {
		if !time.Now().Before(standbyDeadline) {
			err := pglogrepl.SendStandbyStatusUpdate(ctx, c.conn,
				pglogrepl.StandbyStatusUpdate{WALWritePosition: written})
			if err != nil {
				return fmt.Errorf("standby status update: %w", err)
			}
			standbyDeadline = time.Now().Add(5 * time.Second)
		}

		rcvCtx, cancel := context.WithDeadline(ctx, standbyDeadline)
		rawMsg, err := c.conn.ReceiveMessage(rcvCtx)
		cancel()
		if err != nil {
			if pgconn.Timeout(err) && ctx.Err() == nil {
				continue // wake up to send the standby update
			}
			return fmt.Errorf("receive message: %w", err)
		}

		msg, ok := rawMsg.(*pgproto3.CopyData)
		if !ok {
			continue
		}
		switch msg.Data[0] {
		case pglogrepl.PrimaryKeepaliveMessageByteID:
			pkm, err := pglogrepl.ParsePrimaryKeepaliveMessage(msg.Data[1:])
			if err != nil {
				return fmt.Errorf("parse keepalive: %w", err)
			}
			if pkm.ServerWALEnd > written {
				written = pkm.ServerWALEnd
			}
			if pkm.ReplyRequested {
				standbyDeadline = time.Time{} // force immediate reply
			}
		case pglogrepl.XLogDataByteID:
			xld, err := pglogrepl.ParseXLogData(msg.Data[1:])
			if err != nil {
				return fmt.Errorf("parse xlog data: %w", err)
			}
			if xld.WALStart > written {
				written = xld.WALStart
			}
			logical, err := pglogrepl.Parse(xld.WALData)
			if err != nil {
				return fmt.Errorf("parse pgoutput message: %w", err)
			}
			switch m := logical.(type) {
			case *pglogrepl.RelationMessage:
				relations[m.RelationID] = m
			case *pglogrepl.BeginMessage:
				txLSN = m.FinalLSN
			case *pglogrepl.InsertMessage:
				rel := relations[m.RelationID]
				if rel == nil {
					return fmt.Errorf("insert for unknown relation %d", m.RelationID)
				}
				ch := Change{Kind: Insert, Table: rel.RelationName, LSN: txLSN,
					New: tupleToRow(rel, m.Tuple, nil)}
				if err := send(ctx, out, ch); err != nil {
					return err
				}
			case *pglogrepl.UpdateMessage:
				rel := relations[m.RelationID]
				if rel == nil {
					return fmt.Errorf("update for unknown relation %d", m.RelationID)
				}
				old := tupleToRow(rel, m.OldTuple, nil)
				ch := Change{Kind: Update, Table: rel.RelationName, LSN: txLSN,
					Old: old, New: tupleToRow(rel, m.NewTuple, old)}
				if err := send(ctx, out, ch); err != nil {
					return err
				}
			case *pglogrepl.DeleteMessage:
				rel := relations[m.RelationID]
				if rel == nil {
					return fmt.Errorf("delete for unknown relation %d", m.RelationID)
				}
				ch := Change{Kind: Delete, Table: rel.RelationName, LSN: txLSN,
					Old: tupleToRow(rel, m.OldTuple, nil)}
				if err := send(ctx, out, ch); err != nil {
					return err
				}
			}
		}
	}
}

func send(ctx context.Context, out chan<- Change, ch Change) error {
	select {
	case out <- ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// tupleToRow decodes a pgoutput tuple into a Row. Unchanged TOAST columns
// ('u') are backfilled from prev (the old tuple of an update) when available.
func tupleToRow(rel *pglogrepl.RelationMessage, t *pglogrepl.TupleData, prev Row) Row {
	if t == nil {
		return nil
	}
	row := make(Row, len(t.Columns))
	for i, col := range t.Columns {
		if i >= len(rel.Columns) {
			break
		}
		name := rel.Columns[i].Name
		switch col.DataType {
		case pglogrepl.TupleDataTypeText:
			row[name] = string(col.Data)
		case pglogrepl.TupleDataTypeToast:
			if prev != nil {
				if v, ok := prev[name]; ok {
					row[name] = v
				}
			}
			// TupleDataTypeNull: leave absent
		}
	}
	return row
}
