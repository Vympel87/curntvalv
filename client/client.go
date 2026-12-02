// Package client streams row changes from a curntValv cluster into a Go
// program.
//
//	c, err := client.New([]string{"node1:7000", "node2:7000", "node3:7000"})
//	if err != nil { ... }
//	defer c.Close()
//	for ch, err := range c.Subscribe(ctx, client.Options{Tables: []string{"orders"}}) {
//		if err != nil { ... } // the stream cannot continue
//		fmt.Println(ch.Op, ch.Table, ch.After)
//	}
//
// Any node can serve a subscription. When a node fails, Subscribe continues
// on the next one from where it stopped, so changes can be delivered again
// around a failure; use Change.ID to drop copies. The position is kept by
// the program: to resume later, subscribe From the Index of the last change
// it has fully processed (that entry's changes arrive again). Or let the
// cluster keep it with a named subscription:
//
//	for ch, err := range c.Subscribe(ctx, client.Options{Name: "billing"}) { ... }
//
// The position of the changes the loop has moved past is stored about once
// a second and when the loop ends, so after a restart the subscription
// continues there (at least once: the change being processed may come
// again). Use one consumer per name.
//
// A cluster that uses TLS or a token needs WithTLS and WithToken.
package client

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Vympel87/curntvalv/internal/event"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/security"
)

var (
	// ErrCompacted means the requested start was removed by retention.
	// Subscribe again From 0 (the oldest retained change) or later.
	ErrCompacted = errors.New("client: start index was removed by log retention")
	// ErrInvalid means the server rejected the request, e.g. an empty table
	// name.
	ErrInvalid = errors.New("client: invalid request")
	// ErrUnauthenticated means the cluster wants a token (WithToken) or
	// the token is wrong.
	ErrUnauthenticated = errors.New("client: missing or wrong token")
	// ErrSubscriptionDeleted means the named subscription was deleted while
	// it was in use.
	ErrSubscriptionDeleted = errors.New("client: subscription was deleted")
)

// Op is the kind of a row change.
type Op string

// Operations.
const (
	OpInsert   Op = "insert"
	OpUpdate   Op = "update"
	OpDelete   Op = "delete"
	OpTruncate Op = "truncate"
	// OpBackfill is a row read from the table by a backfill (curntvalv
	// backfill start): the row as it was at the change's position, in After.
	// Treat it as an upsert; a later change of the row follows it.
	OpBackfill Op = "backfill"
	// OpSourceReset is not a row change: an operator moved the source
	// position after a Postgres failover check stopped ingest, so changes
	// between Reset.PreviousLSN and Reset.LSN may be missing or repeated.
	// It has no table and is sent whatever Options.Tables says.
	OpSourceReset Op = "source_reset"
	// OpSchema is not a row change: the table's definition changed, and the
	// changes that follow use Columns (design D31). Only with
	// Options.SchemaChanges.
	OpSchema Op = "schema"
)

// Column is a column of a table definition.
type Column struct {
	Name string `json:"name"`
	// Type is the Postgres type name for common types ("integer", "text",
	// "timestamp with time zone", ...), else empty; TypeOID is always set.
	Type         string `json:"type,omitempty"`
	TypeOID      uint32 `json:"type_oid"`
	TypeModifier int32  `json:"type_modifier"` // -1 without one; e.g. 24 for varchar(20)
	Key          bool   `json:"key,omitempty"` // part of the replica identity
	// SourceType is the column's MySQL type, e.g. "int unsigned"; the
	// other fields then describe the Postgres type its values are written
	// as (design D35).
	SourceType string `json:"source_type,omitempty"`
}

// Reset describes a source reset (OpSourceReset).
type Reset struct {
	PreviousLSN      string `json:"previous_lsn"`
	PreviousSystemID uint64 `json:"previous_system_id,string"` // Postgres system identifier, 0 if unknown
	PreviousTimeline uint32 `json:"previous_timeline"`
	LSN              string `json:"lsn"`
	SystemID         uint64 `json:"system_id,string"`
	Timeline         uint32 `json:"timeline"`
	Reason           string `json:"reason,omitempty"` // why ingest had stopped
	// MySQL source (design D37): the GTID sets before and after the reset.
	PreviousGTIDSet string `json:"previous_gtid_set,omitempty"`
	GTIDSet         string `json:"gtid_set,omitempty"`
}

// Change is one row change. Its JSON form is the one the CLI, the webhook
// sink and the dashboard use.
type Change struct {
	// ID identifies the change across redeliveries: "<commit LSN>:<seq>".
	ID string `json:"id"`
	// Index is the log index of the entry holding the change. One entry
	// can hold several changes.
	Index      uint64    `json:"index"`
	LSN        string    `json:"lsn"` // commit LSN of the transaction, as Postgres prints it
	Seq        uint32    `json:"seq"` // position of the change in its transaction
	Xid        uint32    `json:"xid"`
	CommitTime time.Time `json:"commit_time"`
	Table      string    `json:"table"` // "namespace.name"; "" for OpSourceReset
	Op         Op        `json:"op"`
	// Before and After map column names to values in Postgres text format
	// (base64 for binary values); a nil value is NULL. Before is set for
	// updates and deletes as far as the table's replica identity allows,
	// After for inserts and updates.
	Before map[string]*string `json:"before,omitempty"`
	After  map[string]*string `json:"after,omitempty"`
	// Unchanged lists large (TOAST) columns an update did not touch; they
	// are missing from After.
	Unchanged []string `json:"unchanged,omitempty"`
	// TxChanges is set with Options.Transactions: how many changes of this
	// transaction the stream sends (design D30). 0 means the change stands
	// alone.
	TxChanges uint32 `json:"tx_changes,omitempty"`
	// GTID is set for changes of a MySQL source (design D35): the
	// transaction's GTID, "uuid:number" (MariaDB "domain-server-seq"), or
	// for SQL Server (D39) the commit LSN, "0x" and 20 hex digits. LSN then
	// shows the number the cluster gave the transaction.
	GTID string `json:"gtid,omitempty"`
	// Columns is the new table definition, for OpSchema.
	Columns []Column `json:"columns,omitempty"`
	// Reset is set for OpSourceReset.
	Reset *Reset `json:"reset,omitempty"`
}

// Options select what Subscribe sends.
type Options struct {
	// From is the first log index to send; 0 means the oldest retained
	// change.
	From uint64
	// Tables limits the stream to these tables, as "name" (any namespace)
	// or "namespace.name". Empty means all tables.
	Tables []string
	// OnRetry, if set, is called when a stream to a node failed and
	// Subscribe tries again, from index next.
	OnRetry func(addr string, err error, next uint64)
	// Transactions asks for whole transactions (design D30): every change
	// gets TxChanges, and a resumed stream never starts inside a
	// transaction but sends it again from its start. Client.Transactions
	// sets it and yields one transaction at a time.
	Transactions bool
	// SchemaChanges adds a change with OpSchema before the first change of
	// a table under a definition new to the log: a column added, dropped,
	// renamed or retyped, a new key, the table seen for the first time
	// (design D31).
	SchemaChanges bool

	// Name makes this a named subscription (design D22): the cluster keeps
	// its position and Subscribe continues from there; From must be 0. A
	// new name creates the subscription. Lower case letters, digits, _ and
	// -.
	Name string
	// StartLatest makes a new named subscription start with the next
	// change instead of the oldest retained one.
	StartLatest bool
	// Drop makes a new named subscription not hold back log retention
	// (policy drop); by default the cluster keeps what it has not read, so
	// delete subscriptions that are no longer used.
	Drop bool
	// ManualCommit turns off storing the position automatically; call
	// Commit.
	ManualCommit bool
}

// Client connects to the nodes of one cluster. It is safe for concurrent
// use.
type Client struct {
	addrs []string
	tls   *tls.Config
	token string
}

// Option configures a Client.
type Option func(*Client)

// WithTLS connects with TLS. cfg.RootCAs should hold the cluster's CA
// (curntvalv server --tls-ca); nil RootCAs means the system roots.
func WithTLS(cfg *tls.Config) Option { return func(c *Client) { c.tls = cfg } }

// WithToken sends the cluster's token (curntvalv server --auth-token-file)
// with every call.
func WithToken(token string) Option { return func(c *Client) { c.token = token } }

// New returns a client for the nodes at addrs ("host:port", the nodes'
// --listen addresses; comma-separated entries are split). It does not
// connect yet.
func New(addrs []string, opts ...Option) (*Client, error) {
	c := &Client{}
	for _, a := range addrs {
		for _, s := range strings.Split(a, ",") {
			if s = strings.TrimSpace(s); s != "" {
				c.addrs = append(c.addrs, s)
			}
		}
	}
	if len(c.addrs) == 0 {
		return nil, errors.New("client: no node address")
	}
	for _, o := range opts {
		o(c)
	}
	return c, nil
}

// Close releases the client. Streams are closed when their loop ends.
func (c *Client) Close() error { return nil }

const (
	minBackoff = 500 * time.Millisecond
	maxBackoff = 5 * time.Second
)

// Subscribe returns the stored changes from opts.From on, then new changes
// as they are committed. The sequence ends when ctx is done, when the loop
// stops, or after an error that retrying cannot fix (ErrCompacted,
// ErrInvalid), which is yielded last. Failing nodes are retried, one after
// the other, until ctx is done.
func (c *Client) Subscribe(ctx context.Context, opts Options) iter.Seq2[Change, error] {
	return func(yield func(Change, error) bool) {
		next := opts.From
		var pos *position // named subscriptions only
		if opts.Name != "" {
			if opts.From != 0 {
				yield(Change{}, fmt.Errorf("%w: a named subscription continues from its stored position; leave From 0", ErrInvalid))
				return
			}
			var err error
			if pos, err = c.join(ctx, opts); err != nil {
				if ctx.Err() == nil {
					yield(Change{}, err)
				}
				return
			}
			next = pos.from()
			defer pos.final(c)
		}
		backoff := minBackoff
		for attempt := 0; ; attempt++ {
			addr := c.addrs[attempt%len(c.addrs)]
			received, restart := false, false
			var failed error
			stop, err := c.stream(ctx, addr, &pb.SubscribeRequest{FromIndex: next, Tables: opts.Tables, Transactions: opts.Transactions, SchemaChanges: opts.SchemaChanges},
				func(resp *pb.SubscribeResponse, schemas map[uint64]*pb.Schema) bool {
					received = true
					for _, ce := range resp.GetEvents() {
						if pos != nil && !opts.Transactions {
							// Everything before this change's entry is done.
							// (With transactions only next_index is a safe
							// place to continue from.)
							if restart, failed = pos.advance(ctx, c, ce.GetIndex()-1); restart || failed != nil {
								return false
							}
						}
						if !yield(convert(ce, schemas), nil) {
							return false
						}
					}
					next = resp.GetNextIndex()
					if pos != nil {
						if restart, failed = pos.advance(ctx, c, next-1); restart || failed != nil {
							return false
						}
					}
					return true
				})
			switch {
			case failed != nil:
				yield(Change{}, failed)
				return
			case restart:
				// Reset by an operator: continue from the new position.
				next = pos.from()
				attempt--
				continue
			case stop || ctx.Err() != nil:
				return
			}
			switch status.Code(err) {
			case codes.Unauthenticated:
				yield(Change{}, fmt.Errorf("%w: %s", ErrUnauthenticated, status.Convert(err).Message()))
				return
			case codes.OutOfRange:
				yield(Change{}, fmt.Errorf("%w: %s", ErrCompacted, status.Convert(err).Message()))
				return
			case codes.InvalidArgument:
				yield(Change{}, fmt.Errorf("%w: %s", ErrInvalid, status.Convert(err).Message()))
				return
			}
			if received {
				backoff = minBackoff
			}
			if opts.OnRetry != nil {
				opts.OnRetry(addr, err, next)
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(backoff):
			}
			// A full round over the nodes without progress backs off.
			if !received && attempt%len(c.addrs) == len(c.addrs)-1 {
				backoff = min(2*backoff, maxBackoff)
			}
		}
	}
}

// stream runs one Subscribe stream against addr and calls handle for every
// response, with all schemas received on the stream so far. stop is true
// when handle returned false.
func (c *Client) stream(ctx context.Context, addr string, req *pb.SubscribeRequest,
	handle func(*pb.SubscribeResponse, map[uint64]*pb.Schema) bool) (stop bool, err error) {
	conn, err := grpc.NewClient(addr, append(security.DialOptions(c.tls, c.token),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20)))...)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	s, err := pb.NewSubscribeServiceClient(conn).Subscribe(ctx, req)
	if err != nil {
		return false, err
	}
	schemas := map[uint64]*pb.Schema{}
	for {
		resp, err := s.Recv()
		if err != nil {
			return false, err
		}
		for id, sc := range resp.GetSchemas() {
			schemas[id] = sc
		}
		if !handle(resp, schemas) {
			return true, nil
		}
	}
}

func convert(ce *pb.ChangeEvent, schemas map[uint64]*pb.Schema) Change {
	j := event.Change{Index: ce.GetIndex(), CommitLSN: ce.GetCommitLsn(), Seq: ce.GetSeq(), Xid: ce.GetXid(),
		CommitTimeUs: ce.GetCommitTimeUs(), Event: ce.GetEvent(), Schema: schemas[ce.GetEvent().GetSchemaId()], GTID: ce.GetGtid()}.JSON()
	ch := Change{ID: j.ID, Index: j.Index, LSN: j.LSN, Seq: j.Seq, Xid: j.Xid,
		CommitTime: time.UnixMicro(ce.GetCommitTimeUs()).UTC(), Table: j.Table, Op: Op(j.Op),
		Before: row(j.Before), After: row(j.After), Unchanged: j.Unchanged, TxChanges: ce.GetTxChanges(), GTID: j.GTID}
	for _, col := range j.Columns {
		ch.Columns = append(ch.Columns, Column{Name: col.Name, Type: col.Type, TypeOID: col.TypeOID, TypeModifier: col.TypeModifier, Key: col.Key, SourceType: col.SourceType})
	}
	if r := j.Reset; r != nil {
		ch.Reset = &Reset{PreviousLSN: r.PreviousLSN, PreviousSystemID: r.PreviousSystemID, PreviousTimeline: r.PreviousTimeline,
			LSN: r.LSN, SystemID: r.SystemID, Timeline: r.Timeline, Reason: r.Reason,
			PreviousGTIDSet: r.PreviousGTIDSet, GTIDSet: r.GTIDSet}
	}
	return ch
}

func row(m map[string]any) map[string]*string {
	if m == nil {
		return nil
	}
	out := make(map[string]*string, len(m))
	for k, v := range m {
		if s, ok := v.(string); ok {
			out[k] = &s
		} else {
			out[k] = nil
		}
	}
	return out
}

// Transactions is Subscribe with Options.Transactions set, yielding one
// Postgres transaction at a time: all the changes of it the stream sends, in
// order (design D30). A change without TxChanges (a transaction too large for
// the cluster to hold, or one cut short by a Postgres failover) comes alone.
// After a reconnect a transaction can be yielded again, as changes can with
// Subscribe; it is never yielded in part. With ManualCommit, commit the Index
// of a transaction's last change once it is processed.
func (c *Client) Transactions(ctx context.Context, opts Options) iter.Seq2[[]Change, error] {
	opts.Transactions = true
	return groupTransactions(c.Subscribe(ctx, opts))
}

// groupTransactions turns a stream of changes with TxChanges into one of
// transactions.
func groupTransactions(changes iter.Seq2[Change, error]) iter.Seq2[[]Change, error] {
	return func(yield func([]Change, error) bool) {
		var tx []Change
		for ch, err := range changes {
			if err != nil {
				yield(nil, err)
				return
			}
			if ch.TxChanges == 0 {
				tx = nil // a part left by a broken stream is sent again whole
				if !yield([]Change{ch}, nil) {
					return
				}
				continue
			}
			if len(tx) > 0 && (tx[0].LSN != ch.LSN || slices.ContainsFunc(tx, func(t Change) bool { return t.ID == ch.ID })) {
				tx = nil // the stream resumed: this transaction starts again
			}
			tx = append(tx, ch)
			if len(tx) == int(ch.TxChanges) {
				done := tx
				tx = nil
				if !yield(done, nil) {
					return
				}
			}
		}
	}
}
