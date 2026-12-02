package fsm

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Vympel87/curntvalv/internal/compat"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/raft"
)

// testdata/v1.1 holds what 1.1 added to the formats (design D34, D35): log
// entries of a MySQL source (position batches, a split transaction) and a
// state machine snapshot of version 9 with a MySQL position. Written once
// with `make baseline`, never rewritten.
const fixtureDirV11 = "testdata/v1.1"

func mysqlSchema() *pb.Schema {
	s := &pb.Schema{Namespace: "shop", Name: "orders", ReplicaIdentity: 'f', Columns: []*pb.Column{
		{Name: "id", TypeOid: 20, TypeModifier: -1, Key: true, SourceType: "int unsigned"},
		{Name: "at", TypeOid: 1114, TypeModifier: -1, SourceType: "datetime(3)"}}}
	s.Id = SchemaID(s)
	return s
}

// mysqlEntries are the fixture's log entries: a start position (an empty
// set), a transaction, one split in two with a partial state in between,
// and a position past transactions without captured changes. The last
// batch leaves a partial transaction, so the snapshot has every field.
func mysqlEntries() []*pb.TxBatch {
	const u = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	sc := mysqlSchema()
	ins := func(id string) *pb.Event {
		return &pb.Event{SchemaId: sc.Id, Op: pb.Op_OP_INSERT, After: &pb.Row{Values: []*pb.Value{
			{Kind: pb.ValueKind_VALUE_KIND_TEXT, Data: []byte(id)}, {Kind: pb.ValueKind_VALUE_KIND_NULL}}}}
	}
	empty, later := "", u+":1-5"
	return []*pb.TxBatch{
		{CommitLsn: 1, EndLsn: 1, GtidSet: &empty, Final: true},
		{CommitLsn: 2, EndLsn: 2, CommitTimeUs: 1_700_000_000_000_001, Gtid: u + ":1", Final: true, Schemas: []*pb.Schema{sc},
			Events: []*pb.Event{ins("1")}},
		{CommitLsn: 3, EndLsn: 3, CommitTimeUs: 1_700_000_000_000_002, Gtid: u + ":3", Events: []*pb.Event{ins("2"), ins("3")}},
		{CommitLsn: 3, EndLsn: 3, CommitTimeUs: 1_700_000_000_000_002, Gtid: u + ":3", FirstSeq: 2, Final: true,
			Events: []*pb.Event{{SchemaId: sc.Id, Op: pb.Op_OP_TRUNCATE}}},
		{CommitLsn: 4, EndLsn: 4, GtidSet: &later, Final: true},
		{CommitLsn: 5, EndLsn: 5, CommitTimeUs: 1_700_000_000_000_003, Gtid: u + ":6", Events: []*pb.Event{ins("4")}},
	}
}

// describeMySQL adds the MySQL position and schema to describe.
func describeMySQL(f *FSM) []string {
	out := describe(f)
	src := f.Source()
	out = append(out, fmt.Sprintf("mysql %v set=%s partial_gtid=%s", src.MySQL, src.GTIDSet, src.PartialGTID))
	if got, ok := f.TableSchema("shop", "orders"); ok {
		var cols []string
		for _, c := range got.GetColumns() {
			cols = append(cols, fmt.Sprintf("%s:%d:%v:%s", c.GetName(), c.GetTypeOid(), c.GetKey(), c.GetSourceType()))
		}
		out = append(out, fmt.Sprintf("schema %d %s.%s identity=%c %s", got.GetId(), got.GetNamespace(), got.GetName(),
			got.GetReplicaIdentity(), strings.Join(cols, ",")))
	}
	return out
}

func writeMySQLFixture(t *testing.T, dir string, entries []*pb.TxBatch) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	f := New()
	var log []byte
	for i, tb := range entries {
		data, err := EncodeTxBatch(tb)
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Apply(raft.Entry{Index: uint64(i + 1), Term: 1, Type: raft.EntryNormal, Data: data}); err != nil {
			t.Fatal(err)
		}
		log = binary.AppendUvarint(log, uint64(len(data)))
		log = append(log, data...)
	}
	snap, err := f.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	if snap[0] != 9 {
		t.Fatalf("snapshot version %d, want 9", snap[0])
	}
	files := map[string][]byte{
		"mysql-entries.bin":   log,
		"fsm-snapshot-v9.bin": snap,
		"expect.txt":          []byte(strings.Join(describeMySQL(f), "\n") + "\n"),
	}
	for name, b := range files {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

func checkExpectMySQL(t *testing.T, dir, release, what string, got []string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dir, "expect.txt"))
	if err != nil {
		t.Fatal(err)
	}
	want := strings.Split(strings.TrimSpace(string(data)), "\n")
	if gone, _ := compat.Diff(want, got); len(gone) > 0 {
		t.Errorf("%s: state differs from what %s recorded (design D34):\n  missing %s\n  got %s",
			what, release, strings.Join(gone, "\n  missing "), strings.Join(got, "\n  got "))
	}
}

func TestFormatFixturesMySQL(t *testing.T) {
	testMySQLFixture(t, fixtureDirV11, "1.1", mysqlEntries())
}

// testMySQLFixture writes the fixture in dir once and then checks that its
// log replays, and its snapshot restores, to the recorded state.
func testMySQLFixture(t *testing.T, dir, release string, entries []*pb.TxBatch) {
	if _, err := os.Stat(filepath.Join(dir, "expect.txt")); os.IsNotExist(err) {
		if !compat.Updating() {
			t.Fatalf("%s is missing; write it once with `make baseline`", dir)
		}
		writeMySQLFixture(t, dir, entries)
	}
	t.Run("log", func(t *testing.T) {
		b, err := os.ReadFile(filepath.Join(dir, "mysql-entries.bin"))
		if err != nil {
			t.Fatal(err)
		}
		f := New()
		for i := uint64(1); len(b) > 0; i++ {
			n, k := binary.Uvarint(b)
			if k <= 0 || n > uint64(len(b)-k) {
				t.Fatal("truncated entries")
			}
			if err := f.Apply(raft.Entry{Index: i, Term: 1, Type: raft.EntryNormal, Data: b[k : k+int(n)]}); err != nil {
				t.Fatalf("entry %d: %v", i, err)
			}
			b = b[k+int(n):]
		}
		checkExpectMySQL(t, dir, release, "log replayed", describeMySQL(f))
	})
	t.Run("snapshot v9", func(t *testing.T) {
		b, err := os.ReadFile(filepath.Join(dir, "fsm-snapshot-v9.bin"))
		if err != nil {
			t.Fatal(err)
		}
		f := New()
		if err := f.Restore(b); err != nil {
			t.Fatal(err)
		}
		checkExpectMySQL(t, dir, release, "snapshot restored", describeMySQL(f))
	})
}
