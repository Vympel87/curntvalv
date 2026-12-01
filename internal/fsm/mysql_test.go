package fsm

import (
	"testing"

	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

const (
	myU1 = "3e11fa47-71ca-11e1-9e33-c80aa9429562"
	myU2 = "4ab5e5f0-71ca-11e1-9e33-c80aa9429562"
)

func myTx(n uint64, g string, first uint32, final bool, evs int) *pb.TxBatch {
	return &pb.TxBatch{CommitLsn: n, EndLsn: n, Gtid: g, FirstSeq: first, Final: final, Events: events(evs)}
}

func myPos(n uint64, set string) *pb.TxBatch {
	return &pb.TxBatch{CommitLsn: n, EndLsn: n, GtidSet: &set, Final: true}
}

func strp(s string) *string { return &s }

func TestMySQLBatchesAdvanceSource(t *testing.T) {
	f := New()
	// The first position: what the server had executed when ingest began.
	applyBatch(t, f, 1, myPos(1, myU1+":1-10"))
	if got := f.Source(); got.GTIDSet != myU1+":1-10" || got.CommitLSN != 1 || !got.MySQL {
		t.Fatalf("after the start position: %+v", got)
	}
	applyBatch(t, f, 2, myTx(2, myU1+":11", 0, true, 2))
	// A large transaction in two parts.
	applyBatch(t, f, 3, myTx(3, myU1+":13", 0, false, 3))
	if got := f.Source(); got.PartialLSN != 3 || got.PartialGTID != myU1+":13" || got.PartialNextSeq != 3 ||
		got.GTIDSet != myU1+":1-11" {
		t.Fatalf("after part 1: %+v", got)
	}
	applyBatch(t, f, 4, myTx(3, myU1+":13", 3, true, 1))
	want := SourceState{CommitLSN: 3, EndLSN: 3, MySQL: true, GTIDSet: myU1 + ":1-11:13"}
	if got := f.Source(); got != want {
		t.Fatalf("after part 2: %+v, want %+v", got, want)
	}
	// Transaction 12 had nothing captured: a position batch closes the gap.
	applyBatch(t, f, 5, myPos(4, myU1+":1-13,"+myU2+":1"))
	if got := f.Source(); got.GTIDSet != myU1+":1-13,"+myU2+":1" || got.CommitLSN != 4 || got.Anomalies != 0 {
		t.Fatalf("after position: %+v", got)
	}
	if f.LastChange() != 4 {
		t.Fatalf("last change %d, want 4", f.LastChange())
	}
}

func TestMySQLAnomaliesAreIgnored(t *testing.T) {
	f := New()
	applyBatch(t, f, 1, myPos(1, myU1+":1-10"))
	applyBatch(t, f, 2, myTx(2, myU1+":12", 0, false, 2)) // partial
	before := f.Source()

	bad := []*pb.TxBatch{
		myTx(3, myU1+":13", 0, true, 1),          // another tx while 12 is partial
		myTx(2, myU1+":12", 0, true, 1),          // replays part 1
		myTx(2, myU1+":12", 3, true, 1),          // skips an event
		myTx(2, myU1+":14", 2, true, 1),          // same counter, other gtid
		myPos(5, myU1+":1-20"),                   // position while partial
		myTx(2, "nonsense", 2, true, 1),          // bad gtid
		{CommitLsn: 2, FirstSeq: 2, Final: true}, // a Postgres batch
	}
	for i, tb := range bad {
		applyBatch(t, f, uint64(10+i), tb)
	}
	got := f.Source()
	if got.Anomalies != uint64(len(bad)) {
		t.Fatalf("anomalies %d, want %d", got.Anomalies, len(bad))
	}
	got.Anomalies = 0
	if got != before {
		t.Fatalf("state changed: %+v, was %+v", got, before)
	}

	applyBatch(t, f, 20, myTx(2, myU1+":12", 2, true, 0))
	n := f.Source().Anomalies
	bad = []*pb.TxBatch{
		myTx(3, myU1+":12", 0, true, 1), // stored already
		myTx(3, myU1+":5", 0, true, 1),  // in the start set
		myTx(2, myU1+":13", 0, true, 1), // counter not newer
		myPos(4, myU2+":1"),             // does not contain the stored set
		myPos(2, myU1+":1-20"),          // counter not newer
		{CommitLsn: 9, GtidSet: strp(myU1 + ":1-20"), Final: true, Events: events(1)},
		{CommitLsn: 9, GtidSet: strp(myU1 + ":1-20")}, // not final
	}
	for i, tb := range bad {
		applyBatch(t, f, uint64(30+i), tb)
	}
	if got := f.Source(); got.Anomalies != n+uint64(len(bad)) || got.GTIDSet != myU1+":1-10:12" {
		t.Fatalf("after second round: %+v", got)
	}
}

func TestMySQLEmptyStartPosition(t *testing.T) {
	// A server without transactions: the position is the empty set, and
	// still a MySQL position.
	f := New()
	applyBatch(t, f, 1, myPos(1, ""))
	if got := f.Source(); !got.MySQL || got.GTIDSet != "" || got.CommitLSN != 1 {
		t.Fatalf("%+v", got)
	}
	applyBatch(t, f, 2, &pb.TxBatch{CommitLsn: 5, EndLsn: 5, Final: true}) // Postgres
	applyBatch(t, f, 3, myTx(2, myU1+":1", 0, true, 1))
	if got := f.Source(); got.Anomalies != 1 || got.GTIDSet != myU1+":1" {
		t.Fatalf("%+v", got)
	}
	snap := mustSnapshot(t, f)
	g := New()
	if err := g.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if g.Source() != f.Source() {
		t.Fatalf("restored %+v, want %+v", g.Source(), f.Source())
	}
	h := New()
	applyBatch(t, h, 1, myPos(1, ""))
	if err := g.Restore(mustSnapshot(t, h)); err != nil || !g.Source().MySQL {
		t.Fatalf("empty set lost in the snapshot: %+v, %v", g.Source(), err)
	}
}

func TestPostgresPositionRejectsMySQL(t *testing.T) {
	f := New()
	applyBatch(t, f, 1, &pb.TxBatch{CommitLsn: 100, EndLsn: 108, Final: true, SystemId: 7, Timeline: 1})
	applyBatch(t, f, 2, myTx(200, myU1+":1", 0, true, 1))
	applyBatch(t, f, 3, myPos(300, myU1+":1-5"))
	if got := f.Source(); got.Anomalies != 2 || got.MySQL || got.CommitLSN != 100 {
		t.Fatalf("%+v", got)
	}
}

func TestSnapshotKeepsMySQLPosition(t *testing.T) {
	f := New()
	applyBatch(t, f, 1, myPos(1, myU1+":1-10"))
	applyBatch(t, f, 2, myTx(2, myU1+":11", 0, false, 2))
	snap := mustSnapshot(t, f)
	if snap[0] != 9 {
		t.Fatalf("snapshot version %d, want 9", snap[0])
	}
	g := New()
	if err := g.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if g.Source() != f.Source() {
		t.Fatalf("restored %+v, want %+v", g.Source(), f.Source())
	}
	// The restored set keeps working.
	applyBatch(t, g, 3, myTx(2, myU1+":11", 2, true, 1))
	applyBatch(t, g, 4, myTx(3, myU1+":11", 0, true, 1))
	if got := g.Source(); got.GTIDSet != myU1+":1-11" || got.Anomalies != 1 {
		t.Fatalf("after restore: %+v", got)
	}

	// Without a MySQL position the snapshot stays in the older version.
	h := New()
	applyBatch(t, h, 1, &pb.TxBatch{CommitLsn: 100, EndLsn: 108, Final: true})
	if v := mustSnapshot(t, h)[0]; v != 7 {
		t.Fatalf("Postgres snapshot version %d, want 7", v)
	}
}

func TestMySQLSourceReset(t *testing.T) {
	f := New()
	applyBatch(t, f, 1, myPos(1, myU1+":1-10"))
	applyBatch(t, f, 2, myTx(2, myU1+":12", 0, false, 2)) // partial
	set := myU1 + ":1-5," + myU2 + ":1-3"
	reset := &pb.TxBatch{CommitLsn: 3, EndLsn: 3, Final: true, GtidSet: &set, Events: []*pb.Event{{Op: pb.Op_OP_SOURCE_RESET,
		SourceReset: &pb.SourceReset{PreviousGtidSet: myU1 + ":1-10", GtidSet: set}}}}
	applyBatch(t, f, 3, reset)
	want := SourceState{MySQL: true, CommitLSN: 3, EndLSN: 3, GTIDSet: set}
	if got := f.Source(); got != want {
		t.Fatalf("after reset %+v, want %+v", got, want)
	}
	if f.LastChange() != 3 {
		t.Fatalf("last change %d", f.LastChange())
	}
	// Transactions the set lost are taken again.
	applyBatch(t, f, 4, myTx(4, myU1+":6", 0, true, 1))
	if got := f.Source(); got.Anomalies != 0 || got.GTIDSet != myU1+":1-6,"+myU2+":1-3" {
		t.Fatalf("after reset and a transaction: %+v", got)
	}
	bad := "nonsense"
	applyBatch(t, f, 5, &pb.TxBatch{CommitLsn: 5, Final: true, GtidSet: &bad, Events: reset.Events})
	if got := f.Source(); got.Anomalies != 1 {
		t.Fatalf("bad reset applied: %+v", got)
	}
}

func TestMariaDBBatches(t *testing.T) {
	f := New()
	applyBatch(t, f, 1, myPos(1, "0-1-10,1-2-5"))
	applyBatch(t, f, 2, myTx(2, "0-1-11", 0, true, 1))
	applyBatch(t, f, 3, myTx(3, "1-3-6", 0, false, 2)) // partial, another server in domain 1
	applyBatch(t, f, 4, myTx(3, "1-3-6", 2, true, 1))
	want := SourceState{MySQL: true, CommitLSN: 3, EndLSN: 3, GTIDSet: "0-1-11,1-3-6"}
	if got := f.Source(); got != want {
		t.Fatalf("%+v, want %+v", got, want)
	}
	bad := []*pb.TxBatch{
		myTx(4, "0-1-11", 0, true, 1),  // stored already
		myTx(4, "0-2-3", 0, true, 1),   // older in its domain
		myTx(4, myU1+":1", 0, true, 1), // a MySQL gtid
		myTx(4, "0-1", 0, true, 1),     // bad
		myPos(4, "0-1-20"),             // loses domain 1
		myPos(4, myU1+":1-9"),          // another flavor
	}
	for i, tb := range bad {
		applyBatch(t, f, uint64(10+i), tb)
	}
	if got := f.Source(); got.Anomalies != uint64(len(bad)) || got.GTIDSet != want.GTIDSet {
		t.Fatalf("after bad batches %+v", got)
	}
	applyBatch(t, f, 20, myPos(4, "0-1-20,1-3-6,2-1-1"))
	snap := mustSnapshot(t, f)
	g := New()
	if err := g.Restore(snap); err != nil {
		t.Fatal(err)
	}
	applyBatch(t, g, 21, myTx(5, "2-1-2", 0, true, 1))
	if got := g.Source(); got.GTIDSet != "0-1-20,1-3-6,2-1-2" || got.Anomalies != uint64(len(bad)) {
		t.Fatalf("after restore %+v", got)
	}
	// An empty start position takes either flavor.
	h := New()
	applyBatch(t, h, 1, myPos(1, ""))
	applyBatch(t, h, 2, myTx(2, "0-1-1", 0, true, 1))
	if got := h.Source(); got.GTIDSet != "0-1-1" || got.Anomalies != 0 {
		t.Fatalf("%+v", got)
	}
}
