package fsm

import (
	"testing"

	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// testdata/v1.3 holds what 1.3 added to the formats (design D34, D39,
// D41): log entries of a SQL Server source, whose positions are LSNs, and
// a version 9 snapshot holding one. Written once with `make baseline`,
// never rewritten.
const fixtureDirV13 = "testdata/v1.3"

// mssqlEntries mirror mysqlEntries with SQL Server LSNs: a start position,
// a transaction, one split in two, a position-only batch, a source reset
// to the zero LSN, a transaction after it, and a partial transaction last.
func mssqlEntries() []*pb.TxBatch {
	sc := mysqlSchema()
	ins := func(id string) *pb.Event {
		return &pb.Event{SchemaId: sc.Id, Op: pb.Op_OP_INSERT, After: &pb.Row{Values: []*pb.Value{
			{Kind: pb.ValueKind_VALUE_KIND_TEXT, Data: []byte(id)}, {Kind: pb.ValueKind_VALUE_KIND_NULL}}}}
	}
	start, later, zero := "0x0000002B000004200001", "0x0000002B000009000003", "0x00000000000000000000"
	reset := &pb.SourceReset{PreviousLsn: 5, Lsn: 6, Reason: "test", PreviousGtidSet: later, GtidSet: zero}
	return []*pb.TxBatch{
		{CommitLsn: 1, EndLsn: 1, GtidSet: &start, Final: true},
		{CommitLsn: 2, EndLsn: 2, CommitTimeUs: 1_700_000_000_000_000, Gtid: "0x0000002B000005000003", Final: true, Schemas: []*pb.Schema{sc},
			Events: []*pb.Event{ins("1")}},
		{CommitLsn: 3, EndLsn: 3, CommitTimeUs: 1_700_000_001_000_000, Gtid: "0x0000002B000006000003", Events: []*pb.Event{ins("2"), ins("3")}},
		{CommitLsn: 3, EndLsn: 3, CommitTimeUs: 1_700_000_001_000_000, Gtid: "0x0000002B000006000003", FirstSeq: 2, Final: true,
			Events: []*pb.Event{ins("4")}},
		{CommitLsn: 5, EndLsn: 5, GtidSet: &later, Final: true},
		{CommitLsn: 6, EndLsn: 6, CommitTimeUs: 1_700_000_002_000_000, GtidSet: &zero, Final: true,
			Events: []*pb.Event{{Op: pb.Op_OP_SOURCE_RESET, SourceReset: reset}}},
		{CommitLsn: 7, EndLsn: 7, CommitTimeUs: 1_700_000_003_000_000, Gtid: "0x0000002C000001000002", Final: true, Events: []*pb.Event{ins("5")}},
		{CommitLsn: 8, EndLsn: 8, CommitTimeUs: 1_700_000_004_000_000, Gtid: "0x0000002C000002000002", Events: []*pb.Event{ins("6")}},
	}
}

func TestFormatFixturesMSSQL(t *testing.T) {
	testMySQLFixture(t, fixtureDirV13, "1.3", mssqlEntries())
}
