package fsm

import (
	"testing"

	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
)

// testdata/v1.2 holds what 1.2 added to the formats (design D34, D38): log
// entries of a MariaDB source, whose positions are GTID lists, and a
// version 9 snapshot holding one. Written once with `make baseline`, never
// rewritten.
const fixtureDirV12 = "testdata/v1.2"

// mariaDBEntries mirror mysqlEntries with MariaDB GTIDs: a start position,
// a transaction, one split in two, a position past transactions of two
// domains, and a partial transaction last.
func mariaDBEntries() []*pb.TxBatch {
	sc := mysqlSchema()
	ins := func(id string) *pb.Event {
		return &pb.Event{SchemaId: sc.Id, Op: pb.Op_OP_INSERT, After: &pb.Row{Values: []*pb.Value{
			{Kind: pb.ValueKind_VALUE_KIND_TEXT, Data: []byte(id)}, {Kind: pb.ValueKind_VALUE_KIND_NULL}}}}
	}
	start, later := "0-1-10", "0-1-20,1-2-5"
	return []*pb.TxBatch{
		{CommitLsn: 1, EndLsn: 1, GtidSet: &start, Final: true},
		{CommitLsn: 2, EndLsn: 2, CommitTimeUs: 1_700_000_000_000_000, Gtid: "0-1-11", Final: true, Schemas: []*pb.Schema{sc},
			Events: []*pb.Event{ins("1")}},
		{CommitLsn: 3, EndLsn: 3, CommitTimeUs: 1_700_000_001_000_000, Gtid: "0-1-13", Events: []*pb.Event{ins("2"), ins("3")}},
		{CommitLsn: 3, EndLsn: 3, CommitTimeUs: 1_700_000_001_000_000, Gtid: "0-1-13", FirstSeq: 2, Final: true,
			Events: []*pb.Event{{SchemaId: sc.Id, Op: pb.Op_OP_TRUNCATE}}},
		{CommitLsn: 4, EndLsn: 4, GtidSet: &later, Final: true},
		{CommitLsn: 5, EndLsn: 5, CommitTimeUs: 1_700_000_002_000_000, Gtid: "1-2-6", Events: []*pb.Event{ins("4")}},
	}
}

func TestFormatFixturesMariaDB(t *testing.T) {
	testMySQLFixture(t, fixtureDirV12, "1.2", mariaDBEntries())
}
