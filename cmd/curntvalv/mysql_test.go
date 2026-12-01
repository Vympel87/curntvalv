package main

import (
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/client"

	"github.com/Vympel87/curntvalv/internal/event"
	"github.com/Vympel87/curntvalv/internal/gtid"
)

// myFixture is a database of its own on the test MySQL server
// (CURNTVALV_TEST_MYSQL_URL), dropped when the test ends.
type myFixture struct {
	t       *testing.T
	url     string // with the database
	db      string
	c       *client.Conn
	cfg     *url.URL
	mariaDB bool
}

// kind is how status names the source.
func (f *myFixture) kind() string {
	if f.mariaDB {
		return "mariadb"
	}
	return "mysql"
}

// recursion lets a recursive query generate many rows.
func (f *myFixture) recursion() string {
	if f.mariaDB {
		return "SET SESSION max_recursive_iterations = 1000000"
	}
	return "SET SESSION cte_max_recursion_depth = 1000000"
}

func newMyFixture(t *testing.T) *myFixture {
	t.Helper()
	raw := os.Getenv("CURNTVALV_TEST_MYSQL_URL")
	if raw == "" {
		t.Skip("CURNTVALV_TEST_MYSQL_URL not set; run `make test-mysql`")
	}
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	pw, _ := u.User.Password()
	c, err := client.Connect(u.Host, u.User.Username(), pw, "")
	if err != nil {
		t.Fatal(err)
	}
	f := &myFixture{t: t, c: c, cfg: u, db: fmt.Sprintf("e2e_%d", time.Now().UnixNano()%1_000_000_000)}
	f.exec("CREATE DATABASE " + f.db)
	f.exec("CREATE TABLE " + f.db + ".rows_t (id int PRIMARY KEY)")
	if r, err := c.Execute("SELECT @@version"); err == nil {
		v, _ := r.GetString(0, 0)
		f.mariaDB = strings.Contains(strings.ToLower(v), "mariadb")
	}
	u2 := *u
	u2.Path = "/" + f.db
	f.url = u2.String()
	t.Cleanup(func() {
		c.Execute("DROP DATABASE IF EXISTS " + f.db)
		c.Close()
	})
	return f
}

func (f *myFixture) exec(sql string) {
	f.t.Helper()
	r, err := f.c.Execute(sql)
	if err != nil {
		f.t.Fatalf("%s: %v", sql, err)
	}
	r.Close()
}

// args give every test its own server_id, so tests running at once do not
// fence each other off.
func (f *myFixture) args() []string {
	return []string{"--mysql-server-id", fmt.Sprint(2_000_000 + time.Now().UnixNano()%1_000_000)}
}

func (f *myFixture) env() []string { return []string{"CURNTVALV_MYSQL_URL=" + f.url} }

// TestEndToEndMySQLNoLossNoDuplicates is TestEndToEndPostgresNoLossNoDuplicates
// for the MySQL source (design D35): numbered rows in transactions of
// varying size while the leader is killed three times; the log, a webhook
// and a subscriber must each have every row exactly once (after
// de-duplication by id), in commit order.
func TestEndToEndMySQLNoLossNoDuplicates(t *testing.T) {
	f := newMyFixture(t)
	table := f.db + ".rows_t"
	hook := newHookReceiver(t)
	args := append(f.args(), "--snapshot-entries", "50", "--sink", "name=hook,type=webhook,url="+hook.url+",table="+table)
	c := newE2EWith(t, f.env(), args...)
	sub := c.subscribe("--table", table)
	// The first session stores where capture starts; rows after it count.
	waitE2E(t, "ingest", 30*time.Second, func() bool { return c.logCount("ingest started") >= 1 })

	const rows = 3000
	writer := make(chan error, 1)
	go func() {
		pw, _ := f.cfg.User.Password()
		w, err := client.Connect(f.cfg.Host, f.cfg.User.Username(), pw, f.db)
		if err != nil {
			writer <- err
			return
		}
		defer w.Close()
		for next, size := 1, 1; next <= rows; next += size {
			size = 1 + next%37 // 1..37 rows per transaction
			last := min(next+size-1, rows)
			q := fmt.Sprintf("INSERT INTO rows_t WITH RECURSIVE g(n) AS (SELECT %d UNION ALL SELECT n + 1 FROM g WHERE n < %d) SELECT n FROM g", next, last)
			if _, err := w.Execute(q); err != nil {
				writer <- err
				return
			}
			size = last - next + 1
			time.Sleep(2 * time.Millisecond)
		}
		writer <- nil
	}()

	for range 3 {
		time.Sleep(700 * time.Millisecond)
		l := c.leader()
		c.kill(l)
		time.Sleep(500 * time.Millisecond)
		c.start(l)
	}
	if err := <-writer; err != nil {
		t.Fatal(err)
	}

	var events []event.JSON
	waitE2E(t, "all rows in the log", 60*time.Second, func() bool {
		events = c.readLog()
		return len(events) >= rows
	})
	time.Sleep(time.Second) // anything extra (a duplicate) would show up now
	events = c.readLog()
	seen := map[string]int{}
	gtids := map[string]string{} // gtid -> lsn
	lastLSN := ""
	var lastIdx uint64
	for _, e := range events {
		id, _ := e.After["id"].(string)
		seen[id]++
		if !gtid.ValidGTID(e.GTID) {
			t.Fatalf("event without a GTID: %+v", e)
		}
		if l, ok := gtids[e.GTID]; ok && l != e.LSN {
			t.Fatalf("transaction %s stored at %s and %s", e.GTID, l, e.LSN)
		}
		gtids[e.GTID] = e.LSN
		if e.Index < lastIdx || (e.LSN != lastLSN && lsnLess(e.LSN, lastLSN)) {
			t.Fatalf("transactions out of order at index %d (%s after %s)", e.Index, e.LSN, lastLSN)
		}
		lastIdx, lastLSN = e.Index, e.LSN
	}
	for i := 1; i <= rows; i++ {
		if seen[fmt.Sprint(i)] != 1 {
			t.Fatalf("row %d stored %d times", i, seen[fmt.Sprint(i)])
		}
	}
	if len(events) != rows {
		t.Fatalf("%d events for %d rows", len(events), rows)
	}
	checkConsumer := func(name string, get func() (ids map[string]string, deliveries int)) {
		t.Helper()
		var ids map[string]string
		waitE2E(t, name+" to have every row", 60*time.Second, func() bool {
			ids, _ = get()
			return len(ids) >= rows
		})
		rowsSeen := map[string]bool{}
		for _, row := range ids {
			rowsSeen[row] = true
		}
		if len(ids) != rows || len(rowsSeen) != rows {
			t.Fatalf("%s: %d event ids for %d distinct rows; want %d", name, len(ids), len(rowsSeen), rows)
		}
	}
	checkConsumer("webhook", hook.ids)
	checkConsumer("subscriber", sub.ids)

	status := c.mustCLI("status")
	if !strings.Contains(status, "SOURCE "+f.kind()+": running") {
		t.Fatalf("status:\n%s", status)
	}
	if n := c.logCount("ingest started"); n < 4 {
		t.Fatalf("ingest started %d times; expected a takeover after every kill", n)
	}
	t.Logf("ingest sessions: %d", c.logCount("ingest started"))
}

// TestEndToEndMySQLClickHouseMirror: a typed mirror table follows a MySQL
// table (design D35): unsigned, decimal, datetime and JSON columns get
// ClickHouse types from their Postgres counterparts, and inserts, updates,
// deletes, key changes and a leader kill leave it equal to the table.
func TestEndToEndMySQLClickHouseMirror(t *testing.T) {
	chURL := os.Getenv("CURNTVALV_TEST_CH_URL")
	if chURL == "" {
		t.Skip("CURNTVALV_TEST_CH_URL not set; run `make test-ext`")
	}
	f := newMyFixture(t)
	f.exec("CREATE TABLE " + f.db + ".items (id int unsigned PRIMARY KEY, price decimal(10,2), at datetime(3), doc json, name varchar(20))")
	u, _ := url.Parse(chURL)
	base := u.String()
	prefix := f.db + "_"
	c := newE2EWith(t, f.env(), append(f.args(),
		"--sink", "name=mirror,type=clickhouse,url="+chURL+",mode=mirror,table="+f.db+".items,into="+prefix+"{table}")...)
	mirror := "default.`" + prefix + "items`"
	t.Cleanup(func() { chQuery(t, base, "DROP TABLE IF EXISTS "+mirror) })
	waitE2E(t, "ingest", 30*time.Second, func() bool { return c.logCount("ingest started") >= 1 })

	items := f.db + ".items"
	f.exec("INSERT INTO " + items + " WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < 50) " +
		"SELECT n, n * 1.25, '2026-11-30 10:00:00.125', JSON_OBJECT('n', n), concat('item', n) FROM g")
	f.exec("INSERT INTO " + items + " VALUES (4294967295, NULL, NULL, NULL, 'max')")
	c.kill(c.leader())
	f.exec("UPDATE " + items + " SET price = 99.99, name = 'changed' WHERE id % 10 = 3")
	f.exec("DELETE FROM " + items + " WHERE id % 9 = 0")
	f.exec("UPDATE " + items + " SET id = id + 1000 WHERE id BETWEEN 20 AND 22")

	want := []string{}
	r, err := f.c.Execute("SELECT id, coalesce(cast(price AS char), '\\\\N'), coalesce(date_format(at, '%Y-%m-%d %H:%i:%s.%f'), '\\\\N'), " +
		"coalesce(JSON_EXTRACT(doc, '$.n'), '\\\\N'), name FROM " + items)
	if err != nil {
		t.Fatal(err)
	}
	for i := range r.RowNumber() {
		var cols []string
		for j := range 5 {
			s, _ := r.GetString(i, j)
			cols = append(cols, s)
		}
		want = append(want, strings.Join(cols, "\t"))
	}
	r.Close()
	sort.Strings(want)
	q := "SELECT id, ifNull(toDecimalString(price, 2), '\\\\N'), ifNull(toString(at), '\\\\N'), " +
		"ifNull(JSONExtractRaw(doc, 'n'), '\\\\N'), name FROM " + mirror + " FINAL FORMAT TSVRaw"
	var got []string
	deadline := time.Now().Add(90 * time.Second)
	for {
		if chQuery(t, base, "EXISTS TABLE "+mirror) == "1" {
			got = strings.Split(chQuery(t, base, q), "\n")
			sort.Strings(got)
			if fmt.Sprint(got) == fmt.Sprint(want) {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("mirror differs from the table:\n%s", diffLines(want, got))
		}
		time.Sleep(500 * time.Millisecond)
	}
	types := chQuery(t, base, "SELECT groupArray(type) FROM (SELECT type FROM system.columns WHERE database = 'default' AND table = '"+
		prefix+"items' AND name IN ('id', 'price', 'at') ORDER BY position)")
	if !strings.Contains(types, "Int64") || !strings.Contains(types, "Decimal(10, 2)") || !strings.Contains(types, "DateTime64(6") {
		t.Fatalf("mirror column types %s", types)
	}
}

// TestEndToEndMySQLBackfill: rows that existed before the cluster reach a
// subscriber through `curntvalv backfill start` (design D36), each exactly
// once, also when the leader is killed halfway.
func TestEndToEndMySQLBackfill(t *testing.T) {
	f := newMyFixture(t)
	const before = 40_000
	f.exec(f.recursion())
	f.exec(fmt.Sprintf("INSERT INTO %s.rows_t WITH RECURSIVE g(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM g WHERE n < %d) SELECT n FROM g", f.db, before))
	table := f.db + ".rows_t"
	c := newE2EWith(t, f.env(), f.args()...)
	sub := c.subscribe("--table", table)
	waitE2E(t, "ingest", 30*time.Second, func() bool { return c.logCount("ingest started") >= 1 })

	if _, err := c.cli("backfill", "start", f.db+".nope"); err == nil || !strings.Contains(err.Error(), "no such table") {
		t.Fatalf("unknown table: %v", err)
	}
	out := c.mustCLI("backfill", "start", "rows_t") // in the URL's database
	if !strings.Contains(out, "backfill started") || !strings.Contains(out, table) {
		t.Fatalf("start output: %s", out)
	}
	waitE2E(t, "backfill progress", 30*time.Second, func() bool { _, n := c.backfillStatus(table); return n >= 2000 })
	if state, n := c.backfillStatus(table); state != "running" {
		t.Fatalf("backfill %s with %d rows before the kill; make the table larger", state, n)
	}
	c.kill(c.leader())
	f.exec(fmt.Sprintf("INSERT INTO %s VALUES (%d)", table, before+1))
	waitE2E(t, "backfill done", 90*time.Second, func() bool { s, _ := c.backfillStatus(table); return s == "done" })
	_, stored := c.backfillStatus(table)
	if stored < before || stored > before+1 {
		t.Fatalf("backfill stored %d rows, want %d or %d", stored, before, before+1)
	}
	waitE2E(t, "subscriber has the backfill", 60*time.Second, func() bool {
		return strings.Count(sub.out.String(), `"op":"backfill"`) >= stored
	})
	seen := map[int]bool{}
	for _, m := range backfillRowRe.FindAllStringSubmatch(sub.out.String(), -1) {
		id, _ := strconv.Atoi(m[1])
		if seen[id] {
			t.Fatalf("row %d backfilled twice", id)
		}
		seen[id] = true
	}
	for id := 1; id <= before; id++ {
		if !seen[id] {
			t.Fatalf("row %d not backfilled", id)
		}
	}
}
