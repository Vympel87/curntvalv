package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/Vympel87/curntvalv/client"
	"github.com/Vympel87/curntvalv/internal/event"
	pb "github.com/Vympel87/curntvalv/internal/pb/curntvalv/v1"
	"github.com/Vympel87/curntvalv/internal/security"
)

const defaultAddrs = "127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003"

// clientFlags are shared by the client commands.
type clientFlags struct {
	addrs   []string
	timeout time.Duration
	conn    connFlags
}

// connFlags are the TLS and token settings of a client command.
type connFlags struct {
	caFile, tokenFile *string
	tls               *tls.Config
	token             string
	dial              []grpc.DialOption
}

// addConnFlags adds --tls-ca and --token-file to fs; load reads the files
// after fs.Parse.
func addConnFlags(fs *flag.FlagSet) *connFlags {
	return &connFlags{
		caFile:    fs.String("tls-ca", os.Getenv("CURNTVALV_TLS_CA"), "connect with TLS, trusting this CA certificate (env CURNTVALV_TLS_CA)"),
		tokenFile: fs.String("token-file", "", "file with the cluster's token (or env CURNTVALV_TOKEN)"),
	}
}

func (c *connFlags) load() error {
	if *c.caFile != "" {
		cfg, err := security.ClientTLS(*c.caFile, "", "")
		if err != nil {
			return usageErr("--tls-ca: %v", err)
		}
		c.tls = cfg
	}
	c.token = os.Getenv("CURNTVALV_TOKEN")
	if *c.tokenFile != "" {
		tok, err := security.ReadToken(*c.tokenFile)
		if err != nil {
			return usageErr("--token-file: %v", err)
		}
		c.token = tok
	}
	c.dial = security.DialOptions(c.tls, c.token)
	return nil
}

// clientOptions are the client package options for c.
func (c *connFlags) clientOptions() []client.Option {
	var opts []client.Option
	if c.tls != nil {
		opts = append(opts, client.WithTLS(c.tls))
	}
	if c.token != "" {
		opts = append(opts, client.WithToken(c.token))
	}
	return opts
}

// parseClientFlags parses the shared client flags; extra adds a command's
// own flags.
func parseClientFlags(name string, args []string, stderr io.Writer, extra ...func(*flag.FlagSet)) (clientFlags, []string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	for _, f := range extra {
		f(fs)
	}
	def := os.Getenv("CURNTVALV_ADDR")
	if def == "" {
		def = defaultAddrs
	}
	addr := fs.String("addr", def, "node addresses, comma separated (env CURNTVALV_ADDR)")
	timeout := fs.Duration("timeout", 5*time.Second, "overall timeout")
	conn := addConnFlags(fs)
	// Allow flags after positional arguments: "kv get KEY --addr x".
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return clientFlags{}, nil, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	var addrs []string
	for _, a := range strings.Split(*addr, ",") {
		if a = strings.TrimSpace(a); a != "" {
			addrs = append(addrs, a)
		}
	}
	if len(addrs) == 0 {
		return clientFlags{}, nil, usageErr("--addr is empty")
	}
	if err := conn.load(); err != nil {
		return clientFlags{}, nil, err
	}
	return clientFlags{addrs: addrs, timeout: *timeout, conn: *conn}, pos, nil
}

func dial(opts []grpc.DialOption, addr string) (*grpc.ClientConn, pb.AdminServiceClient, error) {
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, nil, err
	}
	return conn, pb.NewAdminServiceClient(conn), nil
}

func statusCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cf, pos, err := parseClientFlags("status", args, stderr)
	if err != nil {
		return err
	}
	if len(pos) > 0 {
		return usageErr("status takes no arguments")
	}
	ctx, cancel := context.WithTimeout(ctx, cf.timeout)
	defer cancel()

	w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ADDR\tID\tSTATE\tTERM\tLEADER\tFIRST\tLAST\tCOMMIT\tAPPLIED\tSNAPSHOT")
	reachable := 0
	var leader *pb.StatusResponse
	for _, addr := range cf.addrs {
		st, err := nodeStatus(ctx, cf.conn.dial, addr)
		if err != nil {
			fmt.Fprintf(w, "%s\t-\tunreachable\t-\t-\t-\t-\t-\t-\t-\n", addr)
			continue
		}
		reachable++
		if st.GetState() == "leader" {
			leader = st
		}
		fmt.Fprintf(w, "%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n", addr, st.GetId(), st.GetState(), st.GetTerm(),
			st.GetLeader(), st.GetFirstIndex(), st.GetLastIndex(), st.GetCommitIndex(), st.GetLastApplied(), st.GetSnapshotIndex())
	}
	w.Flush()
	if reachable == 0 {
		return errors.New("no node reachable")
	}
	if leader != nil {
		if leader.GetConfigIndex() != 0 || len(leader.GetMembers()) != reachable {
			fmt.Fprintln(stdout)
			printMembers(stdout, leader)
		}
		printPipeline(stdout, leader)
	}
	return nil
}

// printPipeline prints the source and sinks as the leader (which runs them)
// sees them. It is separated from the node table by an empty line.
func printPipeline(out io.Writer, st *pb.StatusResponse) {
	if st.GetSourceState() == "" && len(st.GetSinks()) == 0 && st.GetRetention() == nil && len(st.GetBackfills()) == 0 &&
		len(st.GetSubscriptions()) == 0 {
		return
	}
	fmt.Fprintln(out)
	if r := st.GetRetention(); r != nil {
		fmt.Fprintf(out, "RETENTION %s; log %s", retentionLimits(r), formatBytes(r.GetLogBytes()))
		switch {
		case r.GetBlockedBy() != "":
			by := r.GetBlockedBy()
			if !strings.HasPrefix(by, "subscription ") {
				by = "sink " + by
			}
			fmt.Fprintf(out, "; removable up to entry %d (held back by %s)", r.GetCompactLimit(), by)
		case r.GetCompactLimit() > 0:
			fmt.Fprintf(out, "; removable up to entry %d", r.GetCompactLimit())
		}
		fmt.Fprintln(out)
	}
	if st.GetSourceState() != "" {
		kind := st.GetSourceKind()
		if kind == "" {
			kind = "postgres" // a node before 1.1
		}
		fmt.Fprintf(out, "SOURCE %s: %s", kind, st.GetSourceState())
		if st.GetSourceError() != "" {
			fmt.Fprintf(out, " (%s)", st.GetSourceError())
		}
		fmt.Fprintln(out)
	}
	printBackfills(out, st)
	if len(st.GetSubscriptions()) > 0 {
		printSubscriptions(out, st)
	}
	if len(st.GetSinks()) == 0 {
		return
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SINK\tTYPE\tPOLICY\tSTATE\tOFFSET\tLAG\tDELIVERED\tSKIPPED\tERROR")
	for _, s := range st.GetSinks() {
		e := s.GetLastError()
		if e == "" {
			e = "-"
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%d\t%d\t%d\t%d\t%s\n", s.GetName(), s.GetType(), s.GetPolicy(), s.GetState(),
			s.GetOffset(), s.GetLag(), s.GetDelivered(), s.GetSkipped(), e)
	}
	w.Flush()
}

// printBackfills lists the backfills (design D17); the oldest pending one
// is the one running.
func printBackfills(out io.Writer, st *pb.StatusResponse) {
	if len(st.GetBackfills()) == 0 {
		return
	}
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "BACKFILL\tSTATE\tROWS\tLAST KEY\tSTARTED\tERROR")
	running := false
	for _, bf := range st.GetBackfills() {
		state := backfillState(bf.GetState())
		if state == "pending" && !running {
			state, running = "running", true
		}
		key := make([]string, len(bf.GetLastKey()))
		for i, k := range bf.GetLastKey() {
			key[i] = string(k)
		}
		last := strings.Join(key, ",")
		if last == "" {
			last = "-"
		}
		e := bf.GetError()
		if e == "" {
			e = "-"
		}
		fmt.Fprintf(w, "%s\t%s\t%d\t%s\t%d\t%s\n", bf.GetTable(), state, bf.GetRows(), last, bf.GetId(), e)
	}
	w.Flush()
}

// backfillState is a backfill's state in lower case: pending, done,
// cancelled or failed.
func backfillState(s pb.BackfillState) string {
	return strings.ToLower(strings.TrimPrefix(s.String(), "BACKFILL_STATE_"))
}

func retentionLimits(r *pb.RetentionStatus) string {
	var parts []string
	if a := r.GetMaxAgeSeconds(); a > 0 {
		parts = append(parts, "max age "+(time.Duration(a)*time.Second).String())
	}
	if b := r.GetMaxBytes(); b > 0 {
		parts = append(parts, "max size "+formatBytes(b))
	}
	if len(parts) == 0 {
		return "keep everything"
	}
	return strings.Join(parts, ", ")
}

func formatBytes(n int64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := int64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// sinkCmd runs "sink reset NAME --to earliest|latest|INDEX".
func sinkCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const want = "want: sink reset NAME --to earliest|latest|INDEX | sink skipped NAME"
	var to string
	cf, pos, err := parseClientFlags("sink", args, stderr, func(fs *flag.FlagSet) {
		fs.StringVar(&to, "to", "", "new position: earliest (replay everything retained), latest (skip to now) "+
			"or a log index (the last entry counted as delivered)")
	})
	if err != nil {
		return err
	}
	if len(pos) == 2 && pos[0] == "skipped" {
		ctx, cancel := context.WithTimeout(ctx, cf.timeout)
		defer cancel()
		return onLeader(ctx, cf, func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.SinkSkips(ctx, &pb.SinkSkipsRequest{Name: pos[1]})
			if err != nil {
				return err
			}
			fmt.Fprintf(stdout, "%d change(s) skipped by sink %s", r.GetTotal(), pos[1])
			if n := len(r.GetRecent()); uint64(n) < r.GetTotal() {
				fmt.Fprintf(stdout, ", the last %d:", n)
			}
			fmt.Fprintln(stdout)
			w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
			fmt.Fprintln(w, "INDEX\tCHANGE\tTIME\tERROR")
			for _, s := range r.GetRecent() {
				fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", s.GetIndex(), s.GetId(), time.UnixMicro(s.GetTimeUs()).UTC().Format(time.RFC3339), s.GetError())
			}
			w.Flush()
			if len(r.GetRecent()) > 0 {
				fmt.Fprintln(stdout, "the changes are still in the log: curntvalv subscribe --from INDEX shows them")
			}
			return nil
		})
	}
	if len(pos) != 2 || pos[0] != "reset" {
		return usageErr(want)
	}
	req := &pb.ResetSinkRequest{Name: pos[1]}
	switch to {
	case "earliest":
		req.Position = pb.ResetPosition_RESET_POSITION_EARLIEST
	case "latest":
		req.Position = pb.ResetPosition_RESET_POSITION_LATEST
	default:
		idx, err := strconv.ParseUint(to, 10, 64)
		if err != nil {
			return usageErr(want)
		}
		req.Position, req.Index = pb.ResetPosition_RESET_POSITION_INDEX, idx
	}
	ctx, cancel := context.WithTimeout(ctx, cf.timeout)
	defer cancel()
	return onLeader(ctx, cf, func(ctx context.Context, c pb.AdminServiceClient) error {
		r, err := c.ResetSink(ctx, req)
		if err == nil {
			fmt.Fprintf(stdout, "sink %s reset to offset %d, generation %d (index %d)\n", req.Name, r.GetOffset(), r.GetGeneration(), r.GetIndex())
		}
		return err
	})
}

// sourceCmd moves the Postgres source to its replication slot's position
// after a failover check stopped ingest (design D7).
func sourceCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const want = "want: source reset --to-slot (Postgres) | source reset --to-server (MySQL, SQL Server)"
	var toSlot, toServer bool
	cf, pos, err := parseClientFlags("source", args, stderr, func(fs *flag.FlagSet) {
		fs.BoolVar(&toSlot, "to-slot", false, "Postgres: continue from the replication slot's current position (created if missing), "+
			"accepting that changes between the stored position and the slot may be missing or repeated")
		fs.BoolVar(&toServer, "to-server", false, "MySQL, SQL Server: continue with the transactions the server still has, "+
			"accepting that changes it purged or lacks may be missing or repeated")
	})
	if err != nil {
		return err
	}
	if len(pos) != 1 || pos[0] != "reset" || toSlot == toServer {
		return usageErr(want)
	}
	ctx, cancel := context.WithTimeout(ctx, cf.timeout)
	defer cancel()
	// Connecting to Postgres and maybe creating the slot takes longer than
	// the usual call.
	return onLeaderWithin(ctx, cf, max(cf.timeout, 2*time.Second), func(ctx context.Context, c pb.AdminServiceClient) error {
		// The flag says what the operator accepts; check it fits the source
		// before anything changes.
		st, err := c.Status(ctx, &pb.StatusRequest{})
		if err != nil {
			return err
		}
		kind := st.GetSourceKind()
		switch {
		case (kind == "mysql" || kind == "mariadb" || kind == "sqlserver") && toSlot:
			return usageErr("the source is %s: source reset --to-server", kind)
		case kind != "mysql" && kind != "mariadb" && kind != "sqlserver" && toServer:
			return usageErr("the source is Postgres: source reset --to-slot")
		}
		resp, err := c.ResetSource(ctx, &pb.ResetSourceRequest{})
		if err != nil {
			return err
		}
		r := resp.GetSourceReset()
		if toServer {
			what := "GTIDs"
			if kind == "sqlserver" {
				what = "LSN"
			}
			fmt.Fprintf(stdout, "source reset (index %d): from %s %q to %q\n", resp.GetIndex(), what, r.GetPreviousGtidSet(), r.GetGtidSet())
			fmt.Fprintln(stdout, "sinks and subscribers receive a source_reset event; changes between the two positions may be missing or repeated")
			return nil
		}
		fmt.Fprintf(stdout, "source reset (index %d): from %s (system %d, timeline %d) to %s (system %d, timeline %d)\n",
			resp.GetIndex(), event.FormatLSN(r.GetPreviousLsn()), r.GetPreviousSystemId(), r.GetPreviousTimeline(),
			event.FormatLSN(r.GetLsn()), r.GetSystemId(), r.GetTimeline())
		fmt.Fprintln(stdout, "sinks and subscribers receive a source_reset event; changes between the two positions may be missing or repeated")
		return nil
	})
}

// backfillCmd runs "backfill start TABLE..." and "backfill cancel TABLE..."
// (design D17).
func backfillCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const want = "want: backfill start TABLE... | backfill cancel TABLE..."
	cf, pos, err := parseClientFlags("backfill", args, stderr)
	if err != nil {
		return err
	}
	if len(pos) < 2 || (pos[0] != "start" && pos[0] != "cancel") {
		return usageErr(want)
	}
	tables := pos[1:]
	ctx, cancel := context.WithTimeout(ctx, cf.timeout)
	defer cancel()
	// Start connects to Postgres to check the tables.
	return onLeaderWithin(ctx, cf, max(cf.timeout, 2*time.Second), func(ctx context.Context, c pb.AdminServiceClient) error {
		if pos[0] == "cancel" {
			r, err := c.CancelBackfill(ctx, &pb.CancelBackfillRequest{Tables: tables})
			if err == nil {
				fmt.Fprintf(stdout, "backfill cancelled (index %d): %s\n", r.GetIndex(), strings.Join(r.GetTables(), ", "))
			}
			return err
		}
		r, err := c.StartBackfill(ctx, &pb.StartBackfillRequest{Tables: tables})
		if err == nil {
			fmt.Fprintf(stdout, "backfill started (index %d): %s\n", r.GetIndex(), strings.Join(r.GetTables(), ", "))
			fmt.Fprintln(stdout, "rows arrive as \"backfill\" events; see progress with `curntvalv status`")
		}
		return err
	})
}

// subscriptionCmd runs "subscription list", "subscription reset NAME --to
// earliest|latest|INDEX" and "subscription delete NAME" (design D22).
func subscriptionCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const want = "want: subscription list | subscription reset NAME --to earliest|latest|INDEX | subscription delete NAME"
	var to string
	cf, pos, err := parseClientFlags("subscription", args, stderr, func(fs *flag.FlagSet) {
		fs.StringVar(&to, "to", "", "with reset: earliest (everything retained), latest (skip to now) or a log index (the last entry counted as read)")
	})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, cf.timeout)
	defer cancel()
	switch {
	case len(pos) == 1 && pos[0] == "list":
		return onLeader(ctx, cf, func(ctx context.Context, c pb.AdminServiceClient) error {
			st, err := c.Status(ctx, &pb.StatusRequest{})
			if err != nil {
				return err
			}
			if st.GetState() != "leader" {
				return status.Error(codes.FailedPrecondition, "not the leader")
			}
			printSubscriptions(stdout, st)
			return nil
		})
	case len(pos) == 2 && pos[0] == "reset":
		req := &pb.ResetSubscriptionRequest{Name: pos[1]}
		switch to {
		case "earliest":
			req.Position = pb.ResetPosition_RESET_POSITION_EARLIEST
		case "latest":
			req.Position = pb.ResetPosition_RESET_POSITION_LATEST
		default:
			idx, err := strconv.ParseUint(to, 10, 64)
			if err != nil {
				return usageErr(want)
			}
			req.Position, req.Index = pb.ResetPosition_RESET_POSITION_INDEX, idx
		}
		return onLeader(ctx, cf, func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.ResetSubscription(ctx, req)
			if err == nil {
				fmt.Fprintf(stdout, "subscription %s reset to offset %d, generation %d (index %d)\n", req.Name,
					r.GetSubscription().GetOffset(), r.GetSubscription().GetGeneration(), r.GetIndex())
			}
			return err
		})
	case len(pos) == 2 && pos[0] == "delete":
		return onLeader(ctx, cf, func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.DeleteSubscription(ctx, &pb.DeleteSubscriptionRequest{Name: pos[1]})
			if err == nil {
				fmt.Fprintf(stdout, "subscription %s deleted (index %d)\n", pos[1], r.GetIndex())
			}
			return err
		})
	}
	return usageErr(want)
}

// printSubscriptions lists the named subscriptions.
func printSubscriptions(out io.Writer, st *pb.StatusResponse) {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "SUBSCRIPTION\tPOLICY\tOFFSET\tLAG\tGENERATION")
	for _, s := range st.GetSubscriptions() {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\n", s.GetName(), s.GetPolicy(), s.GetOffset(), s.GetLag(), s.GetGeneration())
	}
	w.Flush()
}

// memberCmd runs "member add ID=HOST:PORT", "member remove ID" and
// "member list" (design D18).
func memberCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	const want = "want: member add ID=HOST:PORT | member remove ID | member list"
	cf, pos, err := parseClientFlags("member", args, stderr)
	if err != nil {
		return err
	}
	if len(pos) == 0 {
		return usageErr(want)
	}
	switch {
	case pos[0] == "list" && len(pos) == 1:
		ctx, cancel := context.WithTimeout(ctx, cf.timeout)
		defer cancel()
		return onLeader(ctx, cf, func(ctx context.Context, c pb.AdminServiceClient) error {
			st, err := c.Status(ctx, &pb.StatusRequest{})
			if err != nil {
				return err
			}
			if st.GetState() != "leader" {
				return status.Error(codes.FailedPrecondition, "not the leader")
			}
			printMembers(stdout, st)
			return nil
		})
	case pos[0] == "add" && len(pos) == 2:
		peers, err := parsePeers(pos[1])
		if err != nil || len(peers) != 1 {
			return usageErr(want)
		}
		var id uint64
		var addr string
		for id, addr = range peers {
		}
		// The new server first copies the log; give it time.
		ctx, cancel := context.WithTimeout(ctx, max(cf.timeout, 5*time.Minute))
		defer cancel()
		return onLeaderWithin(ctx, cf, max(cf.timeout, 5*time.Minute), func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.AddMember(ctx, &pb.AddMemberRequest{Id: id, Addr: addr})
			if err == nil {
				fmt.Fprintf(stdout, "node %d (%s) is a voting member (index %d)\n", id, addr, r.GetIndex())
			}
			return err
		})
	case pos[0] == "remove" && len(pos) == 2:
		id, err := strconv.ParseUint(pos[1], 10, 64)
		if err != nil || id == 0 {
			return usageErr(want)
		}
		ctx, cancel := context.WithTimeout(ctx, cf.timeout)
		defer cancel()
		return removeMember(ctx, cf, max(2*time.Second, cf.timeout/3), id, stdout)
	}
	return usageErr(want)
}

// removeMember removes server id through the leader, waiting up to per for
// each attempt. An attempt that timed out or lost its leader may still have
// removed the server, so after one "not a member" means done.
func removeMember(ctx context.Context, cf clientFlags, per time.Duration, id uint64, stdout io.Writer) error {
	uncertain := false
	return onLeaderWithin(ctx, cf, per, func(ctx context.Context, c pb.AdminServiceClient) error {
		r, err := c.RemoveMember(ctx, &pb.RemoveMemberRequest{Id: id})
		switch {
		case err == nil:
			fmt.Fprintf(stdout, "node %d removed (index %d); stop it and remove its data directory\n", id, r.GetIndex())
		case uncertain && status.Code(err) == codes.InvalidArgument && strings.Contains(status.Convert(err).Message(), "is not a member"):
			fmt.Fprintf(stdout, "node %d removed; stop it and remove its data directory\n", id)
			return nil
		case status.Code(err) == codes.Unavailable, status.Code(err) == codes.DeadlineExceeded:
			uncertain = true
		}
		return err
	})
}

// printMembers prints the cluster configuration as the leader sees it.
func printMembers(out io.Writer, st *pb.StatusResponse) {
	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "MEMBER\tADDR\tROLE\tMATCH")
	for _, m := range st.GetMembers() {
		role := "voter"
		if !m.GetVoter() {
			role = "learner"
		}
		if m.GetId() == st.GetId() {
			role += " (leader)"
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%d\n", m.GetId(), m.GetAddr(), role, m.GetMatchIndex())
	}
	w.Flush()
}

func nodeStatus(ctx context.Context, opts []grpc.DialOption, addr string) (*pb.StatusResponse, error) {
	conn, client, err := dial(opts, addr)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	return client.Status(ctx, &pb.StatusRequest{})
}

func kvCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	cf, pos, err := parseClientFlags("kv", args, stderr)
	if err != nil {
		return err
	}
	if len(pos) < 2 {
		return usageErr("want: kv put KEY VALUE | kv get KEY | kv del KEY")
	}
	op, key := pos[0], pos[1]
	var call func(ctx context.Context, c pb.AdminServiceClient) error
	switch {
	case op == "put" && len(pos) == 3:
		call = func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.Put(ctx, &pb.PutRequest{Key: key, Value: []byte(pos[2])})
			if err == nil {
				fmt.Fprintf(stdout, "OK (index %d)\n", r.GetIndex())
			}
			return err
		}
	case op == "get" && len(pos) == 2:
		call = func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.Get(ctx, &pb.GetRequest{Key: key})
			if err != nil {
				return err
			}
			if !r.GetFound() {
				return errNotFound
			}
			fmt.Fprintln(stdout, string(r.GetValue()))
			return nil
		}
	case op == "del" && len(pos) == 2:
		call = func(ctx context.Context, c pb.AdminServiceClient) error {
			r, err := c.Delete(ctx, &pb.DeleteRequest{Key: key})
			if err == nil {
				fmt.Fprintf(stdout, "OK (index %d)\n", r.GetIndex())
			}
			return err
		}
	default:
		return usageErr("want: kv put KEY VALUE | kv get KEY | kv del KEY")
	}
	ctx, cancel := context.WithTimeout(ctx, cf.timeout)
	defer cancel()
	return onLeader(ctx, cf, call)
}

var errNotFound = errors.New("key not found")

// onLeader runs call against the nodes in turn until one that is the leader
// answers. Followers answer FAILED_PRECONDITION and unreachable nodes
// UNAVAILABLE; while no leader is known it keeps retrying until ctx expires.
func onLeader(ctx context.Context, cf clientFlags, call func(context.Context, pb.AdminServiceClient) error) error {
	return onLeaderWithin(ctx, cf, 2*time.Second, call)
}

// onLeaderWithin is onLeader with a per-call timeout.
func onLeaderWithin(ctx context.Context, cf clientFlags, per time.Duration, call func(context.Context, pb.AdminServiceClient) error) error {
	var last error
	for {
		for _, addr := range cf.addrs {
			conn, client, err := dial(cf.conn.dial, addr)
			if err != nil {
				last = err
				continue
			}
			actx, cancel := context.WithTimeout(ctx, per)
			err = call(actx, client)
			cancel()
			conn.Close()
			if errors.Is(err, errNotFound) {
				return err
			}
			switch status.Code(err) {
			case codes.OK:
				return err // nil, or errNotFound
			case codes.FailedPrecondition, codes.Unavailable, codes.DeadlineExceeded:
				last = fmt.Errorf("%s: %s", addr, status.Convert(err).Message())
				if ctx.Err() != nil {
					return last
				}
				continue
			default:
				return fmt.Errorf("%s: %s", addr, status.Convert(err).Message())
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("no leader answered: %w", last)
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func logCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("log", flag.ContinueOnError)
	fs.SetOutput(stderr)
	from := fs.Uint64("from", 0, "first log index (0 = oldest retained)")
	limit := fs.Int("limit", 0, "stop after this many events (0 = no limit)")
	follow := fs.Bool("follow", false, "keep waiting for new entries")
	def := os.Getenv("CURNTVALV_ADDR")
	if def == "" {
		def = defaultAddrs
	}
	addr := fs.String("addr", def, "node addresses, comma separated; the first reachable one is used")
	cf := addConnFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageErr("log takes no arguments")
	}
	if err := cf.load(); err != nil {
		return err
	}
	client, closeFn, err := firstReachable(ctx, cf.dial, strings.Split(*addr, ","))
	if err != nil {
		return err
	}
	defer closeFn()

	enc := json.NewEncoder(stdout)
	next, printed := *from, 0
	for {
		rctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		resp, err := client.ReadLog(rctx, &pb.ReadLogRequest{FromIndex: next, Limit: 500})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return errors.New(status.Convert(err).Message())
		}
		for _, e := range resp.GetEntries() {
			next = e.GetIndex() + 1
			lookup := func(id uint64) (*pb.Schema, bool) {
				sc, ok := resp.GetSchemas()[id]
				return sc, ok
			}
			for _, c := range event.WithoutSchemaChanges(event.Changes(e.GetIndex(), e.GetTxBatch(), lookup, nil)) {
				if *limit > 0 && printed >= *limit {
					return nil
				}
				if err := enc.Encode(c.JSON()); err != nil {
					return err
				}
				printed++
			}
		}
		if len(resp.GetEntries()) > 0 {
			continue
		}
		if !*follow {
			return nil
		}
		if next == 0 {
			next = resp.GetFirstIndex()
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(500 * time.Millisecond):
		}
	}
}

func firstReachable(ctx context.Context, opts []grpc.DialOption, addrs []string) (pb.AdminServiceClient, func(), error) {
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a == "" {
			continue
		}
		if _, err := nodeStatus(ctx, opts, a); err != nil {
			continue
		}
		conn, client, err := dial(opts, a)
		if err != nil {
			continue
		}
		return client, func() { conn.Close() }, nil
	}
	return nil, nil, errors.New("no node reachable")
}

// listFlag is a flag that may be repeated and also takes comma-separated
// values.
type listFlag []string

func (l *listFlag) String() string { return strings.Join(*l, ",") }

func (l *listFlag) Set(v string) error {
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			*l = append(*l, s)
		}
	}
	return nil
}

func subscribeCmd(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := flag.NewFlagSet("subscribe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	from := fs.Uint64("from", 0, "first log index (0 = oldest retained); use the last printed index + 1 to resume")
	limit := fs.Int("limit", 0, "stop after this many events (0 = run until interrupted)")
	name := fs.String("name", "", "a named subscription: the cluster keeps the position and the next run continues there (created on first use)")
	start := fs.String("start", "earliest", "with a new --name: earliest (the oldest retained change) or latest (only new changes)")
	policy := fs.String("policy", "block", "with a new --name: block (the log keeps what the subscription has not read) or drop")
	schemas := fs.Bool("schema-changes", false, "also print an event with op schema when a table's definition changes")
	txs := fs.Bool("transactions", false, "print whole transactions, each change with tx_changes; --limit stops after a whole transaction")
	var tables listFlag
	fs.Var(&tables, "table", "table to receive, as NAME or NAMESPACE.NAME; repeat or comma separate (default: all)")
	def := os.Getenv("CURNTVALV_ADDR")
	if def == "" {
		def = defaultAddrs
	}
	addr := fs.String("addr", def, "node addresses, comma separated; on failure the next one is used")
	cf := addConnFlags(fs)
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return usageErr("subscribe takes no arguments")
	}
	if *start != "earliest" && *start != "latest" || *policy != "block" && *policy != "drop" {
		return usageErr("--start is earliest or latest, --policy block or drop")
	}
	if *name != "" && *from != 0 {
		return usageErr("--name continues from the stored position; leave out --from")
	}
	if err := cf.load(); err != nil {
		return err
	}
	c, err := client.New([]string{*addr}, cf.clientOptions()...)
	if err != nil {
		return usageErr("--addr is empty")
	}
	defer c.Close()

	enc := json.NewEncoder(stdout)
	printed := 0
	opts := client.Options{From: *from, Tables: tables, Name: *name, StartLatest: *start == "latest", Drop: *policy == "drop", SchemaChanges: *schemas,
		OnRetry: func(addr string, err error, next uint64) {
			fmt.Fprintf(stderr, "subscribe: %s: %s; retrying from index %d\n", addr, status.Convert(err).Message(), next)
		}}
	if *txs {
		for tx, err := range c.Transactions(ctx, opts) {
			if err != nil {
				return err
			}
			for _, ch := range tx {
				if err := enc.Encode(ch); err != nil {
					return err
				}
			}
			if printed += len(tx); *limit > 0 && printed >= *limit {
				return nil
			}
		}
		return nil
	}
	for ch, err := range c.Subscribe(ctx, opts) {
		if err != nil {
			return err
		}
		if err := enc.Encode(ch); err != nil {
			return err
		}
		if printed++; *limit > 0 && printed >= *limit {
			return nil
		}
	}
	return nil
}
