// Package remote tests the flag-value parsers, the manifest boundary rules,
// the error taxonomy, and the stream seam — all without a live server.
package remote

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TestParseSSLMode(t *testing.T) {
	for _, value := range []string{"disabled", "preferred", "required", "verify_ca", "verify_identity"} {
		mode, err := ParseSSLMode(value)
		if err != nil {
			t.Fatalf("ParseSSLMode(%q) failed: %v", value, err)
		}
		if string(mode) != value {
			t.Fatalf("ParseSSLMode(%q) = %q", value, mode)
		}
	}
	if _, err := ParseSSLMode("verify-full"); err == nil {
		t.Fatal("a mode outside the MySQL vocabulary must be rejected")
	}
	if _, err := ParseSSLMode(""); err == nil {
		t.Fatal("empty ssl-mode must be rejected")
	}
}

func TestSSLModeTLSConfig(t *testing.T) {
	cfg, err := buildTLSConfig(Config{Host: "db", SSLMode: SSLDisabled})
	if err != nil || cfg != nil {
		t.Fatalf("disabled must not configure TLS: %v, %v", cfg, err)
	}
	for _, mode := range []SSLMode{SSLPreferred, SSLRequired} {
		cfg, err := buildTLSConfig(Config{Host: "db", SSLMode: mode})
		if err != nil || cfg == nil || !cfg.InsecureSkipVerify {
			t.Fatalf("%s must encrypt without verifying the certificate: %v", mode, err)
		}
	}
}

func TestParseStartGTIDMySQL(t *testing.T) {
	set, flavor, err := ParseStartGTID("3E11FA47-71CA-11E1-9E33-C80AA9429562:1-5")
	if err != nil {
		t.Fatalf("mysql GTID set failed to parse: %v", err)
	}
	if flavor != mysql.MySQLFlavor {
		t.Fatalf("mysql format must select flavor mysql, got %q", flavor)
	}
	if set == nil {
		t.Fatal("parsed set must not be nil")
	}
}

func TestParseStartGTIDBarePointExpands(t *testing.T) {
	// A bare uuid:N means "start after GTID N": the executed set is 1-N.
	set, flavor, err := ParseStartGTID("3E11FA47-71CA-11E1-9E33-C80AA9429562:5")
	if err != nil {
		t.Fatalf("bare uuid:N failed to parse: %v", err)
	}
	if flavor != mysql.MySQLFlavor {
		t.Fatalf("flavor = %q, want mysql", flavor)
	}
	if got := set.String(); got != "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-5" {
		t.Fatalf("bare uuid:5 must expand to uuid:1-5, got %q", got)
	}
}

func TestParseStartGTIDMariaDB(t *testing.T) {
	set, flavor, err := ParseStartGTID("0-1-3")
	if err != nil {
		t.Fatalf("mariadb GTID set failed to parse: %v", err)
	}
	if flavor != mysql.MariaDBFlavor {
		t.Fatalf("domain-server-seq must select flavor mariadb, got %q", flavor)
	}
	if set == nil {
		t.Fatal("parsed set must not be nil")
	}
}

func TestParseStartGTIDRejectsGarbage(t *testing.T) {
	for _, value := range []string{"", "not-a-gtid", "1:2:3", "uuid::5"} {
		if _, _, err := ParseStartGTID(value); err == nil {
			t.Fatalf("ParseStartGTID(%q) must fail", value)
		}
	}
}

func TestNormalizeHost(t *testing.T) {
	cases := []struct {
		host    string
		port    uint16
		portSet bool
		want    string
		wantP   uint16
	}{
		{"db.internal", 3306, false, "db.internal", 3306},
		{"db.internal:3307", 3306, false, "db.internal", 3307},
		{"db.internal:3307", 3308, true, "db.internal", 3308},
		{"127.0.0.1", 3306, false, "127.0.0.1", 3306},
	}
	for _, tc := range cases {
		host, port, err := NormalizeHost(tc.host, tc.port, tc.portSet)
		if err != nil {
			t.Fatalf("NormalizeHost(%q) failed: %v", tc.host, err)
		}
		if host != tc.want || port != tc.wantP {
			t.Fatalf("NormalizeHost(%q,%d,%v) = %q,%d want %q,%d", tc.host, tc.port, tc.portSet, host, port, tc.want, tc.wantP)
		}
	}
	if _, _, err := NormalizeHost("db.internal:nope", 3306, false); err == nil {
		t.Fatal("a non-numeric port in --host must fail")
	}
	if _, _, err := NormalizeHost("db.internal:0", 3306, false); err == nil {
		t.Fatal("port 0 in --host must fail")
	}
	if _, _, err := NormalizeHost(":3306", 3306, false); err == nil {
		t.Fatal("an empty host in --host would silently dial localhost")
	}
	if _, _, err := NormalizeHost("db.internal:", 3306, false); err == nil {
		t.Fatal("an empty port in --host must fail")
	}
}

func TestValidateStart(t *testing.T) {
	manifest := []LogFile{{Name: "binlog.000001", Size: 1000}, {Name: "binlog.000002", Size: 500}}
	if err := validateStart(StartPos{}, manifest); err != nil {
		t.Fatalf("empty start file must pass: %v", err)
	}
	if err := validateStart(StartPos{File: "binlog.000002", Pos: 500}, manifest); err != nil {
		t.Fatalf("start at the probed end must pass: %v", err)
	}
	err := validateStart(StartPos{File: "binlog.000002", Pos: 501}, manifest)
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStartPos {
		t.Fatalf("position past the probed end must be start_pos, got %v", err)
	}
	err = validateStart(StartPos{File: "binlog.000009", Pos: 4}, manifest)
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStartFile {
		t.Fatalf("a file absent from the manifest must be start_file, got %v", err)
	}
}

func TestClassifyOpenError(t *testing.T) {
	cases := []struct {
		msg  string
		want Reason
	}{
		{"the MySQL Server does not support TLS required by the client", ReasonTLS},
		{"Error 1045: Access denied for user 'does not support TLS'", ReasonAuth},
		{"Error 1045: Access denied for user 'replica'", ReasonAuth},
		{"Error 1227: Access denied; you need the REPLICATION SLAVE privilege", ReasonPrivilege},
		{"Error 1130: Host 'x' is not allowed to connect", ReasonAuth},
		{"Error 1236: Got fatal error 1236 from master when reading data from binary log: 'Could not find first log file name in binary log index file'", ReasonStartFile},
		{"dial tcp 10.0.0.1:3306: connect: connection refused", ReasonConnect},
	}
	for _, tc := range cases {
		if got := classifyOpenError(errors.New(tc.msg)); got != tc.want {
			t.Fatalf("classifyOpenError(%q) = %s, want %s", tc.msg, got, tc.want)
		}
	}
}

func TestManifestReason(t *testing.T) {
	if got := manifestReason(errors.New("Error 1227: Access denied; you need the REPLICATION CLIENT privilege")); got != ReasonPrivilege {
		t.Fatalf("manifest privilege denial = %s, want privilege", got)
	}
	if got := manifestReason(errors.New("unexpected packet")); got != ReasonManifest {
		t.Fatalf("manifest garble = %s, want manifest", got)
	}
}

func TestRandomServerID(t *testing.T) {
	a, err := randomServerID()
	if err != nil {
		t.Fatal(err)
	}
	b, err := randomServerID()
	if err != nil {
		t.Fatal(err)
	}
	if a == 0 || b == 0 {
		t.Fatal("server id must be nonzero")
	}
	if a == b {
		t.Fatal("two draws produced the same id")
	}
}

// TestSourceNext exercises the GetEvent seam: raw bytes out, ErrSyncClosed
// becomes io.EOF, any other stream error becomes ReasonStream.
func TestSourceNext(t *testing.T) {
	src := &Source{stream: replication.NewBinlogStreamer()}
	frame := make([]byte, replication.EventHeaderSize+4)
	if err := src.stream.AddEventToStreamer(&replication.BinlogEvent{RawData: frame}); err != nil {
		t.Fatal(err)
	}
	got, err := src.Next(context.Background())
	if err != nil || len(got) != len(frame) {
		t.Fatalf("Next = %d bytes, %v; want %d bytes, nil", len(got), err, len(frame))
	}
	if !src.stream.AddErrorToStreamer(replication.ErrSyncClosed) {
		t.Fatal("AddErrorToStreamer rejected")
	}
	if _, err := src.Next(context.Background()); err != io.EOF {
		t.Fatalf("a closed stream must surface as the io.EOF sentinel, got %v", err)
	}
}

// TestSourceNextWrappedEOF: a mid-stream connection drop looks like io.EOF
// from GetEvent, but it is NOT an end of binlog. Next wraps it as a stream
// error so the parse loop cannot mistake a truncation for a clean close
// (ADR 0021).
func TestSourceNextWrappedEOF(t *testing.T) {
	src := &Source{stream: replication.NewBinlogStreamer()}
	if !src.stream.AddErrorToStreamer(io.EOF) {
		t.Fatal("AddErrorToStreamer rejected")
	}
	_, err := src.Next(context.Background())
	if err == io.EOF {
		t.Fatal("a raw stream EOF must not surface as the clean-close sentinel")
	}
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStream {
		t.Fatalf("stream EOF = %v, want reason stream", err)
	}
}

func TestSourceNextStreamError(t *testing.T) {
	src := &Source{stream: replication.NewBinlogStreamer()}
	if !src.stream.AddErrorToStreamer(fmt.Errorf("connection reset by peer")) {
		t.Fatal("AddErrorToStreamer rejected")
	}
	_, err := src.Next(context.Background())
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStream {
		t.Fatalf("mid-stream failure = %v, want reason stream", err)
	}
}

func TestSourceNextPurgedGTIDError1236(t *testing.T) {
	src := &Source{stream: replication.NewBinlogStreamer()}
	purged := mysql.NewError(1236, "Cannot replicate because the source purged required binary logs")
	if !src.stream.AddErrorToStreamer(purged) {
		t.Fatal("AddErrorToStreamer rejected")
	}
	_, err := src.Next(context.Background())
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStartFile {
		t.Fatalf("error 1236 on stream = %v, want reason start_file", err)
	}
}

func TestSourceNextShortFrame(t *testing.T) {
	src := &Source{stream: replication.NewBinlogStreamer()}
	if err := src.stream.AddEventToStreamer(&replication.BinlogEvent{RawData: []byte{1, 2, 3}}); err != nil {
		t.Fatal(err)
	}
	_, err := src.Next(context.Background())
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonStream {
		t.Fatalf("a frame shorter than the header = %v, want reason stream", err)
	}
}

func TestUnixSocketAddr(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"/var/run/mysqld/mysqld.sock", "/var/run/mysqld/mysqld.sock"},
		{"./mysql.sock", "./mysql.sock"},
		{"run/mysql.sock", "run/mysql.sock"},
		{"mysql.sock", "./mysql.sock"},
	}
	for _, tc := range cases {
		if got := unixSocketAddr(tc.in); got != tc.want {
			t.Fatalf("unixSocketAddr(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestBuildSyncerConfigUnixSocket(t *testing.T) {
	tcpCfg := buildSyncerConfig(t.Context(), 7, Config{Host: "db.internal", Port: 3307}, nil, &Source{})
	if tcpCfg.Host != "db.internal" || tcpCfg.Port != 3307 || tcpCfg.Dialer != nil {
		t.Fatalf("tcp syncer config = %+v", tcpCfg)
	}

	if runtime.GOOS == "windows" {
		return
	}
	dir, err := os.MkdirTemp("", "bvsock")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })

	for _, tc := range []struct {
		name     string
		relative bool
		sockName string
		wantHost string
	}{
		{"absolute", false, "abs.sock", filepath.Join(dir, "abs.sock")},
		{"bare_relative", true, "rel.sock", "./rel.sock"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fullPath := filepath.Join(dir, tc.sockName)
			ln, err := net.Listen("unix", fullPath)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			t.Cleanup(func() {
				_ = ln.Close()
				<-done
			})
			go func() {
				defer close(done)
				if conn, err := ln.Accept(); err == nil {
					_, _ = conn.Write([]byte{'K'})
					_ = conn.Close()
				}
			}()

			cfgPath := fullPath
			if tc.relative {
				t.Chdir(dir)
				cfgPath = tc.sockName
			}
			syncerCfg := buildSyncerConfig(t.Context(), 9, Config{Host: "ignored", Port: 3306, Socket: cfgPath}, nil, &Source{})
			if syncerCfg.Host != tc.wantHost || syncerCfg.Port != 0 || syncerCfg.Dialer == nil {
				t.Fatalf("socket syncer config: host=%q port=%d dialer=%v", syncerCfg.Host, syncerCfg.Port, syncerCfg.Dialer != nil)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			conn, err := syncerCfg.Dialer(ctx, "ignored", "ignored")
			if err != nil {
				t.Fatalf("Dialer failed: %v", err)
			}
			defer func() { _ = conn.Close() }()
			var buf [1]byte
			if _, err := io.ReadFull(conn, buf[:]); err != nil || buf[0] != 'K' {
				t.Fatalf("unix socket read = %q, %v; want 'K'", buf, err)
			}
		})
	}
}

func TestOpenUnixSocketErrors(t *testing.T) {
	_, err := Open(t.Context(), Config{Socket: "/tmp/mysql.sock", SSLMode: SSLVerifyIdentity})
	var rerr *Error
	if !errors.As(err, &rerr) || rerr.Reason != ReasonTLS {
		t.Fatalf("verify_identity on socket = %v, want ReasonTLS", err)
	}
	missing := filepath.Join(t.TempDir(), "does-not-exist.sock")
	_, err = Open(t.Context(), Config{Socket: missing, User: "replica", SSLMode: SSLDisabled})
	if !errors.As(err, &rerr) || rerr.Reason != ReasonConnect {
		t.Fatalf("missing socket = %v, want ReasonConnect", err)
	}
}
