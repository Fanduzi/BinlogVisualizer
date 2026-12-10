package binlogviz

import (
	"errors"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/remote"
)

func TestRemoteSocketCommandsEndToEnd(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "env-secret")
	const sock = "/var/run/mysqld/mysqld.sock"
	for _, tc := range []struct{ command, output string }{
		{"analyze", "Total Rows"},
		{"flashback", "XA START"},
		{"redo", "INSERT INTO `shop`."},
	} {
		t.Run(tc.command, func(t *testing.T) {
			src := flashbackFixtureSource(t, "mysql-8.0.46-flashback-full.binlog", "binlog.000001")
			got := stubRemoteOpen(t, src, nil)
			code, out, stderr := runRoot(t, tc.command, "--socket", sock, "--user", "replica")
			if code != 0 || !strings.Contains(out, tc.output) {
				t.Fatalf("%s exit %d, wanted %q in stdout\nstdout:\n%s\nstderr:\n%s", tc.command, code, tc.output, out, stderr)
			}
			if !strings.Contains(stderr, "remote://unix:"+sock) {
				t.Fatalf("%s stderr missing socket origin:\n%s", tc.command, stderr)
			}
			if got.Socket != sock || got.Host != "" || got.Port != 0 {
				t.Fatalf("%s endpoint = host:%q port:%d socket:%q", tc.command, got.Host, got.Port, got.Socket)
			}
			if got.User != "replica" || got.Password != "env-secret" || got.SSLMode != remote.SSLPreferred {
				t.Fatalf("%s credentials/tls = user:%q mode:%s", tc.command, got.User, got.SSLMode)
			}
		})
	}
}

func TestRemoteSocketUsageErrors(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	sockOnly := writeRemoteDefaults(t, "[client]\nport = 3306\nsocket = /var/run/mysqld/mysqld.sock\nuser = replica\n")
	localhostSock := writeRemoteDefaults(t, "[client]\nhost = localhost\nsocket = /var/run/mysqld/mysqld.sock\nuser = replica\n")
	verifyIDFile := writeRemoteDefaults(t, "[client]\nsocket = /var/run/mysqld/mysqld.sock\nssl-mode = verify_identity\n")
	emptySockFile := writeRemoteDefaults(t, "[client]\nsocket = /tmp/a.sock\n[binlogviz]\nsocket =\n")
	dir := t.TempDir()

	cases := []struct {
		name string
		args []string
	}{
		{"empty socket", []string{"--socket="}},
		{"whitespace socket", []string{"--socket", "   "}},
		{"socket with host", []string{"--socket", "/tmp/m.sock", "--host", "127.0.0.1"}},
		{"socket with port", []string{"--socket", "/tmp/m.sock", "--port", "3307"}},
		{"socket with host and port", []string{"--socket", "/tmp/m.sock", "--host", "127.0.0.1", "--port", "3307"}},
		{"socket with positional file", []string{"--socket", "/tmp/m.sock", "mysql-bin.000001"}},
		{"socket with stdin dash", []string{"--socket", "/tmp/m.sock", "-"}},
		{"socket with from-dir prefix", []string{"--socket", "/tmp/m.sock", "--from-dir", dir, "--prefix", "binlog."}},
		{"socket with from-dir index", []string{"--socket", "/tmp/m.sock", "--from-dir", dir, "--index-file", "binlog.index"}},
		{"socket with empty prefix", []string{"--socket", "/tmp/m.sock", "--prefix="}},
		{"socket with start-position", []string{"--socket", "/tmp/m.sock", "--start-position", "100"}},
		{"socket with stop-position", []string{"--socket", "/tmp/m.sock", "--stop-position", "200"}},
		{"socket with verify_identity", []string{"--socket", "/tmp/m.sock", "--ssl-mode", "verify_identity"}},
		{"socket with disabled and ssl-ca", []string{"--socket", "/tmp/m.sock", "--ssl-mode", "disabled", "--ssl-ca", "ca.pem"}},
		{"socket with ssl-cert missing key", []string{"--socket", "/tmp/m.sock", "--ssl-cert", "c.pem"}},
		{"cli port with socket-only defaults-file", []string{"--defaults-file", sockOnly, "--port", "3307"}},
		{"cli port with localhost-socket defaults-file", []string{"--defaults-file", localhostSock, "--port", "3307"}},
		{"defaults-file socket with verify_identity", []string{"--defaults-file", verifyIDFile}},
		{"defaults-file cleared socket and no host", []string{"--defaults-file", emptySockFile}},
		{"defaults-file socket with explicit empty host", []string{"--defaults-file", sockOnly, "--host="}},
		{"defaults-file socket with explicit empty socket", []string{"--defaults-file", sockOnly, "--socket="}},
	}
	for _, command := range []string{"analyze", "flashback", "redo"} {
		for _, tc := range cases {
			t.Run(command+"/"+tc.name, func(t *testing.T) {
				got := stubRemoteOpen(t, &fakeRemoteSource{}, nil)
				assertKind(t, execRoot(t, append([]string{command}, tc.args...)...), clierr.KindUsage, "")
				if got.Host != "" || got.Socket != "" {
					t.Fatalf("invalid socket options reached open: %+v", got)
				}
			})
		}
	}
}

func TestRemoteSocketDefaultsPrecedenceAndTLS(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "env-secret")
	cases := []struct {
		name       string
		body       string
		flags      []string
		wantHost   string
		wantPort   uint16
		wantSocket string
		wantMode   remote.SSLMode
		wantOrigin string
	}{
		{
			name:       "defaults socket ignores file port",
			body:       "[client]\nport = 3306\nsocket = /var/run/mysqld/mysqld.sock\nuser = alice\npassword = file-pw\n",
			wantSocket: "/var/run/mysqld/mysqld.sock",
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://unix:/var/run/mysqld/mysqld.sock",
		},
		{
			name:       "defaults localhost with socket selects socket",
			body:       "[client]\nhost = localhost\nport = 3306\nsocket = /tmp/mysql.sock\nuser = alice\n",
			wantSocket: "/tmp/mysql.sock",
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://unix:/tmp/mysql.sock",
		},
		{
			name:       "defaults same-group tcp host beats socket",
			body:       "[client]\nhost = 127.0.0.1\nport = 3307\nsocket = /tmp/mysql.sock\nuser = alice\n",
			wantHost:   "127.0.0.1",
			wantPort:   3307,
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://127.0.0.1:3307",
		},
		{
			name:       "defaults higher-precedence host beats client socket",
			body:       "[client]\nsocket = /tmp/mysql.sock\nuser = alice\n[binlogviz_prod]\nhost = db.prod\n",
			flags:      []string{"--defaults-group-suffix", "_prod"},
			wantHost:   "db.prod",
			wantPort:   3306,
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://db.prod:3306",
		},
		{
			name:       "defaults higher-precedence socket beats client host",
			body:       "[client]\nhost = db.prod\nport = 3307\nuser = alice\n[binlogviz_local]\nsocket = /tmp/local.sock\n",
			flags:      []string{"--defaults-group-suffix", "_local"},
			wantSocket: "/tmp/local.sock",
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://unix:/tmp/local.sock",
		},
		{
			name:       "cli socket overrides file host and port",
			body:       "[client]\nhost = db.prod\nport = 3307\nuser = alice\nssl-mode = verify_ca\nssl-ca = ca.pem\n",
			flags:      []string{"--socket", "/tmp/cli.sock"},
			wantSocket: "/tmp/cli.sock",
			wantMode:   remote.SSLVerifyCA,
			wantOrigin: "remote://unix:/tmp/cli.sock",
		},
		{
			name:       "cli host overrides file socket",
			body:       "[client]\nsocket = /tmp/mysql.sock\nport = 3307\nuser = alice\n",
			flags:      []string{"--host", "127.0.0.1"},
			wantHost:   "127.0.0.1",
			wantPort:   3307,
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://127.0.0.1:3307",
		},
		{
			name:       "cli localhost host still selects tcp over file socket",
			body:       "[client]\nsocket = /tmp/mysql.sock\nuser = alice\n",
			flags:      []string{"--host", "localhost"},
			wantHost:   "localhost",
			wantPort:   3306,
			wantMode:   remote.SSLPreferred,
			wantOrigin: "remote://localhost:3306",
		},
		{
			name:       "cli ssl-mode verify_ca overrides file verify_identity on socket",
			body:       "[client]\nsocket = /tmp/mysql.sock\nuser = alice\nssl-mode = verify_identity\nssl-ca = ca.pem\n",
			flags:      []string{"--ssl-mode", "verify_ca"},
			wantSocket: "/tmp/mysql.sock",
			wantMode:   remote.SSLVerifyCA,
			wantOrigin: "remote://unix:/tmp/mysql.sock",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeRemoteDefaults(t, tc.body)
			got := stubRemoteOpen(t, &fakeRemoteSource{}, nil)
			args := append([]string{"analyze", "--defaults-file", path}, tc.flags...)
			code, _, stderr := runRoot(t, args...)
			if code != 0 {
				t.Fatalf("analyze exit %d:\n%s", code, stderr)
			}
			if got.Host != tc.wantHost || got.Port != tc.wantPort || got.Socket != tc.wantSocket || got.SSLMode != tc.wantMode {
				t.Fatalf("got host=%q port=%d socket=%q mode=%s; want host=%q port=%d socket=%q mode=%s",
					got.Host, got.Port, got.Socket, got.SSLMode, tc.wantHost, tc.wantPort, tc.wantSocket, tc.wantMode)
			}
			if !strings.Contains(stderr, tc.wantOrigin) {
				t.Fatalf("stderr missing origin %q:\n%s", tc.wantOrigin, stderr)
			}
		})
	}
}

func TestRemoteSocketSelectorsAndOpenError(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	src := &fakeRemoteSource{manifest: []remote.LogFile{{Name: "binlog.000001", Size: 4}}}
	got := stubRemoteOpen(t, src, nil)
	code, _, stderr := runRoot(t, "analyze",
		"--socket", "/tmp/mysql.sock", "--user", "replica",
		"--ssl-mode", "verify_ca", "--ssl-ca", "ca.pem",
		"--ssl-cert", "cert.pem", "--ssl-key", "key.pem",
		"--start-gtid", "0-1-3",
	)
	if code != 0 {
		t.Fatalf("socket GTID analyze exit %d:\n%s", code, stderr)
	}
	if got.Socket != "/tmp/mysql.sock" || got.Flavor != "mariadb" || got.GTIDSet == nil ||
		got.SSLMode != remote.SSLVerifyCA || got.SSLCA != "ca.pem" || got.SSLCert != "cert.pem" || got.SSLKey != "key.pem" {
		t.Fatalf("unexpected socket config: %+v", got)
	}

	openErr := &remote.Error{Reason: remote.ReasonConnect, Err: errors.New("dial unix /tmp/missing.sock: no such file or directory")}
	stubRemoteOpen(t, nil, openErr)
	assertKind(t, execRoot(t, "analyze", "--socket", "/tmp/missing.sock", "--user", "replica"), clierr.KindInput, string(remote.ReasonConnect))
}

func TestRemoteSocketLocalizedHelp(t *testing.T) {
	t.Cleanup(func() {
		langFlag = ""
		_ = i18n.Init("en")
	})
	for _, tc := range []struct{ lang, description string }{
		{"en", "Unix domain socket path for a local MySQL or MariaDB server"},
		{"zh-CN", "本地 MySQL 或 MariaDB 服务器的 Unix 域套接字路径"},
	} {
		for _, command := range []string{"analyze", "flashback", "redo"} {
			t.Run(tc.lang+"/"+command, func(t *testing.T) {
				code, stdout, stderr := runRoot(t, "--lang", tc.lang, command, "--help")
				if code != 0 {
					t.Fatalf("help exit %d: %s", code, stderr)
				}
				for _, want := range []string{"--socket string", tc.description} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("%s --help (%s) missing %q:\n%s", command, tc.lang, want, stdout)
					}
				}
				if command == "flashback" && !helpLineHas(stdout, "--socket", "[experimental]") {
					t.Fatalf("flashback --help (%s) --socket line missing [experimental]:\n%s", tc.lang, stdout)
				}
			})
		}
	}
}
