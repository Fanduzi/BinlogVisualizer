package binlogviz

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/remote"
)

func writeRemoteDefaults(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), ".my.cnf")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRemoteDefaultsFileSuppliesConnection(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "env-secret")
	path := writeRemoteDefaults(t, `[client]
host = file.example
port = 3307
user = fileuser
password = file-secret

[binlogviz_mtls]
host = profile.example
ssl-mode = VERIFY_CA
ssl-ca = ca.pem
ssl-cert = cert.pem
ssl-key = key.pem
`)
	for _, tc := range []struct{ command, output string }{
		{"analyze", "Total Rows"},
		{"flashback", "XA START"},
		{"redo", "INSERT INTO `shop`."},
	} {
		t.Run(tc.command, func(t *testing.T) {
			src := flashbackFixtureSource(t, "mysql-8.0.46-flashback-full.binlog", "binlog.000001")
			got := stubRemoteOpen(t, src, nil)
			code, out, stderr := runRoot(t, tc.command, "--defaults-file", path, "--defaults-group-suffix", "_mtls")
			if code != 0 || !strings.Contains(out, tc.output) {
				t.Fatalf("%s exit %d, wanted %q in stdout\n%s\n%s", tc.command, code, tc.output, out, stderr)
			}
			if got.Host != "profile.example" || got.Port != 3307 || got.User != "fileuser" || got.Password != "file-secret" {
				t.Fatalf("unexpected connection settings for %s:%d", got.Host, got.Port)
			}
			if got.SSLMode != remote.SSLVerifyCA || got.SSLCA != "ca.pem" || got.SSLCert != "cert.pem" || got.SSLKey != "key.pem" {
				t.Fatalf("unexpected TLS settings: %s, %q, %q, %q", got.SSLMode, got.SSLCA, got.SSLCert, got.SSLKey)
			}
		})
	}
}

func TestRemoteDefaultsPrecedence(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "env-secret")
	const fileOptions = "[client]\nhost = file.example:3399\nport = 3307\nuser = alice\npassword = file-secret\nssl-mode = verify_ca\nssl-ca = file-ca.pem\nssl-cert = file-cert.pem\nssl-key = file-key.pem\n"
	for _, tc := range []struct {
		name, body string
		flags      []string
		want       remote.Config
	}{
		{
			"explicit flags", fileOptions,
			[]string{"--host", "cli.example:3398", "--port", "3308", "--user", "bob", "--password=", "--ssl-mode", "verify_identity", "--ssl-ca", "cli-ca.pem", "--ssl-cert", "cli-cert.pem", "--ssl-key", "cli-key.pem"},
			remote.Config{Host: "cli.example", Port: 3308, User: "bob", SSLMode: remote.SSLVerifyIdentity, SSLCA: "cli-ca.pem", SSLCert: "cli-cert.pem", SSLKey: "cli-key.pem"},
		},
		{
			"file port, mixed TLS", fileOptions, []string{"--host", "cli.example:3398", "--ssl-mode", "verify_identity"},
			remote.Config{Host: "cli.example", Port: 3307, User: "alice", Password: "file-secret", SSLMode: remote.SSLVerifyIdentity, SSLCA: "file-ca.pem", SSLCert: "file-cert.pem", SSLKey: "file-key.pem"},
		},
		{
			"embedded port from file", "[client]\nhost = db:3310\n", nil,
			remote.Config{Host: "db", Port: 3310, User: defaultRemoteUser(), Password: "env-secret", SSLMode: remote.SSLPreferred},
		},
		{
			"embedded port from flag", "[client]\nuser = alice\n", []string{"--host", "db:3310"},
			remote.Config{Host: "db", Port: 3310, User: "alice", Password: "env-secret", SSLMode: remote.SSLPreferred},
		},
		{
			"empty file password overrides environment", "[client]\nhost=db\npassword=file-secret\n[binlogviz]\npassword=\n", nil,
			remote.Config{Host: "db", Port: 3306, User: defaultRemoteUser(), SSLMode: remote.SSLPreferred},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeRemoteDefaults(t, tc.body)
			got := stubRemoteOpen(t, &fakeRemoteSource{}, nil)
			code, _, stderr := runRoot(t, append([]string{"analyze", "--defaults-file", path}, tc.flags...)...)
			if code != 0 {
				t.Fatalf("analyze exit %d: %s", code, stderr)
			}
			tc.want.Start.Pos = 4
			if *got != tc.want {
				t.Fatal("unexpected merged connection config")
			}
		})
	}
}

func TestRemoteDefaultsErrors(t *testing.T) {
	valid := writeRemoteDefaults(t, "[client]\nhost = db\nssl-mode = verify_ca\nssl-ca = ca.pem\n")
	noHost := writeRemoteDefaults(t, "[client]\nuser = alice\n")
	broken := writeRemoteDefaults(t, "[client\n")
	dir := t.TempDir()
	for _, tc := range []struct {
		name string
		args []string
		kind clierr.Kind
	}{
		{"suffix without file", []string{"--defaults-group-suffix", "_mtls"}, clierr.KindUsage},
		{"empty file path", []string{"--defaults-file="}, clierr.KindUsage},
		{"file plus positional", []string{"--defaults-file", valid, "mysql-bin.000001"}, clierr.KindUsage},
		{"file plus from-dir", []string{"--defaults-file", valid, "--from-dir", dir, "--prefix", "binlog."}, clierr.KindUsage},
		{"file plus explicit empty prefix", []string{"--defaults-file", valid, "--prefix="}, clierr.KindUsage},
		{"file plus start-position", []string{"--defaults-file", valid, "--start-position", "100"}, clierr.KindUsage},
		{"file plus stop-position", []string{"--defaults-file", valid, "--stop-position", "100"}, clierr.KindUsage},
		{"no host in file or flag", []string{"--defaults-file", noHost}, clierr.KindUsage},
		{"explicit empty host", []string{"--defaults-file", valid, "--host="}, clierr.KindUsage},
		{"disabled with an inherited CA", []string{"--defaults-file", valid, "--ssl-mode", "disabled"}, clierr.KindUsage},
		{"malformed file", []string{"--defaults-file", broken}, clierr.KindUsage},
		{"missing file", []string{"--defaults-file", filepath.Join(dir, "missing.cnf")}, clierr.KindInput},
		{"directory path", []string{"--defaults-file", dir}, clierr.KindInput},
	} {
		for _, command := range []string{"analyze", "flashback", "redo"} {
			t.Run(tc.name+"/"+command, func(t *testing.T) {
				got := stubRemoteOpen(t, &fakeRemoteSource{}, nil)
				reason := ""
				if tc.kind == clierr.KindInput {
					reason = "defaults_file"
				}
				assertKind(t, execRoot(t, append([]string{command}, tc.args...)...), tc.kind, reason)
				if got.Host != "" || got.Socket != "" {
					t.Fatal("invalid options reached the connection")
				}
			})
		}
	}
}

func TestRemoteDefaultsFileIsExplicit(t *testing.T) {
	path := writeRemoteDefaults(t, "[client]\nhost = should-not-be-read\npassword = file-secret\n")
	t.Setenv("HOME", filepath.Dir(path))
	t.Setenv("BINLOGVIZ_MYSQL_PASSWORD", "env-secret")
	assertKind(t, execRoot(t, "analyze", "--port", "3307"), clierr.KindUsage, "")
}

func TestRemoteDefaultsLocalizedHelp(t *testing.T) {
	t.Cleanup(func() {
		langFlag = ""
		_ = i18n.Init("en")
	})
	for _, tc := range []struct{ lang, description string }{
		{"en", "MySQL client option file for remote connections"},
		{"zh-CN", "用于远程连接的 MySQL 客户端选项文件"},
	} {
		for _, command := range []string{"analyze", "flashback", "redo"} {
			t.Run(tc.lang+"/"+command, func(t *testing.T) {
				code, stdout, stderr := runRoot(t, "--lang", tc.lang, command, "--help")
				if code != 0 {
					t.Fatalf("help exit %d: %s", code, stderr)
				}
				for _, want := range []string{"--defaults-file string", "--defaults-group-suffix string", tc.description, "[client<suffix>]"} {
					if !strings.Contains(stdout, want) {
						t.Fatalf("help is missing %q", want)
					}
				}
			})
		}
	}
}
