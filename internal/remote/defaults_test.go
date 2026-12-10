package remote

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func writeDefaultsFile(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "my.cnf")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestDefaultsFilePrecedence(t *testing.T) {
	path := writeDefaultsFile(t, `
; full-line comment
# another comment
[binlogviz_MTLS] ; highest priority appears first
host = third.example
password = "from suffix"
ssl-mode = VERIFY_CA
ssl-cert = /cert.pem
ssl_key = /key.pem

[CLIENT]
host = first.example
port = 3306
user = alice
password = from-client
ssl_mode = required
ssl_ca = /ca.pem
protocol = tcp
default-character-set = utf8mb4

[BinlogViz] # header comment
user = bob
port = 3307
port = 3308
password =

[Client_MtLs]
host = second.example
pager
prompt = ignored

[mysqld]
port = 0

[binlogviz]
ssl_ca = /new-ca.pem
`)
	got, err := LoadDefaultsFile(path, "_mTLS")
	if err != nil {
		t.Fatal(err)
	}
	want := DefaultsOptions{
		Host: "third.example", Port: 3308, User: "bob", Password: "from suffix",
		SSLMode: SSLVerifyCA, SSLCA: "/new-ca.pem", SSLCert: "/cert.pem", SSLKey: "/key.pem",
		HasHost: true, HasPort: true, HasUser: true, HasPassword: true,
		HasSSLMode: true, HasSSLCA: true, HasSSLCert: true, HasSSLKey: true,
		hostGroup: 3, socketGroup: -1,
	}
	if got != want {
		t.Fatal("unexpected settings or presence flags")
	}
}

func TestDefaultsFileWithoutSuffixIgnoresSuffixGroups(t *testing.T) {
	path := writeDefaultsFile(t, "[client]\nhost = plain\npassword=old\n[client_other]\nhost = suffixed\n[binlogviz_other]\nunknown=ignored\n[binlogviz]\npassword=\n")
	got, err := LoadDefaultsFile(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if got != (DefaultsOptions{Host: "plain", HasHost: true, HasPassword: true, hostGroup: 0, socketGroup: -1}) {
		t.Fatal("unexpected settings or presence flags")
	}
}

func TestDefaultsFileQuotedValues(t *testing.T) {
	path := writeDefaultsFile(t, `[client]
password = " p#:ss;w=rd\\\"\n\t " # trailing comment
user = 'o\'brien' ; trailing comment
host = "db internal"
ssl-ca = '/ca path/ca.pem'
`)
	got, err := LoadDefaultsFile(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if got.Password != " p#:ss;w=rd\\\"\n\t " || got.User != "o'brien" {
		t.Fatal("quoted credentials were parsed incorrectly")
	}
	if got.Host != "db internal" || got.SSLCA != "/ca path/ca.pem" {
		t.Fatalf("quoted host/ca = %q / %q", got.Host, got.SSLCA)
	}
}

func TestDefaultsFileUnquotedTrailingComment(t *testing.T) {
	path := writeDefaultsFile(t, "[client]\nhost = db # trailing\nuser = alice ; trailing\n")
	got, err := LoadDefaultsFile(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if got.Host != "db" || got.User != "alice" {
		t.Fatalf("unquoted values = %q / %q", got.Host, got.User)
	}
}

func TestDefaultsFileIgnoresUnknownClientKeys(t *testing.T) {
	path := writeDefaultsFile(t, "[client]\nskip-ssl\nprotocol = tcp\npager = less\n")
	if _, err := LoadDefaultsFile(path, ""); err != nil {
		t.Fatalf("unknown [client] keys must be ignored: %v", err)
	}
}

func TestDefaultsFileRejectsUnknownBinlogvizKey(t *testing.T) {
	for _, suffix := range []string{"", "_mtls"} {
		path := writeDefaultsFile(t, "[binlogviz"+suffix+"]\nhost = db\nsecret-option = hunter2\n")
		_, err := LoadDefaultsFile(path, suffix)
		if err == nil {
			t.Fatal("unknown binlogviz option must fail")
		}
		if !strings.Contains(err.Error(), "secret-option") || !strings.Contains(err.Error(), ":3:") {
			t.Fatalf("error must name the key and line: %v", err)
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Fatal("error leaked the value")
		}
	}
}

func TestDefaultsFileRejectsIncludeDirectives(t *testing.T) {
	for _, directive := range []string{"!include /etc/extra.cnf", "!includedir /etc/my.cnf.d", "!INCLUDE x"} {
		path := writeDefaultsFile(t, "[client]\n"+directive+"\n")
		_, err := LoadDefaultsFile(path, "")
		if err == nil || !strings.Contains(err.Error(), "!include") {
			t.Fatalf("%q: err = %v, want an include refusal", directive, err)
		}
	}
}

func TestDefaultsFileSyntaxErrors(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"port zero", "[client]\nport = 0\n", "invalid port"},
		{"port too large", "[client]\nport = 70000\n", "invalid port"},
		{"port not a number", "[client]\nport = nope\n", "invalid port"},
		{"ssl-mode", "[binlogviz]\nssl-mode = hunter2\n", "invalid ssl-mode"},
		{"port value redaction", "[client]\nport = hunter2\n", "invalid port"},
		{"unclosed quote", "[client]\npassword = \"hunter2\n", "unclosed quoted value"},
		{"text after quote", "[client]\npassword = \"hunter2\" trailing\n", "unexpected text"},
		{"missing equals", "[binlogviz]\npassword hunter2\n", "malformed option name"},
		{"unexpected header trailer", "[client] trailing\n", "malformed option group header"},
		{"unclosed header", "[client\nhost = db\n", "malformed option group header"},
		{"empty header", "[]\n", "malformed option group header"},
		{"option before header", "host = db\n[client]\n", "before any group header"},
		{"known key without value", "[client]\nhost\n", "requires a value"},
		{"socket without value", "[client]\nsocket\n", "requires a value"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeDefaultsFile(t, tc.body)
			_, err := LoadDefaultsFile(path, "")
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			if strings.Contains(err.Error(), "hunter2") {
				t.Fatalf("error leaked the value: %v", err)
			}
		})
	}
}

func TestDefaultsFileReadErrorsArePathErrors(t *testing.T) {
	_, err := LoadDefaultsFile(filepath.Join(t.TempDir(), "missing.cnf"), "")
	var pathErr *os.PathError
	if !errors.As(err, &pathErr) {
		t.Fatalf("missing file err = %v, want *os.PathError", err)
	}
	_, err = LoadDefaultsFile(t.TempDir(), "")
	if !errors.As(err, &pathErr) {
		t.Fatalf("directory err = %v, want *os.PathError", err)
	}
}

func TestDefaultsFileSocketParsingAndPrecedence(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		suffix     string
		wantSocket string
		wantHas    bool
		wantUse    bool
	}{
		{
			name:       "client socket with port",
			body:       "[client]\nport = 3306\nsocket = /var/run/mysqld/mysqld.sock\nuser = replica\n",
			wantSocket: "/var/run/mysqld/mysqld.sock",
			wantHas:    true,
			wantUse:    true,
		},
		{
			name:       "binlogviz socket overrides client socket",
			body:       "[client]\nsocket = /tmp/a.sock\n[binlogviz]\nsocket = /tmp/b.sock\n",
			wantSocket: "/tmp/b.sock",
			wantHas:    true,
			wantUse:    true,
		},
		{
			name:       "quoted socket in suffixed group",
			body:       "[client]\nsocket = /tmp/a.sock\n[binlogviz_local]\nsocket = \"/tmp/my #1.sock\" # trailing\n",
			suffix:     "_local",
			wantSocket: "/tmp/my #1.sock",
			wantHas:    true,
			wantUse:    true,
		},
		{
			name:       "localhost with socket uses socket",
			body:       "[client]\nhost = LOCALHOST\nsocket = /tmp/mysql.sock\n",
			wantSocket: "/tmp/mysql.sock",
			wantHas:    true,
			wantUse:    true,
		},
		{
			name:       "localhost without socket uses tcp",
			body:       "[client]\nhost = localhost\n",
			wantSocket: "",
			wantHas:    false,
			wantUse:    false,
		},
		{
			name:       "same-group tcp host wins over socket",
			body:       "[client]\nhost = 127.0.0.1\nsocket = /tmp/mysql.sock\n",
			wantSocket: "/tmp/mysql.sock",
			wantHas:    true,
			wantUse:    false,
		},
		{
			name:       "higher-precedence host overrides client socket",
			body:       "[client]\nsocket = /var/run/mysqld/mysqld.sock\n[binlogviz_prod]\nhost = db.prod\n",
			suffix:     "_prod",
			wantSocket: "/var/run/mysqld/mysqld.sock",
			wantHas:    true,
			wantUse:    false,
		},
		{
			name:       "higher-precedence socket overrides client host",
			body:       "[client]\nhost = 127.0.0.1\n[binlogviz]\nsocket = /var/run/mysqld/mysqld.sock\n",
			wantSocket: "/var/run/mysqld/mysqld.sock",
			wantHas:    true,
			wantUse:    true,
		},
		{
			name:       "higher-precedence empty socket clears client socket",
			body:       "[client]\nsocket = /var/run/mysqld/mysqld.sock\n[binlogviz]\nsocket =\n",
			wantSocket: "",
			wantHas:    true,
			wantUse:    false,
		},
		{
			name:       "higher-precedence empty host falls back to client socket",
			body:       "[client]\nhost = 127.0.0.1\nsocket = /var/run/mysqld/mysqld.sock\n[binlogviz]\nhost =\n",
			wantSocket: "/var/run/mysqld/mysqld.sock",
			wantHas:    true,
			wantUse:    true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			path := writeDefaultsFile(t, tc.body)
			got, err := LoadDefaultsFile(path, tc.suffix)
			if err != nil {
				t.Fatalf("LoadDefaultsFile failed: %v", err)
			}
			if got.Socket != tc.wantSocket || got.HasSocket != tc.wantHas {
				t.Fatalf("socket = %q (has=%v), want %q (has=%v)", got.Socket, got.HasSocket, tc.wantSocket, tc.wantHas)
			}
			if got.UseSocket() != tc.wantUse {
				t.Fatalf("UseSocket() = %v, want %v (opts=%+v)", got.UseSocket(), tc.wantUse, got)
			}
		})
	}
}
