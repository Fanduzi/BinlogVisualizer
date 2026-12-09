package binlogviz

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"binlogviz/internal/clierr"
	"binlogviz/internal/i18n"
	"binlogviz/internal/remote"
)

// TestRemoteTLSFlagUsageErrors keeps certificate-flag misuse in the usage
// kind (exit 3) on every command that reads remote binlogs, before any dial:
// the flags name a certificate the connection cannot use as given.
func TestRemoteTLSFlagUsageErrors(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	misuse := []struct {
		name string
		args []string
	}{
		{"ssl-ca without host", []string{"--ssl-ca", "ca.pem"}},
		{"ssl-cert without host", []string{"--ssl-cert", "client.pem"}},
		{"ssl-key without host", []string{"--ssl-key", "client.key"}},
		{"ssl-cert without key", []string{"--host", "db", "--ssl-cert", "client.pem"}},
		{"ssl-key without cert", []string{"--host", "db", "--ssl-key", "client.key"}},
		{"disabled with ssl-ca", []string{"--host", "db", "--ssl-mode", "disabled", "--ssl-ca", "ca.pem"}},
		{"disabled with ssl-cert", []string{"--host", "db", "--ssl-mode", "disabled", "--ssl-cert", "c.pem", "--ssl-key", "k.pem"}},
		{"empty ssl-ca", []string{"--host", "db", "--ssl-mode", "disabled", "--ssl-ca="}},
		{"empty ssl-cert and key", []string{"--host", "db", "--ssl-cert=", "--ssl-key="}},
		{"unknown ssl-mode", []string{"--host", "db", "--ssl-mode", "verify-full"}},
	}
	for _, command := range []string{"analyze", "flashback", "redo"} {
		for _, tc := range misuse {
			t.Run(command+"/"+tc.name, func(t *testing.T) {
				args := append([]string{command}, tc.args...)
				code, stdout, stderr := runRoot(t, args...)
				if code != 3 {
					t.Fatalf("%v exit %d, want 3\n%s", args, code, stderr)
				}
				if stdout != "" {
					t.Fatalf("a rejected run prints no report:\n%s", stdout)
				}
				if tc.name == "unknown ssl-mode" && !strings.Contains(stderr, "disabled, preferred, required, verify_ca, verify_identity") {
					t.Fatalf("bad ssl-mode error should list all supported modes:\n%s", stderr)
				}
			})
		}
	}
}

func TestRemoteTLSCertificateFileErrors(t *testing.T) {
	forceEnglishRuntimeOutput(t)
	dir := t.TempDir()
	invalid := filepath.Join(dir, "invalid.pem")
	if err := os.WriteFile(invalid, []byte("invalid PEM"), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"analyze", "flashback", "redo"} {
		for _, flags := range [][]string{
			{"--ssl-mode", "verify_ca", "--ssl-ca", filepath.Join(dir, "missing.pem")},
			{"--ssl-ca", invalid},
			{"--ssl-cert", invalid, "--ssl-key", invalid},
		} {
			args := append([]string{command, "--host", "127.0.0.1:1", "--user", "replica"}, flags...)
			assertKind(t, execRoot(t, args...), clierr.KindInput, string(remote.ReasonTLS))
		}
	}
}

func TestRemoteTLSConfigFromFlags(t *testing.T) {
	for _, command := range []string{"analyze", "flashback", "redo"} {
		t.Run(command, func(t *testing.T) {
			stop := &remote.Error{Reason: remote.ReasonTLS, Err: errors.New("stub TLS failure")}
			got := stubRemoteOpen(t, nil, stop)
			err := execRoot(t, command, "--host", "db.internal:3307", "--ssl-mode", "verify_identity",
				"--ssl-ca", "ca.pem", "--ssl-cert", "client.pem", "--ssl-key", "client.key")
			assertKind(t, err, clierr.KindInput, string(remote.ReasonTLS))
			if got.Host != "db.internal" || got.Port != 3307 || got.SSLMode != remote.SSLVerifyIdentity ||
				got.SSLCA != "ca.pem" || got.SSLCert != "client.pem" || got.SSLKey != "client.key" {
				t.Errorf("unexpected remote configuration: host=%s port=%d mode=%s ca=%s cert=%s key=%s", got.Host, got.Port, got.SSLMode, got.SSLCA, got.SSLCert, got.SSLKey)
			}
		})
	}
}

func TestRemoteTLSHelpShowsCertificateFlags(t *testing.T) {
	t.Cleanup(func() {
		langFlag = ""
		_ = i18n.Init("en")
	})
	cases := []struct {
		lang string
		want string
	}{
		{lang: "en", want: "system roots"},
		{lang: "zh-CN", want: "系统根证书"},
	}
	for _, tc := range cases {
		for _, command := range []string{"analyze", "flashback", "redo"} {
			t.Run(tc.lang+"/"+command, func(t *testing.T) {
				code, stdout, stderr := runRoot(t, "--lang", tc.lang, command, "--help")
				help := stdout + stderr
				if code != 0 {
					t.Fatalf("%s --help exit %d:\n%s", command, code, help)
				}
				for _, flag := range []string{"--ssl-mode", "--ssl-ca", "--ssl-cert", "--ssl-key"} {
					if !strings.Contains(help, flag+" ") {
						t.Fatalf("%s --help missing %s:\n%s", command, flag, help)
					}
				}
				if !strings.Contains(help, tc.want) {
					t.Fatalf("%s --help does not describe --ssl-ca in %s:\n%s", command, tc.lang, help)
				}
			})
		}
	}
}
