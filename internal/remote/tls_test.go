package remote

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/mysql"
)

func TestRemoteTLSVerification(t *testing.T) {
	ca := issueTLSCert(t, tlsTestCert{}, x509.Certificate{IsCA: true})
	otherCA := issueTLSCert(t, tlsTestCert{}, x509.Certificate{IsCA: true})
	intermediate := issueTLSCert(t, ca, x509.Certificate{IsCA: true})
	server := issueTLSCert(t, intermediate, x509.Certificate{
		DNSNames:    []string{"mysql.internal"},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	server.pair.Certificate = append(server.pair.Certificate, intermediate.cert.Raw)
	for _, tc := range []struct {
		name, host, caFile string
		mode               SSLMode
		wantTLSFailure     bool
	}{
		{"CA with hostname mismatch", "wrong.internal", ca.path, SSLVerifyCA, false},
		{"CA with untrusted root", "mysql.internal", otherCA.path, SSLVerifyCA, true},
		{"CA with system roots", "mysql.internal", "", SSLVerifyCA, true},
		{"identity with DNS SAN", "mysql.internal", ca.path, SSLVerifyIdentity, false},
		{"identity with IP SAN", "127.0.0.1", ca.path, SSLVerifyIdentity, false},
		{"identity with hostname mismatch", "wrong.internal", ca.path, SSLVerifyIdentity, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Host: tc.host, SSLMode: tc.mode, SSLCA: tc.caFile}
			serverTLS := &tls.Config{Certificates: []tls.Certificate{server.pair}}
			assertTLSResult(t, tlsTestHandshake(t, cfg, serverTLS), tc.wantTLSFailure)
		})
	}
}

func TestRemoteTLSClientCertificate(t *testing.T) {
	ca := issueTLSCert(t, tlsTestCert{}, x509.Certificate{IsCA: true})
	server := issueTLSCert(t, ca, x509.Certificate{DNSNames: []string{"mysql.internal"}})
	clientTemplate := x509.Certificate{ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	client := issueTLSCert(t, ca, clientTemplate)
	otherCA := issueTLSCert(t, tlsTestCert{}, x509.Certificate{IsCA: true})
	wrongClient := issueTLSCert(t, otherCA, clientTemplate)
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{server.pair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    roots,
	}
	for _, tc := range []struct {
		name           string
		mode           SSLMode
		client         tlsTestCert
		wantTLSFailure bool
	}{
		{"verified", SSLVerifyIdentity, client, false},
		{"required", SSLRequired, client, false},
		{"preferred", SSLPreferred, client, false},
		{"missing", SSLPreferred, tlsTestCert{}, true},
		{"wrong CA", SSLVerifyIdentity, wrongClient, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := Config{Host: "mysql.internal", SSLMode: tc.mode, SSLCA: ca.path, SSLCert: tc.client.path, SSLKey: tc.client.keyPath}
			assertTLSResult(t, tlsTestHandshake(t, cfg, serverTLS), tc.wantTLSFailure)
		})
	}
}

func TestRemoteTLSErrorClassification(t *testing.T) {
	capability := errors.New("the MySQL Server does not support TLS required by the client")
	if !isTLSCapabilityError(fmt.Errorf("readInitialHandshake: %w", capability)) {
		t.Fatal("the capability refusal must trigger the plaintext fallback")
	}
	alert := fmt.Errorf("io.ReadFull(header) failed. err remote error: tls: bad certificate: %w", mysql.ErrBadConn)
	assertTLSResult(t, alert, true)
	if isTLSCapabilityError(fmt.Errorf("ERROR 1045: Access denied for user %q", capability.Error())) {
		t.Fatal("an authentication error containing the capability message triggered fallback")
	}
}

func TestValidateSocketTLS(t *testing.T) {
	for _, mode := range []SSLMode{"", SSLDisabled, SSLPreferred, SSLRequired, SSLVerifyCA} {
		if err := ValidateSocketTLS(mode); err != nil {
			t.Fatalf("ValidateSocketTLS(%q) unexpected error: %v", mode, err)
		}
	}
	err := ValidateSocketTLS(SSLVerifyIdentity)
	if err == nil || !strings.Contains(err.Error(), "verify_identity") || !strings.Contains(err.Error(), "--socket") {
		t.Fatalf("ValidateSocketTLS(verify_identity) = %v, want refusal naming verify_identity and --socket", err)
	}
}

func TestRemoteTLSOverUnixSocket(t *testing.T) {
	ca := issueTLSCert(t, tlsTestCert{}, x509.Certificate{IsCA: true})
	otherCA := issueTLSCert(t, tlsTestCert{}, x509.Certificate{IsCA: true})
	server := issueTLSCert(t, ca, x509.Certificate{
		DNSNames:    []string{"mysql.internal"},
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	})
	clientTemplate := x509.Certificate{ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	client := issueTLSCert(t, ca, clientTemplate)
	wrongClient := issueTLSCert(t, otherCA, clientTemplate)

	if _, err := buildTLSConfig(Config{Socket: "/tmp/mysql.sock", SSLMode: SSLVerifyIdentity, SSLCA: ca.path}); err == nil {
		t.Fatal("buildTLSConfig must reject verify_identity on a Unix socket")
	}
	if cfg, err := buildTLSConfig(Config{Socket: "/tmp/mysql.sock", SSLMode: SSLDisabled}); err != nil || cfg != nil {
		t.Fatalf("disabled on socket = %v, %v; want nil, nil", cfg, err)
	}
	if runtime.GOOS == "windows" {
		return
	}

	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	serverTLS := &tls.Config{Certificates: []tls.Certificate{server.pair}}
	mtlsServer := &tls.Config{
		Certificates: []tls.Certificate{server.pair},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    roots,
	}

	cases := []struct {
		name           string
		cfg            Config
		server         *tls.Config
		wantTLSFailure bool
	}{
		{"preferred", Config{SSLMode: SSLPreferred}, serverTLS, false},
		{"required", Config{SSLMode: SSLRequired}, serverTLS, false},
		{"verify_ca_trusted", Config{SSLMode: SSLVerifyCA, SSLCA: ca.path}, serverTLS, false},
		{"verify_ca_untrusted", Config{SSLMode: SSLVerifyCA, SSLCA: otherCA.path}, serverTLS, true},
		{"mtls_valid", Config{SSLMode: SSLVerifyCA, SSLCA: ca.path, SSLCert: client.path, SSLKey: client.keyPath}, mtlsServer, false},
		{"mtls_missing_client_cert", Config{SSLMode: SSLVerifyCA, SSLCA: ca.path}, mtlsServer, true},
		{"mtls_wrong_client_ca", Config{SSLMode: SSLVerifyCA, SSLCA: ca.path, SSLCert: wrongClient.path, SSLKey: wrongClient.keyPath}, mtlsServer, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assertTLSResult(t, tlsUnixTestHandshake(t, tc.cfg, tc.server), tc.wantTLSFailure)
		})
	}
}

func tlsUnixTestHandshake(t *testing.T, cfg Config, serverTLS *tls.Config) error {
	t.Helper()
	dir, err := os.MkdirTemp("", "bvtls")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	sock := filepath.Join(dir, "m.sock")
	cfg.Socket = sock
	clientTLS, err := buildTLSConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("unix", sock, serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	go func() {
		defer close(done)
		if conn, err := listener.Accept(); err == nil {
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			_, _ = conn.Write([]byte{1})
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := (&tls.Dialer{Config: clientTLS}).DialContext(ctx, "unix", sock)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	deadline, _ := ctx.Deadline()
	_ = conn.SetReadDeadline(deadline)
	var reply [1]byte
	_, err = io.ReadFull(conn, reply[:])
	return err
}

func assertTLSResult(t *testing.T, err error, wantTLSFailure bool) {
	t.Helper()
	if !wantTLSFailure && err != nil {
		t.Fatalf("TLS connection failed: %v", err)
	}
	if wantTLSFailure && (err == nil || classifyOpenError(err) != ReasonTLS || isTLSCapabilityError(err)) {
		t.Fatalf("want a TLS failure without plaintext fallback, got %v", err)
	}
}

func tlsTestHandshake(t *testing.T, cfg Config, serverTLS *tls.Config) error {
	t.Helper()
	clientTLS, err := buildTLSConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	listener, err := tls.Listen("tcp", "127.0.0.1:0", serverTLS)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
	})
	go func() {
		defer close(done)
		if conn, err := listener.Accept(); err == nil {
			defer func() { _ = conn.Close() }()
			_ = conn.SetDeadline(time.Now().Add(5 * time.Second))
			_, _ = conn.Write([]byte{1})
		}
	}()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	conn, err := (&tls.Dialer{Config: clientTLS}).DialContext(ctx, "tcp", listener.Addr().String())
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()
	deadline, _ := ctx.Deadline()
	_ = conn.SetReadDeadline(deadline)
	// TLS 1.3 client certificate alerts can arrive after the client handshake returns.
	var reply [1]byte
	_, err = io.ReadFull(conn, reply[:])
	return err
}

type tlsTestCert struct {
	cert          *x509.Certificate
	key           *ecdsa.PrivateKey
	pair          tls.Certificate
	path, keyPath string
}

func issueTLSCert(t *testing.T, issuer tlsTestCert, template x509.Certificate) tlsTestCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template.SerialNumber, err = rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	// All CAs share a subject so the wrong client certificate is sent and rejected.
	template.Subject = pkix.Name{CommonName: "binlogviz test"}
	template.NotBefore, template.NotAfter = time.Now().Add(-time.Hour), time.Now().Add(time.Hour)
	template.KeyUsage = x509.KeyUsageDigitalSignature
	if template.IsCA {
		template.BasicConstraintsValid = true
		template.KeyUsage |= x509.KeyUsageCertSign
	}
	if issuer.cert == nil {
		issuer.cert, issuer.key = &template, key
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, issuer.cert, &key.PublicKey, issuer.key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path, keyPath := filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	writeTLSPEM(t, path, "CERTIFICATE", der)
	writeTLSPEM(t, keyPath, "EC PRIVATE KEY", keyDER)
	return tlsTestCert{cert: cert, key: key, pair: tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}, path: path, keyPath: keyPath}
}

func writeTLSPEM(t *testing.T, path, kind string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}
