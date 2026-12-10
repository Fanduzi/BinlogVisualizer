package remote

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
)

// SSLMode is the MySQL --ssl-mode vocabulary.
type SSLMode string

const (
	SSLDisabled       SSLMode = "disabled"
	SSLPreferred      SSLMode = "preferred"
	SSLRequired       SSLMode = "required"
	SSLVerifyCA       SSLMode = "verify_ca"
	SSLVerifyIdentity SSLMode = "verify_identity"
)

// ParseSSLMode validates a --ssl-mode value.
func ParseSSLMode(value string) (SSLMode, error) {
	switch SSLMode(value) {
	case SSLDisabled, SSLPreferred, SSLRequired, SSLVerifyCA, SSLVerifyIdentity:
		return SSLMode(value), nil
	default:
		return "", fmt.Errorf("invalid --ssl-mode %q (allowed: disabled, preferred, required, verify_ca, verify_identity)", value)
	}
}

// ValidateTLSFlags checks certificate flag combinations without opening files.
func ValidateTLSFlags(mode SSLMode, ca, cert, key string) error {
	if (mode == SSLDisabled || mode == "") && (ca != "" || cert != "" || key != "") {
		return fmt.Errorf("--ssl-ca, --ssl-cert, and --ssl-key require a TLS-enabled --ssl-mode")
	}
	if (cert == "") != (key == "") {
		return fmt.Errorf("--ssl-cert and --ssl-key must be provided together")
	}
	return nil
}

// ValidateSocketTLS rejects TLS modes that require TCP hostname verification
// when connecting over a Unix domain socket.
func ValidateSocketTLS(mode SSLMode) error {
	if mode == SSLVerifyIdentity {
		return fmt.Errorf("--ssl-mode verify_identity cannot be used with --socket; use verify_ca, required, preferred, or disabled")
	}
	return nil
}

func buildTLSConfig(cfg Config) (*tls.Config, error) {
	if cfg.Socket != "" {
		if err := ValidateSocketTLS(cfg.SSLMode); err != nil {
			return nil, err
		}
	}
	if err := ValidateTLSFlags(cfg.SSLMode, cfg.SSLCA, cfg.SSLCert, cfg.SSLKey); err != nil {
		return nil, err
	}
	if cfg.SSLMode == SSLDisabled || cfg.SSLMode == "" {
		return nil, nil
	}
	if _, err := ParseSSLMode(string(cfg.SSLMode)); err != nil {
		return nil, err
	}
	tlsConfig := &tls.Config{InsecureSkipVerify: cfg.SSLMode != SSLVerifyIdentity}
	if cfg.SSLCert != "" {
		cert, err := tls.LoadX509KeyPair(cfg.SSLCert, cfg.SSLKey)
		if err != nil {
			return nil, fmt.Errorf("load --ssl-cert/--ssl-key: %w", err)
		}
		tlsConfig.Certificates = []tls.Certificate{cert}
	}
	verifiesServer := cfg.SSLMode == SSLVerifyCA || cfg.SSLMode == SSLVerifyIdentity
	if !verifiesServer && cfg.SSLCA == "" {
		return tlsConfig, nil
	}
	roots, err := rootPool(cfg.SSLCA)
	if err != nil {
		return nil, err
	}
	if verifiesServer {
		if cfg.Socket == "" {
			tlsConfig.ServerName = cfg.Host
		}
		tlsConfig.RootCAs = roots
	}
	if cfg.SSLMode == SSLVerifyCA {
		// Go's built-in TLS verification checks both the chain and hostname.
		tlsConfig.VerifyConnection = func(state tls.ConnectionState) error {
			opts := x509.VerifyOptions{Roots: roots, Intermediates: x509.NewCertPool()}
			for _, cert := range state.PeerCertificates[1:] {
				opts.Intermediates.AddCert(cert)
			}
			if _, err := state.PeerCertificates[0].Verify(opts); err != nil {
				return &tls.CertificateVerificationError{UnverifiedCertificates: state.PeerCertificates, Err: err}
			}
			return nil
		}
	}
	return tlsConfig, nil
}

// rootPool loads --ssl-ca, or the system roots when it is absent. An empty
// --ssl-ca file is an error: silently trusting nothing would fail later with
// a less useful message.
func rootPool(caFile string) (*x509.CertPool, error) {
	if caFile == "" {
		pool, err := x509.SystemCertPool()
		if err != nil || pool == nil {
			pool = x509.NewCertPool()
		}
		return pool, nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read --ssl-ca: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("--ssl-ca %q contains no valid PEM certificate", caFile)
	}
	return pool, nil
}
