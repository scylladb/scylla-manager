// Copyright (C) 2026 ScyllaDB

//go:build all || integration

package scyllaclient_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"net"
	"testing"

	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils/testconfig"
)

// TestAgentTLSProfileIntegration checks the TLS profile negotiated between
// SM and agents running with the default tls_version and the auto-generated certificate.
func TestAgentTLSProfileIntegration(t *testing.T) {
	addr := net.JoinHostPort(ManagedClusterHost(), scyllaclient.DefaultConfig().Port)

	dial := func(t *testing.T, cfg *tls.Config) (tls.ConnectionState, error) {
		t.Helper()
		conn, err := tls.Dial("tcp", addr, cfg)
		if err != nil {
			return tls.ConnectionState{}, err
		}
		defer conn.Close()
		return conn.ConnectionState(), nil
	}

	t.Run("SM transport negotiates TLS 1.3 with P-384 and no HelloRetryRequest", func(t *testing.T) {
		s, err := dial(t, scyllaclient.DefaultTransport().TLSClientConfig.Clone())
		if err != nil {
			t.Fatal(err)
		}
		if s.Version != tls.VersionTLS13 {
			t.Errorf("version = %x, expected TLS 1.3", s.Version)
		}
		if s.CurveID != tls.SecP384r1MLKEM1024 {
			t.Errorf("curve = %s, expected %s", s.CurveID, tls.SecP384r1MLKEM1024)
		}
		if s.HelloRetryRequest {
			t.Error("expected no HelloRetryRequest")
		}
	})

	t.Run("auto-generated agent certificate is ECDSA P-384 / SHA-384", func(t *testing.T) {
		s, err := dial(t, scyllaclient.DefaultTransport().TLSClientConfig.Clone())
		if err != nil {
			t.Fatal(err)
		}
		cert := s.PeerCertificates[0]
		if pub, ok := cert.PublicKey.(*ecdsa.PublicKey); !ok || pub.Curve != elliptic.P384() {
			t.Errorf("public key = %T, expected ECDSA P-384", cert.PublicKey)
		}
		if cert.SignatureAlgorithm != x509.ECDSAWithSHA384 {
			t.Errorf("signature = %s, expected ECDSA-SHA384", cert.SignatureAlgorithm)
		}
	})

	t.Run("agent rejects TLS 1.2 clients", func(t *testing.T) {
		if _, err := dial(t, &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS12}); err == nil {
			t.Fatal("expected handshake failure")
		}
	})

	t.Run("agent rejects P-256 and X25519 key exchange", func(t *testing.T) {
		cfg := &tls.Config{InsecureSkipVerify: true, CurvePreferences: []tls.CurveID{tls.CurveP256, tls.X25519}}
		if _, err := dial(t, cfg); err == nil {
			t.Fatal("expected handshake failure")
		}
	})
}
