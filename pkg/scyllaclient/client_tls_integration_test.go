// Copyright (C) 2026 ScyllaDB

//go:build all || integration

package scyllaclient_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"net"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"testing"

	"github.com/scylladb/go-log"

	"github.com/scylladb/scylla-manager/v3/pkg/config"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils"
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

// TestAgentTLSVersionFallbackIntegration checks agent_client.tls_version.
// SM reaches an agent through a TLS-terminating proxy that supports only TLS 1.2,
// which works only with the TLSv1.2 fallback, and the fallback still uses TLS 1.3
// when the agent is reached directly.
func TestAgentTLSVersionFallbackIntegration(t *testing.T) {
	agentAddr := net.JoinHostPort(ManagedClusterHost(), scyllaclient.DefaultConfig().Port)
	proxyHost, proxyPort := startTLS12OnlyProxy(t, agentAddr)

	testCases := []struct {
		name        string
		description string
		tlsVersion  config.TLSVersion
		expectError bool
	}{
		{
			name:        "default TLSv1.3",
			description: "SM requires TLS 1.3, so the handshake with the TLS 1.2-only proxy fails",
			tlsVersion:  config.TLSv13,
			expectError: true,
		},
		{
			name:        "fallback TLSv1.2",
			description: "SM accepts TLS 1.2, so it reaches the agent through the proxy",
			tlsVersion:  config.TLSv12,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client := newTLSVersionTestClient(t, tc.tlsVersion, proxyHost, proxyPort)
			_, err := client.Ping(context.Background(), proxyHost, 0)
			if tc.expectError && err == nil {
				t.Fatalf("%s: expected ping error", tc.description)
			}
			if !tc.expectError && err != nil {
				t.Fatalf("%s: ping: %v", tc.description, err)
			}
		})
	}

	t.Run("fallback TLSv1.2 still negotiates TLS 1.3 with the agent", func(t *testing.T) {
		conn, err := tls.Dial("tcp", agentAddr, scyllaclient.TransportWithTLSVersion(config.TLSv12).TLSClientConfig.Clone())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if v := conn.ConnectionState().Version; v != tls.VersionTLS13 {
			t.Errorf("version = %x, expected TLS 1.3", v)
		}
	})
}

// startTLS12OnlyProxy starts a TLS-terminating reverse proxy to the agent that supports only TLS 1.2.
func startTLS12OnlyProxy(t *testing.T, agentAddr string) (host, port string) {
	t.Helper()

	proxy := httputil.NewSingleHostReverseProxy(&url.URL{Scheme: "https", Host: agentAddr})
	proxy.Transport = scyllaclient.DefaultTransport()
	srv := httptest.NewUnstartedServer(proxy)
	srv.TLS = &tls.Config{MaxVersion: tls.VersionTLS12}
	srv.StartTLS()
	t.Cleanup(srv.Close)

	host, port, err := net.SplitHostPort(srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return host, port
}

// newTLSVersionTestClient creates a client that reaches the agent API at host:port with the given agent_client.tls_version.
func newTLSVersionTestClient(t *testing.T, v config.TLSVersion, host, port string) *scyllaclient.Client {
	t.Helper()

	cfg := scyllaclient.TestConfig([]string{host}, AgentAuthToken())
	cfg.Port = port
	cfg.TLSVersion = v
	return newTestClient(t, cfg, log.NewDevelopment())
}
