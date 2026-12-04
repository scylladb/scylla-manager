// Copyright (C) 2017 ScyllaDB

package config

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/scylladb/scylla-manager/v3/pkg/util/timeutc"
)

func TestTLSVersionMarshalUnmarshalText(t *testing.T) {
	t.Parallel()

	for _, k := range []TLSVersion{TLSv13, TLSv12} {
		b, err := k.MarshalText()
		if err != nil {
			t.Error(k, err)
		}
		var v TLSVersion
		if err := v.UnmarshalText(b); err != nil {
			t.Error(err)
		}
		if k != v {
			t.Errorf("Got %s, expected %s", v, k)
		}
	}
}

func TestTLSConfigHandshake(t *testing.T) {
	t.Parallel()

	key, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: timeutc.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}

	table := []struct {
		Version     TLSVersion
		Client      *tls.Config
		Fail        bool
		ExpVersion  uint16
		ExpCurveID  tls.CurveID
		ExpCipherID uint16
	}{
		{Version: TLSv13, Client: &tls.Config{}, ExpVersion: tls.VersionTLS13, ExpCurveID: tls.SecP384r1MLKEM1024},
		{Version: TLSv13, Client: &tls.Config{CurvePreferences: []tls.CurveID{tls.CurveP384}}, ExpVersion: tls.VersionTLS13, ExpCurveID: tls.CurveP384},
		{Version: TLSv13, Client: &tls.Config{CurvePreferences: []tls.CurveID{tls.CurveP256}}, Fail: true},
		{Version: TLSv13, Client: &tls.Config{MaxVersion: tls.VersionTLS12}, Fail: true},
		// TLSv1.2 is the compatibility profile: Go default key exchanges and the previous TLS 1.2 suites.
		{Version: TLSv12, Client: &tls.Config{}, ExpVersion: tls.VersionTLS13, ExpCurveID: tls.X25519MLKEM768},
		{Version: TLSv12, Client: &tls.Config{CurvePreferences: []tls.CurveID{tls.CurveP256}}, ExpVersion: tls.VersionTLS13, ExpCurveID: tls.CurveP256},
		{Version: TLSv12, Client: &tls.Config{MaxVersion: tls.VersionTLS12}, ExpVersion: tls.VersionTLS12}, // curve depends on FIPS mode
		{Version: TLSv12, Client: &tls.Config{MaxVersion: tls.VersionTLS12, CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256}}, ExpVersion: tls.VersionTLS12, ExpCipherID: tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256},
		{Version: TLSv12, Client: &tls.Config{MaxVersion: tls.VersionTLS12, CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384}, CurvePreferences: []tls.CurveID{tls.CurveP384}}, ExpVersion: tls.VersionTLS12, ExpCurveID: tls.CurveP384, ExpCipherID: tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384},
	}

	for i := range table {
		test := table[i]
		t.Run(fmt.Sprintf("%s_%d", test.Version, i), func(t *testing.T) {
			t.Parallel()

			srvCfg := test.Version.TLSConfig()
			srvCfg.Certificates = []tls.Certificate{cert}
			cliCfg := test.Client
			cliCfg.InsecureSkipVerify = true

			l, err := tls.Listen("tcp", "127.0.0.1:0", srvCfg)
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close()
			go func() {
				c, err := l.Accept()
				if err != nil {
					return
				}
				_ = c.(*tls.Conn).Handshake()
				c.Close()
			}()
			cli, err := tls.Dial("tcp", l.Addr().String(), cliCfg)
			if cli != nil {
				defer cli.Close()
			}
			if test.Fail {
				if err == nil {
					t.Fatal("expected handshake failure")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			s := cli.ConnectionState()
			if s.Version != test.ExpVersion || (test.ExpCurveID != 0 && s.CurveID != test.ExpCurveID) {
				t.Fatalf("got version %x curve %s, expected %x %s", s.Version, s.CurveID, test.ExpVersion, test.ExpCurveID)
			}
			if test.ExpCipherID != 0 && s.CipherSuite != test.ExpCipherID {
				t.Fatalf("got cipher %s, expected %s", tls.CipherSuiteName(s.CipherSuite), tls.CipherSuiteName(test.ExpCipherID))
			}
		})
	}
}

// TestTLSConfigHTTPServer starts a real HTTPS server for every TLS version and certificate type.
// net/http validates the TLS config for HTTP/2 only in ServeTLS, so tls.Listen alone is not enough.
func TestTLSConfigHTTPServer(t *testing.T) {
	t.Parallel()

	certs := map[string]tls.Certificate{
		"ecdsa-p384": selfSigned(t, mustECDSA(t, elliptic.P384())),
		"ecdsa-p256": selfSigned(t, mustECDSA(t, elliptic.P256())),
		"rsa-2048":   selfSigned(t, mustRSA(t, 2048)),
	}

	for _, v := range []TLSVersion{TLSv13, TLSv12} {
		for name, cert := range certs {
			t.Run(fmt.Sprintf("%s_%s", v, name), func(t *testing.T) {
				t.Parallel()

				cfg := v.TLSConfig()
				cfg.Certificates = []tls.Certificate{cert}
				srv := &http.Server{
					Handler:           http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {}),
					TLSConfig:         cfg,
					ReadHeaderTimeout: time.Second,
				}
				l, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				errCh := make(chan error, 1)
				go func() { errCh <- srv.ServeTLS(l, "", "") }()
				defer srv.Close()

				client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
					TLSClientConfig:   &tls.Config{InsecureSkipVerify: true},
					ForceAttemptHTTP2: true,
				}}
				resp, err := client.Get("https://" + l.Addr().String())
				if err != nil {
					select {
					case serveErr := <-errCh:
						t.Fatalf("server did not start: %v", serveErr)
					default:
					}
					t.Fatal(err)
				}
				resp.Body.Close()
				if resp.TLS.Version != tls.VersionTLS13 {
					t.Errorf("version = %x, expected TLS 1.3", resp.TLS.Version)
				}
				if resp.ProtoMajor != 2 {
					t.Errorf("proto = %s, expected HTTP/2", resp.Proto)
				}
			})
		}
	}
}

func mustECDSA(t *testing.T, c elliptic.Curve) crypto.Signer {
	t.Helper()
	k, err := ecdsa.GenerateKey(c, rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func mustRSA(t *testing.T, bits int) crypto.Signer {
	t.Helper()
	k, err := rsa.GenerateKey(rand.Reader, bits)
	if err != nil {
		t.Fatal(err)
	}
	return k
}

func selfSigned(t *testing.T, key crypto.Signer) tls.Certificate {
	t.Helper()
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: timeutc.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
