// Copyright (C) 2017 ScyllaDB

package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"math/big"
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
		// TLSv1.2 is only a floor, TLS 1.3 suites are not configurable in Go.
		{Version: TLSv12, Client: &tls.Config{}, ExpVersion: tls.VersionTLS13, ExpCurveID: tls.SecP384r1MLKEM1024},
		{Version: TLSv12, Client: &tls.Config{MaxVersion: tls.VersionTLS12}, ExpVersion: tls.VersionTLS12, ExpCurveID: tls.CurveP384, ExpCipherID: tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384},
		{Version: TLSv12, Client: &tls.Config{MaxVersion: tls.VersionTLS12, CipherSuites: []uint16{tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256}}, Fail: true},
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
			if s.Version != test.ExpVersion || s.CurveID != test.ExpCurveID {
				t.Fatalf("got version %x curve %s, expected %x %s", s.Version, s.CurveID, test.ExpVersion, test.ExpCurveID)
			}
			if test.ExpCipherID != 0 && s.CipherSuite != test.ExpCipherID {
				t.Fatalf("got cipher %s, expected %s", tls.CipherSuiteName(s.CipherSuite), tls.CipherSuiteName(test.ExpCipherID))
			}
		})
	}
}
