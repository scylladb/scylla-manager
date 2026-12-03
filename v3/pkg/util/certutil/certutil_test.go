// Copyright (C) 2017 ScyllaDB

package certutil

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"testing"
	"time"
)

func TestGenerateSelfSignedCertificate(t *testing.T) {
	cert, err := GenerateSelfSignedCertificate([]string{"localhost"})
	if err != nil {
		t.Fatalf("generateX509KeyPair() error %s", err)
	}

	x, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	if pub, ok := x.PublicKey.(*ecdsa.PublicKey); !ok || pub.Curve != elliptic.P384() {
		t.Fatalf("expected ECDSA P-384 key, got %T", x.PublicKey)
	}
	if x.SignatureAlgorithm != x509.ECDSAWithSHA384 {
		t.Fatalf("expected ECDSA-SHA384 signature, got %s", x.SignatureAlgorithm)
	}

	s := http.Server{
		Addr: "localhost:0",
		TLSConfig: &tls.Config{
			Certificates: []tls.Certificate{cert},
		},
	}

	time.AfterFunc(250*time.Millisecond, func() {
		s.Close()
	})

	if err := s.ListenAndServeTLS("", ""); err != nil && err != http.ErrServerClosed {
		t.Fatalf("ListenAndServe() error %s", err)
	}
}
