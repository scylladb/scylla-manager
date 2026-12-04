// Copyright (C) 2017 ScyllaDB

package config

import (
	"crypto/tls"

	"github.com/pkg/errors"
)

// TLSVersion specifies TLS version and cipher suites providing a human
// friendly way of configuring TLS for HTTPS servers.
// It is based on https://ssl-config.mozilla.org/#server=go.
type TLSVersion string

// TLSVersion enumeration.
const (
	TLSv13 TLSVersion = "TLSv1.3"
	TLSv12 TLSVersion = "TLSv1.2"
)

func (m TLSVersion) MarshalText() (text []byte, err error) {
	return []byte(m), nil
}

func (m *TLSVersion) UnmarshalText(text []byte) error {
	switch TLSVersion(text) {
	case TLSv13:
		*m = TLSv13
	case TLSv12:
		*m = TLSv12
	default:
		return errors.Errorf("unsupported TLS version %q", string(text))
	}

	return nil
}

// CurvePreferences restricts key exchange to P-384, optionally hybrid with ML-KEM-1024 (PRODUCT-892).
// It is used by TLSv13 servers and by SM when connecting to agents.
var CurvePreferences = []tls.CurveID{tls.SecP384r1MLKEM1024, tls.CurveP384}

// TLSConfig returns real TLS config for a given mode.
// TLSv13 is the CNSA profile: TLS 1.3 only, P-384 key exchange.
// TLSv12 is the compatibility profile: it keeps the pre-PRODUCT-892 cipher suites
// and Go's default key exchanges, for clients that can't use TLSv13.
func (m TLSVersion) TLSConfig() *tls.Config {
	var cfg *tls.Config

	switch m {
	case TLSv13:
		cfg = &tls.Config{
			MinVersion:       tls.VersionTLS13,
			CurvePreferences: CurvePreferences,
		}
	case TLSv12:
		cfg = &tls.Config{
			MinVersion: tls.VersionTLS12,
			CipherSuites: []uint16{
				tls.TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
				tls.TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
				tls.TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
				tls.TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305,
				tls.TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305,
			},
		}
	}

	return cfg
}
