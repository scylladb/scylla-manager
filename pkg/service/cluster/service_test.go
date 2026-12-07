// Copyright (C) 2026 ScyllaDB

package cluster

import (
	"bytes"
	"crypto/tls"
	"encoding/pem"
	"maps"
	"strings"
	"testing"

	"github.com/gocql/gocql"
	"github.com/google/go-cmp/cmp"
	"github.com/pkg/errors"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	"github.com/scylladb/scylla-manager/v3/pkg/secrets"
	"github.com/scylladb/scylla-manager/v3/pkg/store"
	"github.com/scylladb/scylla-manager/v3/pkg/testutils/testcert"
	"github.com/scylladb/scylla-manager/v3/pkg/util"
	"github.com/scylladb/scylla-manager/v3/pkg/util/uuid"
)

// memStore is an in-memory secrets store.
type memStore map[string][]byte

var _ store.Store = memStore{}

func memStoreKey(e store.Entry) string {
	clusterID, key := e.Key()
	return clusterID.String() + "/" + key
}

func (s memStore) Put(e store.Entry) error {
	v, err := e.MarshalBinary()
	if err != nil {
		return err
	}
	s[memStoreKey(e)] = v
	return nil
}

func (s memStore) Get(e store.Entry) error {
	v, ok := s[memStoreKey(e)]
	if !ok {
		return util.ErrNotFound
	}
	return e.UnmarshalBinary(v)
}

func (s memStore) Check(e store.Entry) (bool, error) {
	_, ok := s[memStoreKey(e)]
	return ok, nil
}

func (s memStore) Delete(e store.Entry) error {
	delete(s, memStoreKey(e))
	return nil
}

func (s memStore) DeleteAll(clusterID uuid.UUID) error {
	maps.DeleteFunc(s, func(k string, _ []byte) bool {
		return strings.HasPrefix(k, clusterID.String()+"/")
	})
	return nil
}

func TestExtendClusterConfigWithAuthentication(t *testing.T) {
	clusterID := uuid.MustRandom()
	creds := &secrets.CQLCreds{
		ClusterID: clusterID,
		Username:  "user",
		Password:  "password",
	}

	table := []struct {
		Name   string
		Creds  *secrets.CQLCreds
		Golden gocql.Authenticator
	}{
		{
			Name: "no creds",
		},
		{
			Name:  "creds",
			Creds: creds,
			Golden: gocql.PasswordAuthenticator{
				Username: creds.Username,
				Password: creds.Password,
			},
		},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			s := &Service{secretsStore: memStore{}}
			if test.Creds != nil {
				if err := s.secretsStore.Put(test.Creds); err != nil {
					t.Fatal(err)
				}
			}
			cfg := gocql.NewCluster()

			if err := s.extendClusterConfigWithAuthentication(clusterID, cfg); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(test.Golden, cfg.Authenticator); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestExplainSessionError(t *testing.T) {
	sessionErr := errors.New("session error")
	authenticator := gocql.PasswordAuthenticator{Username: "user", Password: "password"}
	noCert := &gocql.SslOptions{Config: &tls.Config{}}
	cert := &gocql.SslOptions{Config: &tls.Config{Certificates: make([]tls.Certificate, 1)}}

	table := []struct {
		Name          string
		NodeInfo      scyllaclient.NodeInfo
		Authenticator gocql.Authenticator
		SslOpts       *gocql.SslOptions
		Golden        error
	}{
		{
			Name: "nothing required",
		},
		{
			Name:     "creds required, not set",
			NodeInfo: scyllaclient.NodeInfo{CqlPasswordProtected: true},
			Golden:   ErrNoCQLCredentials,
		},
		{
			Name:          "creds required, set",
			NodeInfo:      scyllaclient.NodeInfo{CqlPasswordProtected: true},
			Authenticator: authenticator,
		},
		{
			Name:     "cert required, not set",
			NodeInfo: scyllaclient.NodeInfo{ClientEncryptionRequireAuth: true},
			SslOpts:  noCert,
			Golden:   ErrNoTLSIdentity,
		},
		{
			Name:     "cert required, set",
			NodeInfo: scyllaclient.NodeInfo{ClientEncryptionRequireAuth: true},
			SslOpts:  cert,
		},
		{
			Name:     "cert required, TLS not used",
			NodeInfo: scyllaclient.NodeInfo{ClientEncryptionRequireAuth: true},
		},
		{
			Name:     "creds and cert required, not set",
			NodeInfo: scyllaclient.NodeInfo{CqlPasswordProtected: true, ClientEncryptionRequireAuth: true},
			SslOpts:  noCert,
			Golden:   ErrNoCQLCredentials,
		},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			cfg := gocql.NewCluster()
			cfg.Authenticator = test.Authenticator
			cfg.SslOpts = test.SslOpts

			err := explainSessionError(sessionErr, &test.NodeInfo, cfg)
			if !errors.Is(err, sessionErr) {
				t.Fatalf("Expected err to wrap %v got %v", sessionErr, err)
			}
			if test.Golden == nil {
				if err != sessionErr {
					t.Fatalf("Expected unchanged err got %v", err)
				}
				return
			}
			if !errors.Is(err, test.Golden) {
				t.Fatalf("Expected err %v got %v", test.Golden, err)
			}
		})
	}
}

func TestCQLTLSConfig(t *testing.T) {
	clusterID := uuid.MustRandom()
	cert, key := testcert.NewCA(t).Issue(t)
	identity := &secrets.TLSIdentity{
		ClusterID:  clusterID,
		Cert:       cert,
		PrivateKey: key,
	}

	table := []struct {
		Name       string
		Identity   *secrets.TLSIdentity
		GoldenCert []byte
	}{
		{
			Name: "no identity",
		},
		{
			Name:       "identity",
			Identity:   identity,
			GoldenCert: cert,
		},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			secretsStore := memStore{}
			if test.Identity != nil {
				if err := secretsStore.Put(test.Identity); err != nil {
					t.Fatal(err)
				}
			}

			cfg, err := CQLTLSConfig(secretsStore, clusterID)
			if err != nil {
				t.Fatal(err)
			}
			assertPresentedCert(t, cfg.Certificates, test.GoldenCert)
		})
	}
}

func assertPresentedCert(t *testing.T, certs []tls.Certificate, goldenPEM []byte) {
	t.Helper()

	if goldenPEM == nil {
		if len(certs) != 0 {
			t.Fatalf("Expected no client certificate got %d", len(certs))
		}
		return
	}
	if len(certs) != 1 {
		t.Fatalf("Expected a single client certificate got %d", len(certs))
	}
	golden, _ := pem.Decode(goldenPEM)
	if !bytes.Equal(certs[0].Certificate[0], golden.Bytes) {
		t.Fatal("Unexpected client certificate")
	}
}
