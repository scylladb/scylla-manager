// Copyright (C) 2026 ScyllaDB

package cluster

import (
	"maps"
	"strings"
	"testing"

	"github.com/gocql/gocql"
	"github.com/google/go-cmp/cmp"
	"github.com/pkg/errors"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	"github.com/scylladb/scylla-manager/v3/pkg/secrets"
	"github.com/scylladb/scylla-manager/v3/pkg/store"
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

	table := []struct {
		Name          string
		NodeInfo      scyllaclient.NodeInfo
		Authenticator gocql.Authenticator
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
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			cfg := gocql.NewCluster()
			cfg.Authenticator = test.Authenticator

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
