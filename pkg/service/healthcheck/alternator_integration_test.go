// Copyright (C) 2026 ScyllaDB

//go:build all || integration

package healthcheck

import (
	"context"
	"testing"
	"time"

	"github.com/scylladb/go-log"
	"github.com/scylladb/scylla-manager/v3/pkg/metrics"
	"github.com/scylladb/scylla-manager/v3/pkg/schema/table"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	"github.com/scylladb/scylla-manager/v3/pkg/secrets"
	"github.com/scylladb/scylla-manager/v3/pkg/service/cluster"
	"github.com/scylladb/scylla-manager/v3/pkg/service/configcache"
	"github.com/scylladb/scylla-manager/v3/pkg/store"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils/db"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils/testconfig"
	"go.uber.org/zap/zapcore"
)

// Test cluster is expected to enforce Alternator authorization.
func TestStatusAlternatorCredentialsIntegration(t *testing.T) {
	ctx := context.Background()
	logger := log.NewDevelopmentWithLevel(zapcore.InfoLevel).Named("healthcheck")

	TryUnblockAlternator(t, ManagedClusterHosts(), IsSSLEnabled())

	session := CreateScyllaManagerDBSession(t)
	secretsStore := store.NewTableStore(session, table.Secrets)
	clusterSvc, err := cluster.NewService(session, metrics.NewClusterMetrics(), secretsStore, scyllaclient.DefaultTimeoutConfig(),
		15*time.Minute, log.NewDevelopment())
	if err != nil {
		t.Fatal(err)
	}
	c := &cluster.Cluster{
		Host:      ManagedClusterHost(),
		AuthToken: AgentAuthToken(),
	}
	clusterWithSSL(t, c, IsSSLEnabled())
	if err := clusterSvc.PutCluster(ctx, c); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := clusterSvc.DeleteCluster(context.Background(), c.ID); err != nil {
			t.Errorf("delete test cluster: %v", err)
		}
		clusterSvc.Close()
	})

	scyllaClientProvider := newTestClientProvider(t, NewHackableRoundTripper(scyllaclient.DefaultTransport()), logger)
	client, err := scyllaClientProvider(ctx, c.ID)
	if err != nil {
		t.Fatal(err)
	}
	clusterSession := CreateSession(t, client)

	const noPermissionsRole = "healthcheck_no_permissions"
	superuserID, superuserSecret := GetAlternatorCreds(t, clusterSession, "")
	noPermissionsID, noPermissionsSecret := GetAlternatorCreds(t, clusterSession, noPermissionsRole)
	t.Cleanup(func() {
		ExecStmt(t, clusterSession, "DROP ROLE IF EXISTS "+noPermissionsRole)
	})

	configCacheSvc := configcache.NewService(configcache.DefaultConfig(), clusterSvc, scyllaClientProvider,
		secretsStore, logger.Named("config-cache"))
	configCacheSvc.Init(ctx)
	s, err := NewService(DefaultConfig(), scyllaClientProvider, secretsStore, clusterSvc.GetClusterByID, configCacheSvc, logger)
	if err != nil {
		t.Fatal(err)
	}

	table := []struct {
		Name            string
		AccessKeyID     string
		SecretAccessKey string
		Golden          string
	}{
		{
			Name:   "no credentials",
			Golden: statusUp,
		},
		{
			Name:            "superuser credentials",
			AccessKeyID:     superuserID,
			SecretAccessKey: superuserSecret,
			Golden:          statusUp,
		},
		{
			Name:            "credentials without permissions",
			AccessKeyID:     noPermissionsID,
			SecretAccessKey: noPermissionsSecret,
			Golden:          statusUp,
		},
		{
			Name:            "unknown access key ID",
			AccessKeyID:     "healthcheck_unknown",
			SecretAccessKey: superuserSecret,
			Golden:          statusUnauthorized,
		},
		{
			Name:            "wrong secret access key",
			AccessKeyID:     superuserID,
			SecretAccessKey: noPermissionsSecret,
			Golden:          statusUnauthorized,
		},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			if test.AccessKeyID != "" {
				creds := &secrets.AlternatorCreds{
					ClusterID:       c.ID,
					AccessKeyID:     test.AccessKeyID,
					SecretAccessKey: test.SecretAccessKey,
				}
				if err := secretsStore.Put(creds); err != nil {
					t.Fatal(err)
				}
				defer func() {
					if err := secretsStore.Delete(creds); err != nil {
						t.Fatal(err)
					}
				}()
			}

			status, err := s.Status(ctx, c.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(status) != len(ManagedClusterHosts()) {
				t.Fatalf("Expected status of %d nodes got %d", len(ManagedClusterHosts()), len(status))
			}
			for _, ns := range status {
				if ns.AlternatorStatus != test.Golden {
					t.Errorf("Expected node %s Alternator status %s got %s (%s)", ns.Host, test.Golden, ns.AlternatorStatus, ns.AlternatorCause)
				}
			}
		})
	}
}
