// Copyright (C) 2017 ScyllaDB

package scyllaclient_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient/scyllaclienttest"
	"github.com/scylladb/scylla-manager/v3/swagger/gen/agent/models"
)

type (
	configClientFunc     func(context.Context) (interface{}, error)
	configClientBindFunc func(client *scyllaclient.ConfigClient) configClientFunc
)

func convertString(handler func(ctx context.Context) (string, error)) func(ctx context.Context) (interface{}, error) {
	return func(ctx context.Context) (interface{}, error) {
		out, err := handler(ctx)
		return out, err
	}
}

func convertBool(handler func(ctx context.Context) (bool, error)) func(ctx context.Context) (interface{}, error) {
	return func(ctx context.Context) (interface{}, error) {
		out, err := handler(ctx)
		return out, err
	}
}

func TestClientConfigReturnsResponseFromScylla(t *testing.T) {
	t.Parallel()

	table := []struct {
		Name             string
		ResponseFilePath string
		BindClientFunc   configClientBindFunc
		Golden           interface{}
	}{
		{
			Name:             "Prometheus port",
			ResponseFilePath: "testdata/scylla_api/v2_config_prometheus_port.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.PrometheusPort)
			},
			Golden: "9180",
		},
		{
			Name:             "Prometheus address",
			ResponseFilePath: "testdata/scylla_api/v2_config_prometheus_address.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.PrometheusAddress)
			},
			Golden: "0.0.0.0",
		},
		{
			Name:             "Broadcast address",
			ResponseFilePath: "testdata/scylla_api/v2_config_broadcast_address.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.BroadcastAddress)
			},
			Golden: "192.168.100.100",
		},
		{
			Name:             "Listen address",
			ResponseFilePath: "testdata/scylla_api/v2_config_listen_address.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.ListenAddress)
			},
			Golden: "192.168.100.100",
		},
		{
			Name:             "Broadcast RPC address",
			ResponseFilePath: "testdata/scylla_api/v2_config_broadcast_rpc_address.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.BroadcastRPCAddress)
			},
			Golden: "1.2.3.4",
		},
		{
			Name:             "RPC port",
			ResponseFilePath: "testdata/scylla_api/v2_config_rpc_port.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.RPCPort)
			},
			Golden: "9160",
		},
		{
			Name:             "RPC address",
			ResponseFilePath: "testdata/scylla_api/v2_config_rpc_address.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.RPCAddress)
			},
			Golden: "192.168.100.101",
		},
		{
			Name:             "Native transport port",
			ResponseFilePath: "testdata/scylla_api/v2_config_native_transport_port.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.NativeTransportPort)
			},
			Golden: "9042",
		},
		{
			Name:             "Data directories",
			ResponseFilePath: "testdata/scylla_api/v2_config_data_file_directories.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertString(client.DataDirectory)
			},
			Golden: "/var/lib/scylla/data",
		},
		{
			Name:             "Alternator requires authorization",
			ResponseFilePath: "testdata/scylla_api/v2_config_alternator_enforce_authorization.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertBool(client.AlternatorEnforceAuthorization)
			},
			Golden: true,
		},
		{
			Name:             "UUID-like sstable naming",
			ResponseFilePath: "testdata/scylla_api/v2_config_uuid_sstable_identifiers_enabled.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertBool(client.UUIDSStableIdentifiers)
			},
			Golden: true,
		},
		{
			Name:             "Raft schema enabled",
			ResponseFilePath: "testdata/scylla_api/v2_config_consistent_cluster_management.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertBool(client.ConsistentClusterManagement)
			},
			Golden: true,
		},
		{
			Name:             "Tablets enabled",
			ResponseFilePath: "testdata/scylla_api/v2_config_enable_tablets.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return convertBool(client.EnableTablets)
			},
			Golden: true,
		},
		{
			Name:             "Object storage endpoints",
			ResponseFilePath: "testdata/scylla_api/v2_config_object_storage_endpoints.json",
			BindClientFunc: func(client *scyllaclient.ConfigClient) configClientFunc {
				return func(ctx context.Context) (interface{}, error) {
					ose, err := client.ObjectStorageEndpoints(ctx)
					return ose["s3.us-east-1.amazonaws.com"], err // Need to return comparable type
				}
			},
			Golden: models.ObjectStorageEndpoint{
				AwsRegion: "us-east-1",
				UseHTTPS:  true,
				Name:      "s3.us-east-1.amazonaws.com",
				Port:      9000,
			},
		},
	}

	for i := range table {
		test := table[i]
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()

			client, closeServer := scyllaclienttest.NewFakeScyllaV2Server(t, test.ResponseFilePath)
			defer closeServer()

			testFunc := test.BindClientFunc(client)
			v, err := testFunc(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if v != test.Golden {
				t.Fatalf("Expected %s got %s", test.Golden, v)
			}
		})
	}
}

func TestConfigClientPullsNodeInformationUsingScyllaAPI(t *testing.T) {
	client, closeServer := scyllaclienttest.NewFakeScyllaV2ServerMatching(t,
		scyllaclienttest.MultiPathFileMatcher(
			scyllaclienttest.PathFileMatcher("/v2/config/broadcast_address", "testdata/scylla_api/v2_config_broadcast_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/broadcast_rpc_address", "testdata/scylla_api/v2_config_broadcast_rpc_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/listen_address", "testdata/scylla_api/v2_config_listen_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/native_transport_port", "testdata/scylla_api/v2_config_native_transport_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/native_transport_port_ssl", "testdata/scylla_api/v2_config_native_transport_port_ssl.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/prometheus_address", "testdata/scylla_api/v2_config_prometheus_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/prometheus_port", "testdata/scylla_api/v2_config_prometheus_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/rpc_address", "testdata/scylla_api/v2_config_rpc_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/rpc_port", "testdata/scylla_api/v2_config_rpc_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/data_file_directories", "testdata/scylla_api/v2_config_data_file_directories.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/client_encryption_options", "testdata/scylla_api/v2_config_client_encryption_options.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/authenticator", "testdata/scylla_api/v2_config_authenticator.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_port", "testdata/scylla_api/v2_config_alternator_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_https_port", "testdata/scylla_api/v2_config_alternator_https_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_address", "testdata/scylla_api/v2_config_alternator_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_enforce_authorization", "testdata/scylla_api/v2_config_alternator_enforce_authorization.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/uuid_sstable_identifiers_enabled", "testdata/scylla_api/v2_config_uuid_sstable_identifiers_enabled.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/consistent_cluster_management", "testdata/scylla_api/v2_config_consistent_cluster_management.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/enable_tablets", "testdata/scylla_api/v2_config_enable_tablets.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/object_storage_endpoints", "testdata/scylla_api/v2_config_object_storage_endpoints.json"),
		),
	)
	defer closeServer()

	v, err := client.NodeInfo(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	golden, err := os.ReadFile("testdata/scylla_api/v2_config_node_info.golden.json")
	if err != nil {
		t.Fatal(err)
	}

	var goldenNodeInfo scyllaclient.NodeInfo
	if err := json.Unmarshal(golden, &goldenNodeInfo); err != nil {
		t.Fatal(err)
	}

	diffOpts := []cmp.Option{
		cmpopts.IgnoreFields(scyllaclient.NodeInfo{}, "APIPort"),
	}

	if diff := cmp.Diff(v, &goldenNodeInfo, diffOpts...); diff != "" {
		t.Fatal(diff)
	}
}

func TestConfigOptionIsNotSupported(t *testing.T) {
	client, closeServer := scyllaclienttest.NewFakeScyllaV2ServerMatching(t,
		scyllaclienttest.MultiPathFileMatcher(
			scyllaclienttest.PathFileMatcher("/v2/config/broadcast_address", "testdata/scylla_api/v2_config_broadcast_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/broadcast_rpc_address", "testdata/scylla_api/v2_config_broadcast_rpc_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/listen_address", "testdata/scylla_api/v2_config_listen_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/native_transport_port", "testdata/scylla_api/v2_config_native_transport_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/native_transport_port_ssl", "testdata/scylla_api/v2_config_native_transport_port_ssl.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/prometheus_address", "testdata/scylla_api/v2_config_prometheus_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/prometheus_port", "testdata/scylla_api/v2_config_prometheus_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/rpc_address", "testdata/scylla_api/v2_config_rpc_address.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/rpc_port", "testdata/scylla_api/v2_config_rpc_port.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/data_file_directories", "testdata/scylla_api/v2_config_data_file_directories.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/client_encryption_options", "testdata/scylla_api/v2_config_client_encryption_options.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/authenticator", "testdata/scylla_api/v2_config_authenticator.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_port", "testdata/scylla_api/v2_config_alternator_disabled.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_https_port", "testdata/scylla_api/v2_config_alternator_disabled.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_address", "testdata/scylla_api/v2_config_alternator_disabled.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/alternator_enforce_authorization", "testdata/scylla_api/v2_config_alternator_disabled.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/uuid_sstable_identifiers_enabled", "testdata/scylla_api/v2_config_uuid_sstable_identifiers_enabled.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/consistent_cluster_management", "testdata/scylla_api/v2_config_consistent_cluster_management.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/enable_tablets", "testdata/scylla_api/v2_config_enable_tablets.400.json"),
			scyllaclienttest.PathFileMatcher("/v2/config/object_storage_endpoints", "testdata/scylla_api/v2_config_object_storage_endpoints.400.json"),
		),
	)
	defer closeServer()

	nodeInfo, err := client.NodeInfo(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	golden, err := os.ReadFile("testdata/scylla_api/v2_config_node_info_alternator_disabled.golden.json")
	if err != nil {
		t.Fatal(err)
	}

	var goldenNodeInfo scyllaclient.NodeInfo
	if err := json.Unmarshal(golden, &goldenNodeInfo); err != nil {
		t.Fatal(err)
	}

	diffOpts := []cmp.Option{
		cmpopts.IgnoreFields(scyllaclient.NodeInfo{}, "APIPort"),
	}

	if diff := cmp.Diff(nodeInfo, &goldenNodeInfo, diffOpts...); diff != "" {
		t.Fatal(diff)
	}
}

func TestNodeInfoClientEncryptionEnabled(t *testing.T) {
	t.Parallel()

	table := []struct {
		Enabled string
		Golden  bool
	}{
		{Enabled: "", Golden: false},
		{Enabled: "false", Golden: false},
		{Enabled: "0", Golden: false},
		{Enabled: "true", Golden: true},
		{Enabled: "True", Golden: true},
		{Enabled: "1", Golden: true},
	}

	for _, test := range table {
		t.Run(test.Enabled, func(t *testing.T) {
			t.Parallel()

			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				option := path.Base(r.URL.Path)
				if option != "client_encryption_options" {
					scyllaclienttest.SendFile(t, w, "testdata/scylla_api/v2_config_"+option+".json")
					return
				}
				ceo := scyllaclient.ClientEncryptionOptions{
					Enabled: test.Enabled,
				}
				if err := json.NewEncoder(w).Encode(ceo); err != nil {
					t.Error(err)
				}
			})
			client, closeServer := scyllaclienttest.NewFakeScyllaV2ServerWithHandler(t, h)
			defer closeServer()

			ni, err := client.NodeInfo(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if ni.ClientEncryptionEnabled != test.Golden {
				t.Fatalf("Expected %v got %v", test.Golden, ni.ClientEncryptionEnabled)
			}
		})
	}
}

func TestNodeInfoClientEncryptionRequireAuth(t *testing.T) {
	t.Parallel()

	table := []struct {
		RequireClientAuth string
		Golden            bool
	}{
		{RequireClientAuth: "", Golden: false},
		{RequireClientAuth: "false", Golden: false},
		{RequireClientAuth: "optional", Golden: false},
		{RequireClientAuth: "true", Golden: true},
		{RequireClientAuth: "True", Golden: true},
		{RequireClientAuth: "1", Golden: true},
	}

	for _, test := range table {
		t.Run(test.RequireClientAuth, func(t *testing.T) {
			t.Parallel()

			h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				option := path.Base(r.URL.Path)
				if option != "client_encryption_options" {
					scyllaclienttest.SendFile(t, w, "testdata/scylla_api/v2_config_"+option+".json")
					return
				}
				ceo := scyllaclient.ClientEncryptionOptions{
					Enabled:           "true",
					RequireClientAuth: test.RequireClientAuth,
				}
				if err := json.NewEncoder(w).Encode(ceo); err != nil {
					t.Error(err)
				}
			})
			client, closeServer := scyllaclienttest.NewFakeScyllaV2ServerWithHandler(t, h)
			defer closeServer()

			ni, err := client.NodeInfo(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if ni.ClientEncryptionRequireAuth != test.Golden {
				t.Fatalf("Expected %v got %v", test.Golden, ni.ClientEncryptionRequireAuth)
			}
		})
	}
}

func TestCQLPasswordProtectionEnabled(t *testing.T) {
	t.Parallel()

	table := []struct {
		Authenticator string
		Golden        bool
	}{
		{Authenticator: "AllowAllAuthenticator", Golden: false},
		{Authenticator: "org.apache.cassandra.auth.AllowAllAuthenticator", Golden: false},
		{Authenticator: "PasswordAuthenticator", Golden: true},
		{Authenticator: "org.apache.cassandra.auth.PasswordAuthenticator", Golden: true},
		{Authenticator: "com.scylladb.auth.SaslauthdAuthenticator", Golden: true},
		{Authenticator: "com.scylladb.auth.TransitionalAuthenticator", Golden: true},
		{Authenticator: "CertificateAuthenticator", Golden: false},
		{Authenticator: "com.scylladb.auth.CertificateAuthenticator", Golden: false},
		{Authenticator: "CertificateOrPasswordAuthenticator", Golden: false},
		{Authenticator: "com.scylladb.auth.CertificateOrPasswordAuthenticator", Golden: false},
	}

	for _, test := range table {
		t.Run(test.Authenticator, func(t *testing.T) {
			t.Parallel()

			h := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(test.Authenticator); err != nil {
					t.Error(err)
				}
			})
			client, closeServer := scyllaclienttest.NewFakeScyllaV2ServerWithHandler(t, h)
			defer closeServer()

			v, err := client.CQLPasswordProtectionEnabled(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if v != test.Golden {
				t.Fatalf("Expected %v got %v", test.Golden, v)
			}
		})
	}
}

func TestTextPlainError(t *testing.T) {
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		w.WriteHeader(http.StatusNotFound)
		fmt.Fprint(w, `{"message": "Not found", "code": 404}`)
	})

	client, closeServer := scyllaclienttest.NewFakeScyllaV2ServerWithHandler(t, h)
	defer closeServer()

	_, err := client.ListenAddress(context.Background())
	if err == nil {
		t.Fatalf("ListenAddress() expected error")
	}
	if err.Error() != "agent [HTTP 404] Not found" {
		t.Fatalf("ListenAddress() error %s expected not found", err)
	}
}
