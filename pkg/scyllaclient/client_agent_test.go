// Copyright (C) 2026 ScyllaDB

package scyllaclient_test

import (
	"net"
	"testing"

	"github.com/scylladb/scylla-manager/backupspec"
	"github.com/scylladb/scylla-manager/v3/pkg/scyllaclient"
	"github.com/scylladb/scylla-manager/v3/swagger/gen/agent/models"
)

const fallback = "4.3.2.1"

func TestNodeInfoCQLAddr(t *testing.T) {
	t.Parallel()

	table := []struct {
		Name              string
		NodeInfo          *scyllaclient.NodeInfo
		ClusterDisableSSL bool
		GoldenAddress     string
	}{
		{
			Name: "Broadcast RPC address is set",
			NodeInfo: &scyllaclient.NodeInfo{
				BroadcastRPCAddress: "1.2.3.4",
				RPCAddress:          "1.2.3.5",
				ListenAddress:       "1.2.3.6",
				NativeTransportPort: "1234",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.4:1234",
		},
		{
			Name: "RPC address is set",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				RPCAddress:          "1.2.3.5",
				ListenAddress:       "1.2.3.6",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.5:1234",
		},
		{
			Name: "Listen Address is set",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				ListenAddress:       "1.2.3.6",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.6:1234",
		},
		{
			Name: "Fallback is returned when RPC Address is IPv4 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				RPCAddress:          "0.0.0.0",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when RPC Address is IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				RPCAddress:          "::0",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when Listen Address is IPv4 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				ListenAddress:       "0.0.0.0",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when Listen Address is IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				ListenAddress:       "::0",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when RPC Address is compressed IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				RPCAddress:          "::",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when RPC Address is expanded IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				RPCAddress:          "0:0:0:0:0:0:0:0",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when Listen Address is compressed IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				ListenAddress:       "::",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when Listen Address is expanded IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort: "1234",
				ListenAddress:       "0:0:0:0:0:0:0:0",
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
	}

	for i := range table {
		test := table[i]
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()

			addr := test.NodeInfo.CQLAddr(fallback, test.ClusterDisableSSL)
			if addr != test.GoldenAddress {
				t.Errorf("expected %s address, got %s", test.GoldenAddress, addr)
			}
		})
	}
}

func TestNodeInfoCQLSSLAddr(t *testing.T) {
	t.Parallel()

	table := []struct {
		Name              string
		NodeInfo          *scyllaclient.NodeInfo
		ClusterDisableSSL bool
		GoldenAddress     string
	}{
		{
			Name: "Broadcast RPC address is set",
			NodeInfo: &scyllaclient.NodeInfo{
				BroadcastRPCAddress:     "1.2.3.4",
				RPCAddress:              "1.2.3.5",
				ListenAddress:           "1.2.3.6",
				NativeTransportPortSsl:  "1234",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.4:1234",
		},
		{
			Name: "RPC address is set",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPortSsl:  "1234",
				RPCAddress:              "1.2.3.5",
				ListenAddress:           "1.2.3.6",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.5:1234",
		},
		{
			Name: "Listen Address is set",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPortSsl:  "1234",
				ListenAddress:           "1.2.3.6",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.6:1234",
		},
		{
			Name: "Fallback is returned when RPC Address is IPv4 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPortSsl:  "1234",
				RPCAddress:              "0.0.0.0",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when RPC Address is IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPortSsl:  "1234",
				RPCAddress:              "::0",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when Listen Address is IPv4 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPortSsl:  "1234",
				ListenAddress:           "0.0.0.0",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "Fallback is returned when Listen Address is IPv6 zero",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPortSsl:  "1234",
				ListenAddress:           "::0",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     net.JoinHostPort(fallback, "1234"),
		},
		{
			Name: "NativeTransportPort is returned when ssl is disabled on cluster level",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort:     "4321",
				NativeTransportPortSsl:  "1234",
				ListenAddress:           "1.2.3.4",
				ClientEncryptionEnabled: true,
			},
			ClusterDisableSSL: true,
			GoldenAddress:     "1.2.3.4:4321",
		},
		{
			Name: "NativeTransportPort is returned when Node Client Encryption is not enabled",
			NodeInfo: &scyllaclient.NodeInfo{
				NativeTransportPort:     "4321",
				NativeTransportPortSsl:  "1234",
				ListenAddress:           "1.2.3.4",
				ClientEncryptionEnabled: false,
			},
			ClusterDisableSSL: false,
			GoldenAddress:     "1.2.3.4:4321",
		},
	}

	for i := range table {
		test := table[i]
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()

			addr := test.NodeInfo.CQLAddr(fallback, test.ClusterDisableSSL)
			if addr != test.GoldenAddress {
				t.Errorf("expected %s address, got %s", test.GoldenAddress, addr)
			}
		})
	}
}

func TestNodeInfoAlternatorAddr(t *testing.T) {
	t.Parallel()

	const fallback = "192.168.1.1"

	table := []struct {
		Name    string
		Address string
		Golden  string
	}{
		{Name: "IPv4", Address: "1.2.3.4", Golden: "http://1.2.3.4:8000"},
		{Name: "IPv6", Address: "2001:db8::1", Golden: "http://[2001:db8::1]:8000"},
		{Name: "hostname", Address: "node.example.com", Golden: "http://node.example.com:8000"},
		{Name: "empty", Address: "", Golden: "http://192.168.1.1:8000"},
		{Name: "IPv4 zero", Address: "0.0.0.0", Golden: "http://192.168.1.1:8000"},
		{Name: "IPv6 zero", Address: "::0", Golden: "http://192.168.1.1:8000"},
		{Name: "compressed IPv6 zero", Address: "::", Golden: "http://192.168.1.1:8000"},
		{Name: "expanded IPv6 zero", Address: "0:0:0:0:0:0:0:0", Golden: "http://192.168.1.1:8000"},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			t.Parallel()

			ni := &scyllaclient.NodeInfo{
				AlternatorAddress: test.Address,
				AlternatorPort:    "8000",
			}
			if addr := ni.AlternatorAddr(fallback); addr != test.Golden {
				t.Errorf("expected %s address, got %s", test.Golden, addr)
			}
		})
	}
}

func TestScyllaObjectStorageEndpoint(t *testing.T) {
	testCases := []struct {
		name     string
		provider backupspec.Provider
		rclone   models.NodeInfoRcloneBackendConfig
		scylla   []models.ObjectStorageEndpoint
		endpoint string
	}{
		{
			name:     "simple ipv4",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99:9000",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "192.168.200.99",
		},
		{
			name:     "ipv4 no schema no port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "192.168.200.99",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
				},
			},
			endpoint: "192.168.200.99",
		},
		{
			name:     "simple ipv6",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://[2001:0DB9:200::99]:9000",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "2001:0DB9:200::99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "2001:0DB9:200::99",
		},
		{
			name:     "ipv6 no schema no port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "2001:0DB9:200::99",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "2001:0DB9:200::99",
				},
			},
			endpoint: "2001:0DB9:200::99",
		},
		{
			name:     "simple dns",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://s3.us-east-1.amazonaws.com:443",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "s3.us-east-1.amazonaws.com",
					Port:       443,
					UseHTTPS:   true,
				},
			},
			endpoint: "s3.us-east-1.amazonaws.com",
		},
		{
			name:     "dns no schema no port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "s3.us-east-1.amazonaws.com",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "s3.us-east-1.amazonaws.com",
				},
			},
			endpoint: "s3.us-east-1.amazonaws.com",
		},
		{
			name:     "default dns",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "",
					Region:   "us-east-1",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "s3.us-east-1.amazonaws.com",
					Port:       443,
					UseHTTPS:   true,
				},
			},
			endpoint: "s3.us-east-1.amazonaws.com",
		},
		{
			name:     "ipv6 with brackets",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://[2001:0DB9:200::99]:9000",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "[2001:0DB9:200::99]",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "[2001:0DB9:200::99]",
		},
		{
			name:     "ipv6 with mixed brackets no schema no port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "2001:0DB9:200::99",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "[2001:0DB9:200::99]",
				},
			},
			endpoint: "[2001:0DB9:200::99]",
		},
		{
			name:     "missing rclone port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       443,
					UseHTTPS:   true,
				},
			},
			endpoint: "192.168.200.99",
		},
		{
			name:     "missing rclone scheme",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "192.168.200.99:9000",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "192.168.200.99",
		},
		{
			name:     "different name",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.100:9000",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "",
		},
		{
			name:     "different port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99:9001",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "",
		},
		{
			name:     "different scheme",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "http://192.168.200.99:9000",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "",
		},
		{
			name:     "all different",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "http://192.168.200.100:9001",
					Region:   "mock",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "",
		},
		{
			name:     "default gs",
			provider: backupspec.GCS,
			rclone: models.NodeInfoRcloneBackendConfig{
				Gcs: models.NodeInfoRcloneBackendConfigGcs{},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Type: "gs",
					Name: "default",
				},
			},
			endpoint: "default",
		},
		{
			name:     "custom gs",
			provider: backupspec.GCS,
			rclone: models.NodeInfoRcloneBackendConfig{
				Gcs: models.NodeInfoRcloneBackendConfigGcs{
					Endpoint: "https://127.0.0.1:4443",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Type: "gs",
					Name: "https://127.0.0.1:4443",
				},
			},
			endpoint: "https://127.0.0.1:4443",
		},
		{
			name:     "different endpoint gs",
			provider: backupspec.GCS,
			rclone: models.NodeInfoRcloneBackendConfig{
				Gcs: models.NodeInfoRcloneBackendConfigGcs{
					Endpoint: "https://127.0.0.1:4443",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Type: "gs",
					Name: "https://127.0.0.2:4443",
				},
			},
			endpoint: "",
		},
		{
			name:     "multiple endpoints s3",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.100:9000",
					Region:   "mock",
				},
				Gcs: models.NodeInfoRcloneBackendConfigGcs{
					Endpoint: "https://127.0.0.1:4443",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.99",
					Port:       9000,
					UseHTTPS:   true,
				},
				{
					Type: "gs",
					Name: "http://192.168.200.100:9000",
				},
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "192.168.200.100",
					Port:       9000,
					UseHTTPS:   true,
				},
			},
			endpoint: "192.168.200.100",
		},
		{
			name:     "multiple endpoints gs",
			provider: backupspec.GCS,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.100:9000",
					Region:   "mock",
				},
				Gcs: models.NodeInfoRcloneBackendConfigGcs{
					Endpoint: "https://127.0.0.1:4443",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Type: "gs",
					Name: "default",
				},
				{
					AwsRegion:  "mock",
					IamRoleArn: "mock",
					Name:       "127.0.0.1",
					Port:       4443,
					UseHTTPS:   true,
				},
				{
					Type: "gs",
					Name: "https://127.0.0.1:4443",
				},
			},
			endpoint: "https://127.0.0.1:4443",
		},
		{
			name:     "name with scheme and port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://s3.us-east-1.amazonaws.com:443",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "https://s3.us-east-1.amazonaws.com:443",
				},
			},
			endpoint: "https://s3.us-east-1.amazonaws.com:443",
		},
		{
			name:     "name with scheme and default port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://s3.us-east-1.amazonaws.com",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "https://s3.us-east-1.amazonaws.com:443",
				},
			},
			endpoint: "https://s3.us-east-1.amazonaws.com:443",
		},
		{
			name:     "scheme mismatch in name",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99:9000",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "http://192.168.200.99:9000",
				},
			},
			endpoint: "",
		},
		{
			name:     "name with scheme and different port",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99:9000",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "https://192.168.200.99:9001",
				},
			},
			endpoint: "",
		},
		{
			name:     "name with scheme and port ipv6",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://[2001:0DB9:200::99]:9000",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "https://[2001:0DB9:200::99]:9000",
				},
			},
			endpoint: "https://[2001:0DB9:200::99]:9000",
		},
		{
			name:     "both gcs and s3 endpoints",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				Gcs: models.NodeInfoRcloneBackendConfigGcs{
					Endpoint: "http://192.168.200.97:4443",
				},
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99:9000",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "http://192.168.200.97:4443",
					Type: "gs",
				},
				{
					Name: "https://192.168.200.99:9000",
					Type: "s3",
				},
			},
			endpoint: "https://192.168.200.99:9000",
		},
		{
			name:     "both gcs and s3 endpoints (reordered)",
			provider: backupspec.S3,
			rclone: models.NodeInfoRcloneBackendConfig{
				Gcs: models.NodeInfoRcloneBackendConfigGcs{
					Endpoint: "http://192.168.200.97:4443",
				},
				S3: models.NodeInfoRcloneBackendConfigS3{
					Endpoint: "https://192.168.200.99:9000",
				},
			},
			scylla: []models.ObjectStorageEndpoint{
				{
					Name: "https://192.168.200.99:9000",
					Type: "s3",
				},
				{
					Name: "http://192.168.200.97:4443",
					Type: "gs",
				},
			},
			endpoint: "https://192.168.200.99:9000",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ose := make(map[string]models.ObjectStorageEndpoint)
			for _, e := range tc.scylla {
				ose[e.Name] = e
			}
			ni := scyllaclient.NodeInfo{
				RcloneBackendConfig:    tc.rclone,
				ObjectStorageEndpoints: ose,
			}
			endpoint, err := ni.ScyllaObjectStorageEndpoint(tc.provider)
			if tc.endpoint == "" {
				if err == nil {
					t.Fatalf("Expected no matching endpoint and error, got: %v, %v", endpoint, err)
				}
			} else {
				if err != nil {
					t.Fatalf("Expected no error, got: %v", err)
				}
				if tc.endpoint != endpoint {
					t.Fatalf("Expected matching endpoint %q, got %q", tc.endpoint, endpoint)
				}
			}
		})
	}
}

func TestNodeInfoSupportsSkipCleanupAndSkipReshape(t *testing.T) {
	testCases := []struct {
		name          string
		scyllaVersion string
		expected      bool
	}{
		{
			name:          "master version is supported",
			scyllaVersion: "9999.enterprise_dev",
			expected:      true,
		},
		{
			name:          "2025.3.0 is supported",
			scyllaVersion: "2025.3.0",
			expected:      true,
		},
		{
			name:          "2025.2.1 is supported",
			scyllaVersion: "2025.2.1",
			expected:      true,
		},
		{
			name:          "2025.2.0 is not supported",
			scyllaVersion: "2025.2.0",
			expected:      false,
		},
		{
			name:          "2025.1.0 is not supported",
			scyllaVersion: "2025.1.0",
			expected:      false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			ni := scyllaclient.NodeInfo{ScyllaVersion: tc.scyllaVersion}
			supported, err := ni.SupportsSkipCleanupAndSkipReshape()
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}

			if supported != tc.expected {
				t.Fatalf("expected %v, got %v", tc.expected, supported)
			}
		})
	}
}
