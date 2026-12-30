// Copyright (C) 2026 ScyllaDB

package agent_test

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"gopkg.in/yaml.v2"

	"github.com/scylladb/scylla-manager/v3/pkg/config/agent"
	. "github.com/scylladb/scylla-manager/v3/pkg/testutils"
)

func TestParseConfig(t *testing.T) {
	table := []struct {
		Name   string
		Input  []string
		Golden string
	}{
		{
			Name:   "basic",
			Input:  []string{"./testdata/basic.input.yaml"},
			Golden: "./testdata/basic.golden.yaml",
		},
		{
			Name:   "scylla overwrite",
			Input:  []string{"./testdata/scylla_overwrite.input.yaml"},
			Golden: "./testdata/scylla_overwrite.golden.yaml",
		},
		{
			Name:   "scylla overwrite multiple files",
			Input:  []string{"./testdata/basic.input.yaml", "./testdata/scylla_overwrite.input.yaml"},
			Golden: "./testdata/scylla_overwrite.golden.yaml",
		},
		{
			Name:   "auth token overwrite",
			Input:  []string{"./testdata/auth_token_overwrite.input.yaml"},
			Golden: "./testdata/auth_token_overwrite.golden.yaml",
		},
		{
			Name:   "https overwrite",
			Input:  []string{"./testdata/https_overwrite.input.yaml"},
			Golden: "./testdata/https_overwrite.golden.yaml",
		},
		{
			Name:   "debug overwrite",
			Input:  []string{"./testdata/debug_overwrite.input.yaml"},
			Golden: "./testdata/debug_overwrite.golden.yaml",
		},
		{
			Name:   "prometheus overwrite",
			Input:  []string{"./testdata/prometheus_overwrite.input.yaml"},
			Golden: "./testdata/prometheus_overwrite.golden.yaml",
		},
		{
			Name:   "structs empty",
			Input:  []string{"./testdata/structs_empty.input.yaml"},
			Golden: "./testdata/structs_empty.golden.yaml",
		},
		{
			Name:   "multiple cpus",
			Input:  []string{"./testdata/multiple_cpus.input.yaml"},
			Golden: "./testdata/multiple_cpus.golden.yaml",
		},
		{
			Name:   "gcs endpoint",
			Input:  []string{"./testdata/gcs_endpoint.input.yaml"},
			Golden: "./testdata/gcs_endpoint.golden.yaml",
		},
		{
			Name:   "localstorage backup provider",
			Input:  []string{"./testdata/localstorage.input.yaml"},
			Golden: "./testdata/localstorage.golden.yaml",
		},
	}

	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "prometheus_port"):
			fmt.Fprint(w, 9180)
		case strings.HasSuffix(r.URL.Path, "listen_address"):
			fmt.Fprint(w, `"192.168.100.11"`)
		case strings.HasSuffix(r.URL.Path, "prometheus_address"):
			fmt.Fprint(w, `"192.168.100.11"`)
		case strings.HasSuffix(r.URL.Path, "data_file_directories"):
			fmt.Fprint(w, `["/var/lib/scylla/data"]`)
		}
	}))

	l, err := net.Listen("tcp", "127.0.0.1:10000")
	if err != nil {
		t.Skip("Failed to start test server at port 10000", err)
	}

	s.Listener = l
	s.Start()
	defer s.Close()

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			c, err := agent.ParseConfigFiles(test.Input)
			if err != nil {
				t.Fatal(err)
			}
			if err := agent.EnrichConfigFromAPI(context.Background(), net.JoinHostPort(c.Scylla.APIAddress, c.Scylla.APIPort), &c); err != nil {
				t.Fatal(err)
			}
			buf := bytes.Buffer{}
			if err := yaml.NewEncoder(&buf).Encode(c); err != nil {
				t.Fatal(err)
			}

			if UpdateGoldenFiles() {
				if err := os.WriteFile(test.Golden, buf.Bytes(), 0o666); err != nil {
					t.Error(err)
				}
			}

			golden, err := os.ReadFile(test.Golden)
			if err != nil {
				t.Fatal(test.Golden, err)
			}

			if diff := cmp.Diff(buf.Bytes(), golden); diff != "" {
				t.Fatal(test.Golden, diff)
			}
		})
	}
}

func TestObfuscate(t *testing.T) {
	const secret = "credential-value"

	c := agent.DefaultConfig()
	c.AuthToken = secret
	c.S3.AccessKeyID = secret
	c.S3.SecretAccessKey = secret
	c.S3.SseCustomerKey = secret
	c.S3.SessionToken = secret
	c.GCS.Token = secret
	c.GCS.ClientSecret = secret
	c.GCS.ServiceAccountCredentials = secret
	c.Azure.Key = secret
	c.Azure.SasUrl = secret

	buf := bytes.Buffer{}
	if err := yaml.NewEncoder(&buf).Encode(agent.Obfuscate(c)); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), secret) {
		t.Fatalf("Secret not obfuscated in %s", buf.String())
	}
}
