// Copyright (C) 2017 ScyllaDB

package dynamoping

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/scylladb/scylla-manager/v3/pkg/ping"
)

func TestPingTimeout(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()

	done := make(chan struct{})
	defer close(done)

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				select {
				case <-time.After(time.Second):
					return
				case <-done:
					return
				}
			}()
			select {
			case <-done:
				return
			default:
			}
		}
	}()

	config := Config{
		Addr:    "http://" + l.Addr().String(),
		Timeout: 250 * time.Millisecond,
	}

	t.Run("simple", func(t *testing.T) {
		d, err := SimplePing(context.Background(), config)
		if err != ping.ErrTimeout {
			t.Errorf("simplePing() error %s, expected timeout", err)
		}
		if a, b := epsilonRange(config.Timeout); d < a || d > b {
			t.Errorf("simplePing() not within expected time margin %v got %v", config.Timeout, d)
		}
	})

	t.Run("query", func(t *testing.T) {
		d, err := QueryPing(context.Background(), config, "id", "secret")
		if err != ping.ErrTimeout {
			t.Errorf("QueryPing() error %s, expected timeout", err)
		}
		if a, b := epsilonRange(config.Timeout); d < a || d > b {
			t.Errorf("QueryPing() not within expected time margin %v got %v", config.Timeout, d)
		}
	})
}

func TestQueryPing(t *testing.T) {
	const accessKeyID = "id"

	table := []struct {
		Name       string
		StatusCode int
		Body       string
		Golden     error
		GoldenMsg  string
	}{
		{
			Name:       "success",
			StatusCode: http.StatusOK,
			Body:       `{"TableNames":[]}`,
		},
		{
			Name:       "unknown access key ID",
			StatusCode: http.StatusBadRequest,
			Body:       `{"__type":"com.amazonaws.dynamodb.v20120810#UnrecognizedClientException","message":"User not found: id"}`,
			Golden:     ping.ErrUnauthorised,
		},
		{
			Name:       "wrong secret access key",
			StatusCode: http.StatusBadRequest,
			Body:       `{"__type":"com.amazonaws.dynamodb.v20120810#UnrecognizedClientException","message":"wrong signature"}`,
			Golden:     ping.ErrUnauthorised,
		},
		{
			Name:       "other error",
			StatusCode: http.StatusBadRequest,
			Body:       `{"__type":"com.amazonaws.dynamodb.v20120810#ValidationException","message":"validation"}`,
			GoldenMsg:  "ValidationException",
		},
	}

	for _, test := range table {
		t.Run(test.Name, func(t *testing.T) {
			var authorization atomic.Value
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				authorization.Store(r.Header.Get("Authorization"))
				w.Header().Set("Content-Type", "application/x-amz-json-1.0")
				w.WriteHeader(test.StatusCode)
				_, _ = w.Write([]byte(test.Body))
			}))
			defer srv.Close()
			config := Config{
				Addr:    srv.URL,
				Timeout: 5 * time.Second,
			}

			rtt, err := QueryPing(context.Background(), config, accessKeyID, "secret")
			switch {
			case test.GoldenMsg != "":
				if err == nil || !strings.Contains(err.Error(), test.GoldenMsg) {
					t.Fatalf("Expected err containing %q got %v", test.GoldenMsg, err)
				}
			case !errors.Is(err, test.Golden):
				t.Fatalf("Expected err %v got %v", test.Golden, err)
			}
			if rtt == 0 {
				t.Fatal("Expected non-zero RTT")
			}
			if a, _ := authorization.Load().(string); !strings.Contains(a, "Credential="+accessKeyID+"/") {
				t.Fatalf("Expected request signed by %q got Authorization %q", accessKeyID, a)
			}
		})
	}
}

func epsilonRange(d time.Duration) (time.Duration, time.Duration) {
	e := time.Duration(float64(d) * 1.05)
	return d - e, d + e
}
