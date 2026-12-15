// Copyright (C) 2026 ScyllaDB

package rclone

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/scylladb/scylla-manager/v3/pkg/util/httpx"
)

// TestAWSAPIToken tests that the session token is returned only on OK response from the metadata API.
func TestAWSAPIToken(t *testing.T) {
	testCases := []struct {
		name          string
		statusCode    int
		expectedToken string
		expectedErr   bool
	}{
		{name: "token", statusCode: http.StatusOK, expectedToken: "token"},
		{name: "forbidden", statusCode: http.StatusForbidden, expectedErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			defer func(old http.RoundTripper) { http.DefaultTransport = old }(http.DefaultTransport)
			http.DefaultTransport = httpx.RoundTripperFunc(func(req *http.Request) (*http.Response, error) {
				resp := httpx.MakeResponse(req, tc.statusCode)
				resp.Body = io.NopCloser(strings.NewReader("token"))
				return resp, nil
			})

			token, err := awsAPIToken()
			if (err != nil) != tc.expectedErr {
				t.Fatalf("Expected error: %v, got: %v", tc.expectedErr, err)
			}
			if token != tc.expectedToken {
				t.Fatalf("Expected token %q, got %q", tc.expectedToken, token)
			}
		})
	}
}
