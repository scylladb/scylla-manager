// Copyright (C) 2026 ScyllaDB

package rclone

import (
	"testing"
)

func TestAzureOptionsAutoFill(t *testing.T) {
	testCases := []struct {
		name   string
		opts   AzureOptions
		useMsi string
	}{
		{
			name:   "nothing set",
			opts:   AzureOptions{},
			useMsi: _true,
		},
		{
			name:   "only account set",
			opts:   AzureOptions{Account: "account"},
			useMsi: _true,
		},
		{
			name:   "account and user-assigned identity set",
			opts:   AzureOptions{Account: "account", MsiClientID: "client"},
			useMsi: _true,
		},
		{
			name:   "account and key set",
			opts:   AzureOptions{Account: "account", Key: "key"},
			useMsi: "",
		},
		{
			name:   "SAS URL set",
			opts:   AzureOptions{SasUrl: "https://account.blob.core.windows.net/container?sig=x"},
			useMsi: "",
		},
		{
			name:   "account and service principal file set",
			opts:   AzureOptions{Account: "account", ServicePrincipalFile: "/etc/azure-principal.json"},
			useMsi: "",
		},
		{
			name:   "emulator enabled",
			opts:   AzureOptions{UseEmulator: _true},
			useMsi: "",
		},
		{
			name:   "emulator disabled",
			opts:   AzureOptions{Account: "account", UseEmulator: _false},
			useMsi: _true,
		},
		{
			name:   "use_msi explicitly disabled",
			opts:   AzureOptions{Account: "account", UseMsi: _false},
			useMsi: _false,
		},
		{
			name:   "use_msi explicitly enabled with key",
			opts:   AzureOptions{Account: "account", Key: "key", UseMsi: _true},
			useMsi: _true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			opts := tc.opts
			opts.AutoFill()
			if opts.UseMsi != tc.useMsi {
				t.Fatalf("UseMsi = %q, expected %q", opts.UseMsi, tc.useMsi)
			}
		})
	}
}
