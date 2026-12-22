// Copyright (C) 2017 ScyllaDB

package rclone

import (
	"strings"
	"testing"

	"github.com/rclone/rclone/fs"
)

func TestRegisterS3ProviderSetsS3Options(t *testing.T) {
	InitFsConfig()

	opts := S3Options{
		AccessKeyID:     "a",
		SecretAccessKey: "b",
		Region:          "c",
		Endpoint:        "d",
		Provider:        "Minio",
	}

	if err := RegisterS3Provider(opts); err != nil {
		t.Fatal("RegisterS3Provider() error", err)
	}

	table := []struct {
		Key   string
		Value string
	}{
		{
			Key:   "access_key_id",
			Value: "a",
		},
		{
			Key:   "secret_access_key",
			Value: "b",
		},
		{
			Key:   "region",
			Value: "c",
		},
		{
			Key:   "endpoint",
			Value: "d",
		},
	}

	for _, test := range table {
		if v, _ := fs.ConfigFileGet("s3", test.Key); v != test.Value {
			t.Errorf("ConfigFileGet(%s) = %s, expected %s", test.Key, v, test.Value)
		}
	}
}

func TestRegisterProviderMasksCredentials(t *testing.T) {
	opts := DefaultGlobalOptions()
	opts.LogLevel = fs.LogLevelInfo
	InitFsConfigWithOptions(opts)

	var logged strings.Builder
	oldLogPrint := fs.LogPrint
	fs.LogPrint = func(_ fs.LogLevel, text string) {
		logged.WriteString(text + "\n")
	}
	defer func() {
		fs.LogPrint = oldLogPrint
	}()

	const secret = "credential-value"
	s3Opts := S3Options{Provider: "Minio"}
	gcsOpts := GCSOptions{}
	azureOpts := AzureOptions{}
	for _, s := range SecretOptions(&s3Opts, &gcsOpts, &azureOpts) {
		*s = secret
	}
	if err := RegisterS3Provider(s3Opts); err != nil {
		t.Fatal("RegisterS3Provider() error", err)
	}
	if err := RegisterGCSProvider(gcsOpts); err != nil {
		t.Fatal("RegisterGCSProvider() error", err)
	}
	if err := RegisterAzureProvider(azureOpts); err != nil {
		t.Fatal("RegisterAzureProvider() error", err)
	}

	for _, name := range []string{"s3", "gcs", "azure"} {
		if !strings.Contains(logged.String(), "registered "+name+" provider") {
			t.Errorf("Missing %s provider registration log in %q", name, logged.String())
		}
	}
	if strings.Contains(logged.String(), secret) {
		t.Errorf("Credential logged in %q", logged.String())
	}
}
