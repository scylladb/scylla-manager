// Copyright (C) 2017 ScyllaDB

package dynamoping

import (
	"context"
	"crypto/tls"
	"io"
	"net/http"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/pkg/errors"
	"github.com/scylladb/scylla-manager/v3/pkg/ping"
	"github.com/scylladb/scylla-manager/v3/pkg/util/timeutc"
)

// Config specifies the ping configuration, note that timeout is mandatory and
// zero timeout will result in errors.
type Config struct {
	Addr      string
	Timeout   time.Duration
	TLSConfig *tls.Config
}

// SimplePing sends GET request to alternator port and expects 200 response code.
func SimplePing(ctx context.Context, config Config) (rtt time.Duration, err error) {
	t := timeutc.Now()
	defer func() {
		rtt = timeutc.Since(t)
		if rtt >= config.Timeout {
			err = ping.ErrTimeout
		}
	}()

	c := httpClient(config)
	ctx, cancel := context.WithDeadline(ctx, t.Add(config.Timeout))
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, config.Addr, http.NoBody)
	if err != nil {
		return 0, err
	}

	resp, err := c.Do(req)
	if err != nil {
		return 0, err
	}

	defer resp.Body.Close()
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		return 0, err
	}

	if resp.StatusCode != http.StatusOK {
		return 0, errors.Errorf("unexpected response code %d", resp.StatusCode)
	}

	return 0, nil
}

// QueryPing checks if host is available and accepts the credentials,
// it returns RTT and error. Special errors are ErrTimeout and ErrUnauthorised.
// Ping is based on listing tables, which requires authentication,
// but does not require any permissions.
func QueryPing(ctx context.Context, config Config, accessKeyID, secretAccessKey string) (rtt time.Duration, err error) {
	t := timeutc.Now()
	defer func() {
		rtt = timeutc.Since(t)
		var apiErr smithy.APIError
		if rtt >= config.Timeout {
			err = ping.ErrTimeout
		} else if errors.As(err, &apiErr) && apiErr.ErrorCode() == unrecognizedClientCode {
			err = ping.ErrUnauthorised
		}
	}()

	awsCfg := aws.Config{
		BaseEndpoint: aws.String(config.Addr),
		Region:       "scylla",
		HTTPClient:   httpClient(config),
		Credentials: aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
			return aws.Credentials{
				AccessKeyID:     accessKeyID,
				SecretAccessKey: secretAccessKey,
			}, nil
		}),
	}
	client := dynamodb.NewFromConfig(awsCfg)

	ctx, cancel := context.WithDeadline(ctx, t.Add(config.Timeout))
	defer cancel()

	_, err = client.ListTables(ctx, &dynamodb.ListTablesInput{
		Limit: aws.Int32(1),
	})
	if err != nil {
		return 0, err
	}

	return 0, nil
}

// unrecognizedClientCode is returned on unknown access key ID or wrong secret access key.
const unrecognizedClientCode = "UnrecognizedClientException"

func httpClient(config Config) *http.Client {
	// Disable keepalive to kill idle connections immediately.
	t := &http.Transport{
		DisableKeepAlives: true,
	}
	if config.TLSConfig != nil {
		t.TLSClientConfig = config.TLSConfig.Clone()
	}

	return &http.Client{
		Timeout:   config.Timeout,
		Transport: t,
	}
}
