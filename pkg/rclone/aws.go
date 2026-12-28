// Copyright (C) 2017 ScyllaDB

package rclone

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"time"

	"github.com/pkg/errors"
	"github.com/rclone/rclone/fs"
)

// awsRegionFromMetadataAPI uses instance metadata API v2 to fetch region of the
// running instance see https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/instancedata-data-retrieval.html
// Returns empty string if region can't be obtained for whatever reason.
// Fallbacks to IMDSv1 if the session token cannot be obtained.
func awsRegionFromMetadataAPI() string {
	region, err := awsRegionFromMetadata()
	if err != nil {
		// The agent always registers the s3 provider, also on GCP, Azure and
		// on-premise machines where this lookup is expected to fail.
		// Logging it as an error misleads users of other providers.
		fs.Infof(nil, "Could not get AWS region from instance metadata, "+
			"this is expected when not running on AWS, set region in the s3 section "+
			"of the agent config if you back up to S3: %v", err)
	}
	return region
}

func awsRegionFromMetadata() (string, error) {
	const docURL = "http://169.254.169.254/latest/dynamic/instance-identity/document"

	// Step 1: Request an IMDSv2 session token
	token, err := awsAPIToken()
	// fallback to IMDSv1 when error on token retrieval
	if err != nil {
		fs.Debugf(nil, "Falling back to IMDSv1: %v", err)
		token = ""
	}

	// Step 2: Use the session token to retrieve instance metadata
	reqMetadata, err := http.NewRequestWithContext(context.Background(), http.MethodGet, docURL, http.NoBody)
	if err != nil {
		return "", errors.Wrap(err, "create metadata request")
	}
	if token != "" {
		reqMetadata.Header.Set("X-Aws-Ec2-Metadata-Token", token)
	}

	metadataClient := http.Client{
		Timeout: 2 * time.Second,
	}
	resMetadata, err := metadataClient.Do(reqMetadata)
	if err != nil {
		return "", errors.Wrap(err, "fetch instance identity")
	}
	defer resMetadata.Body.Close()

	if resMetadata.StatusCode != http.StatusOK {
		return "", errors.Errorf("fetch instance identity: unexpected status %s", resMetadata.Status)
	}

	metadata := struct {
		Region string `json:"region"`
	}{}
	if err := json.NewDecoder(resMetadata.Body).Decode(&metadata); err != nil {
		return "", errors.Wrap(err, "parse instance region")
	}

	return metadata.Region, nil
}

func awsAPIToken() (string, error) {
	const tokenURL = "http://169.254.169.254/latest/api/token"

	reqToken, err := http.NewRequestWithContext(context.Background(), http.MethodPut, tokenURL, http.NoBody)
	if err != nil {
		return "", errors.Wrap(err, "create token request")
	}
	reqToken.Header.Set("X-Aws-Ec2-Metadata-Token-Ttl-Seconds", "21600")
	tokenClient := http.Client{
		Timeout: 2 * time.Second,
	}
	resToken, err := tokenClient.Do(reqToken)
	if err != nil {
		return "", errors.Wrap(err, "IMDSv2 failed to fetch session token")
	}
	defer resToken.Body.Close()

	if resToken.StatusCode != http.StatusOK {
		return "", errors.Errorf("failed to retrieve session token: unexpected status %s", resToken.Status)
	}
	token, err := io.ReadAll(resToken.Body)
	if err != nil {
		return "", errors.Wrap(err, "failed to read session token")
	}
	return string(token), nil
}
