// Copyright 2025 The PipeCD Authors.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package stackdriver

import (
	"context"
	"fmt"

	"cloud.google.com/go/auth/credentials"
	"google.golang.org/api/logging/v2"
	"google.golang.org/api/option"

	"github.com/pipe-cd/pipecd/pkg/app/pipedv1/plugin/analysis/analysisprovider/log"
)

const ProviderType = "StackdriverLogging"

// Provider is a client for stackdriver.
type Provider struct {
	entries      *logging.EntriesService
	resourceName string
}

func NewProvider(serviceAccount []byte) (*Provider, error) {
	ctx := context.Background()
	creds, err := credentials.NewCredentialsFromJSON(credentials.ServiceAccount, serviceAccount, &credentials.DetectOptions{
		Scopes: []string{logging.LoggingReadScope},
	})
	if err != nil {
		return nil, fmt.Errorf("load Cloud Logging credentials: %w", err)
	}
	projectID, err := creds.ProjectID(ctx)
	if err != nil {
		return nil, fmt.Errorf("read Cloud Logging project ID: %w", err)
	}
	if projectID == "" {
		return nil, fmt.Errorf("Cloud Logging service account is missing project_id")
	}
	service, err := logging.NewService(ctx, option.WithAuthCredentials(creds))
	if err != nil {
		return nil, fmt.Errorf("create Cloud Logging client: %w", err)
	}
	return &Provider{
		entries:      service.Entries,
		resourceName: "projects/" + projectID,
	}, nil
}

func (p *Provider) Type() string {
	return ProviderType
}

func (p *Provider) Evaluate(ctx context.Context, query string) (bool, string, error) {
	request := &logging.ListLogEntriesRequest{
		ResourceNames: []string{p.resourceName},
		Filter:        query,
		OrderBy:       "timestamp desc",
	}
	foundEntries := false
	for {
		response, err := p.entries.List(request).Fields("entries(severity)", "nextPageToken").Context(ctx).Do()
		if err != nil {
			return false, "", fmt.Errorf("list Cloud Logging entries: %w", err)
		}
		for _, entry := range response.Entries {
			foundEntries = true
			switch entry.Severity {
			case "ERROR", "CRITICAL", "ALERT", "EMERGENCY":
				return false, fmt.Sprintf("found a log entry with severity %s", entry.Severity), nil
			}
		}
		if response.NextPageToken == "" {
			break
		}
		request.PageToken = response.NextPageToken
	}
	if !foundEntries {
		return false, "", log.ErrNoDataFound
	}
	return true, "no error logs found", nil
}
