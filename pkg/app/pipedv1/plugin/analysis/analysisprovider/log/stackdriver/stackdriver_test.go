// Copyright 2027 The PipeCD Authors.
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
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/api/logging/v2"
	"google.golang.org/api/option"

	"github.com/pipe-cd/pipecd/pkg/app/pipedv1/plugin/analysis/analysisprovider/log"
)

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

func TestProviderEvaluate(t *testing.T) {
	t.Parallel()

	const (
		query   = `resource.type="k8s_container"`
		project = "projects/test-project"
	)
	tests := []struct {
		name      string
		status    int
		pages     []string
		wantOK    bool
		wantCause string
		wantErr   string
	}{
		{
			name:      "entries below error severity pass",
			pages:     []string{`{"entries":[{}, {"severity":"WARNING"}]}`},
			wantOK:    true,
			wantCause: "no error logs found",
		},
		{
			name:      "critical entry after an empty page fails",
			pages:     []string{`{"nextPageToken":"next"}`, `{"entries":[{"severity":"CRITICAL"}]}`},
			wantCause: "found a log entry with severity CRITICAL",
		},
		{
			name:  "no matching entries",
			pages: []string{`{}`},
		},
		{
			name:    "API failure",
			status:  http.StatusForbidden,
			pages:   []string{`{"error":{"message":"permission denied"}}`},
			wantErr: "permission denied",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			page := 0
			client := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
				require.Equal(t, http.MethodPost, r.Method)
				require.Equal(t, "/v2/entries:list", r.URL.Path)
				var request logging.ListLogEntriesRequest
				require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
				require.Equal(t, query, request.Filter)
				require.Equal(t, []string{project}, request.ResourceNames)
				if page == 0 {
					require.Empty(t, request.PageToken)
				} else {
					require.Equal(t, "next", request.PageToken)
				}
				require.Less(t, page, len(tt.pages))
				body := tt.pages[page]
				page++
				status := tt.status
				if status == 0 {
					status = http.StatusOK
				}
				return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body))}, nil
			})}
			service, err := logging.NewService(t.Context(), option.WithHTTPClient(client))
			require.NoError(t, err)
			provider := &Provider{entries: service.Entries, resourceName: project}
			ok, reason, err := provider.Evaluate(t.Context(), query)
			require.Equal(t, len(tt.pages), page)
			require.Equal(t, tt.wantOK, ok)
			require.Equal(t, tt.wantCause, reason)
			switch {
			case tt.wantErr != "":
				require.ErrorContains(t, err, tt.wantErr)
			case reason == "":
				require.ErrorIs(t, err, log.ErrNoDataFound)
			default:
				require.NoError(t, err)
			}
		})
	}
}

func TestProviderEvaluateCanceled(t *testing.T) {
	t.Parallel()

	client := &http.Client{Transport: roundTripper(func(r *http.Request) (*http.Response, error) {
		return nil, r.Context().Err()
	})}
	service, err := logging.NewService(t.Context(), option.WithHTTPClient(client))
	require.NoError(t, err)
	provider := &Provider{entries: service.Entries, resourceName: "projects/test-project"}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	ok, _, err := provider.Evaluate(ctx, "")
	require.False(t, ok)
	require.ErrorIs(t, err, context.Canceled)
}
