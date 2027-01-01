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

package trigger

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/pipe-cd/pipecd/pkg/app/server/service/pipedservice"
	config "github.com/pipe-cd/pipecd/pkg/configv1"
	"github.com/pipe-cd/pipecd/pkg/git"
	"github.com/pipe-cd/pipecd/pkg/git/gittest"
	"github.com/pipe-cd/pipecd/pkg/model"
)

type testSyncAPI struct {
	apiClient
	createErr error
}

func (a *testSyncAPI) CreateDeployment(context.Context, *pipedservice.CreateDeploymentRequest, ...grpc.CallOption) (*pipedservice.CreateDeploymentResponse, error) {
	return &pipedservice.CreateDeploymentResponse{}, a.createErr
}

func (a *testSyncAPI) CreateDeploymentChain(context.Context, *pipedservice.CreateDeploymentChainRequest, ...grpc.CallOption) (*pipedservice.CreateDeploymentChainResponse, error) {
	return &pipedservice.CreateDeploymentChainResponse{}, a.createErr
}

func (*testSyncAPI) ReportApplicationSyncState(context.Context, *pipedservice.ReportApplicationSyncStateRequest, ...grpc.CallOption) (*pipedservice.ReportApplicationSyncStateResponse, error) {
	return &pipedservice.ReportApplicationSyncStateResponse{}, nil
}

func (*testSyncAPI) ReportApplicationMostRecentDeployment(context.Context, *pipedservice.ReportApplicationMostRecentDeploymentRequest, ...grpc.CallOption) (*pipedservice.ReportApplicationMostRecentDeploymentResponse, error) {
	return &pipedservice.ReportApplicationMostRecentDeploymentResponse{}, nil
}

type discardTriggerNotifications struct{}

func (discardTriggerNotifications) Notify(model.NotificationEvent) {}

func TestReportSyncCommandFailures(t *testing.T) {
	const appConfig = `apiVersion: pipecd.dev/v1beta1
kind: Application
spec:
  name: app
  trigger:
    onChain:
      disabled: false
`
	const chainConfig = appConfig + `  postSync:
    chain:
      applications:
        - name: next-app
`
	tests := []struct {
		name       string
		config     string
		remote     string
		createErr  error
		wantReason string
	}{
		{name: "load config", wantReason: "Unable to load application configuration"},
		{name: "build deployment", config: appConfig, remote: "invalid remote", wantReason: "Unable to build deployment"},
		{
			name:       "deployment rejected",
			config:     appConfig,
			createErr:  status.Error(codes.InvalidArgument, "invalid deployment"),
			wantReason: "Unable to create deployment",
		},
		{
			name:       "deployment chain rejected",
			config:     chainConfig,
			createErr:  status.Error(codes.PermissionDenied, "cannot create deployment chain"),
			wantReason: "Unable to create deployment chain",
		},
		{
			name:      "deployment creation unavailable",
			config:    appConfig,
			createErr: status.Error(codes.Unavailable, "control plane unavailable"),
		},
		{
			name:      "deployment chain creation timed out",
			config:    chainConfig,
			createErr: status.Error(codes.DeadlineExceeded, "creation deadline exceeded"),
		},
		{
			name:      "deployment chain creation returned internal error",
			config:    chainConfig,
			createErr: status.Error(codes.Internal, "failed to create commands for the deployment chain"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, kind := range []model.TriggerKind{model.TriggerKind_ON_COMMAND, model.TriggerKind_ON_CHAIN} {
				t.Run(kind.String(), func(t *testing.T) {
					dir := t.TempDir()
					if tt.config != "" {
						require.NoError(t, os.WriteFile(filepath.Join(dir, model.DefaultApplicationConfigFilename), []byte(tt.config), 0600))
					}
					attempts := 1
					if tt.wantReason == "" {
						attempts = 2
					}
					repo := gittest.NewMockRepo(gomock.NewController(t))
					repo.EXPECT().GetClonedBranch().Return("main").Times(attempts)
					repo.EXPECT().Pull(gomock.Any(), "main").Return(nil).Times(attempts)
					repo.EXPECT().GetLatestCommit(gomock.Any()).Return(git.Commit{Hash: "head"}, nil).Times(attempts)
					repo.EXPECT().GetPath().Return(dir).Times(attempts)
					api := &testSyncAPI{createErr: tt.createErr}
					trigger, err := NewTrigger(api, nil, nil, nil, discardTriggerNotifications{}, &config.PipedSpec{}, 0, zap.NewNop())
					require.NoError(t, err)
					trigger.gitRepos["repo"] = repo
					app := &model.Application{
						Id:   "app",
						Kind: model.ApplicationKind_KUBERNETES,
						GitPath: &model.ApplicationGitPath{
							ConfigFilename: model.DefaultApplicationConfigFilename,
							Repo:           &model.ApplicationGitRepository{Remote: "https://github.com/example/repo"},
						},
					}
					if tt.remote != "" {
						app.GitPath.Repo.Remote = tt.remote
					}
					command := &model.Command{Id: "command"}
					switch kind {
					case model.TriggerKind_ON_COMMAND:
						command.Type = model.Command_SYNC_APPLICATION
						command.SyncApplication = &model.Command_SyncApplication{}
					case model.TriggerKind_ON_CHAIN:
						command.Type = model.Command_CHAIN_SYNC_APPLICATION
						command.ChainSyncApplication = &model.Command_ChainSyncApplication{}
					}
					var reports []model.CommandStatus
					var resultMetadata map[string]string
					report := func(_ context.Context, status model.CommandStatus, metadata map[string]string, _ []byte) error {
						reports = append(reports, status)
						resultMetadata = metadata
						return nil
					}

					candidates := []candidate{{
						application: app,
						kind:        kind,
						command:     model.ReportableCommand{Command: command, Report: report},
					}}
					require.NoError(t, trigger.checkRepoCandidates(t.Context(), "repo", candidates))
					if tt.wantReason != "" {
						assert.Equal(t, []model.CommandStatus{model.CommandStatus_COMMAND_FAILED}, reports)
						assert.Equal(t, tt.wantReason, resultMetadata[model.MetadataKeyCommandFailureReason])
						return
					}

					assert.Empty(t, reports)
					api.createErr = nil
					require.NoError(t, trigger.checkRepoCandidates(t.Context(), "repo", candidates))
					assert.Equal(t, []model.CommandStatus{model.CommandStatus_COMMAND_SUCCEEDED}, reports)
					assert.NotEmpty(t, resultMetadata[model.MetadataKeyTriggeredDeploymentID])
				})
			}
		})
	}
}
