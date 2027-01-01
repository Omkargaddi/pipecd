// Copyright 2024 The PipeCD Authors.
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

package grpcapi

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.uber.org/mock/gomock"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/pipe-cd/pipecd/pkg/app/server/service/pipedservice"
	"github.com/pipe-cd/pipecd/pkg/cache"
	"github.com/pipe-cd/pipecd/pkg/cache/cachetest"
	"github.com/pipe-cd/pipecd/pkg/datastore"
	"github.com/pipe-cd/pipecd/pkg/datastore/datastoretest"
	"github.com/pipe-cd/pipecd/pkg/model"
	"github.com/pipe-cd/pipecd/pkg/rpc/rpcauth"
)

func TestValidateAppBelongsToPiped(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		pipedID  string
		app      *model.Application
		storeErr error
		wantCode codes.Code
	}{
		{
			name:     "valid owner",
			pipedID:  "pipedID",
			app:      &model.Application{PipedId: "pipedID"},
			wantCode: codes.OK,
		},
		{
			name:     "invalid owner",
			pipedID:  "wrong",
			app:      &model.Application{PipedId: "pipedID"},
			wantCode: codes.PermissionDenied,
		},
		{
			name:     "application not found",
			pipedID:  "pipedID",
			storeErr: datastore.ErrNotFound,
			wantCode: codes.NotFound,
		},
		{
			name:     "datastore error",
			pipedID:  "pipedID",
			storeErr: errors.New("datastore unavailable"),
			wantCode: codes.Internal,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			store := datastoretest.NewMockApplicationStore(gomock.NewController(t))
			store.EXPECT().Get(ctx, "appID").Return(tt.app, tt.storeErr)
			api := &PipedAPI{applicationStore: store}
			err := api.validateAppBelongsToPiped(ctx, "appID", tt.pipedID)
			assert.Equal(t, tt.wantCode, status.Code(err))
		})
	}
}

func TestValidateAppBelongsToPipedAfterReassignment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := datastoretest.NewMockApplicationStore(gomock.NewController(t))
	pipedID := "old-piped"
	store.EXPECT().Get(ctx, "appID").DoAndReturn(func(context.Context, string) (*model.Application, error) {
		return &model.Application{PipedId: pipedID}, nil
	}).Times(3)
	api := &PipedAPI{applicationStore: store}

	assert.NoError(t, api.validateAppBelongsToPiped(ctx, "appID", "old-piped"))

	pipedID = "new-piped"
	assert.Equal(t, codes.PermissionDenied, status.Code(api.validateAppBelongsToPiped(ctx, "appID", "old-piped")))
	assert.NoError(t, api.validateAppBelongsToPiped(ctx, "appID", "new-piped"))
}

type acceptingPipedTokenVerifier struct{}

func (acceptingPipedTokenVerifier) Verify(context.Context, string, string, string) error {
	return nil
}

func TestGetApplicationMostRecentDeployment(t *testing.T) {
	t.Parallel()
	store := datastoretest.NewMockApplicationStore(gomock.NewController(t))
	deployment := &model.ApplicationDeploymentReference{DeploymentId: "deploymentID"}
	store.EXPECT().Get(gomock.Any(), "appID").Return(&model.Application{
		PipedId:                          "pipedID",
		MostRecentlySuccessfulDeployment: deployment,
	}, nil).Times(2)
	api := &PipedAPI{applicationStore: store}
	interceptor := rpcauth.PipedTokenUnaryServerInterceptor(acceptingPipedTokenVerifier{}, zap.NewNop())
	req := &pipedservice.GetApplicationMostRecentDeploymentRequest{
		ApplicationId: "appID",
		Status:        model.DeploymentStatus_DEPLOYMENT_SUCCESS,
	}
	call := func(pipedID string) (any, error) {
		ctx := metadata.NewIncomingContext(t.Context(), metadata.Pairs("authorization", "PIPED-TOKEN "+rpcauth.MakePipedToken("projectID", pipedID, "key")))
		return interceptor(ctx, req, nil, func(ctx context.Context, _ any) (any, error) {
			return api.GetApplicationMostRecentDeployment(ctx, req)
		})
	}

	resp, err := call("pipedID")
	assert.NoError(t, err)
	assert.Equal(t, &pipedservice.GetApplicationMostRecentDeploymentResponse{Deployment: deployment}, resp)
	_, err = call("other-piped")
	assert.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestValidateDeploymentBelongsToPiped(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	ctx := t.Context()

	tests := []struct {
		name                 string
		deploymentID         string
		pipedID              string
		deploymentPipedCache cache.Cache
		deploymentStore      datastore.DeploymentStore
		wantErr              bool
	}{
		{
			name:         "valid with cached value",
			deploymentID: "deploymentID",
			pipedID:      "pipedID",
			deploymentPipedCache: func() cache.Cache {
				c := cachetest.NewMockCache(ctrl)
				c.EXPECT().
					Get("deploymentID").Return("pipedID", nil)
				return c
			}(),
			wantErr: false,
		},
		{
			name:         "invalid with cached value",
			deploymentID: "deploymentID",
			pipedID:      "wrong",
			deploymentPipedCache: func() cache.Cache {
				c := cachetest.NewMockCache(ctrl)
				c.EXPECT().
					Get("deploymentID").Return("pipedID", nil)
				return c
			}(),
			wantErr: true,
		},
		{
			name:         "valid with stored value",
			deploymentID: "deploymentID",
			pipedID:      "pipedID",
			deploymentPipedCache: func() cache.Cache {
				c := cachetest.NewMockCache(ctrl)
				c.EXPECT().
					Get("deploymentID").Return("", errors.New("not found"))
				c.EXPECT().
					Put("deploymentID", "pipedID").Return(nil)
				return c
			}(),
			deploymentStore: func() datastore.DeploymentStore {
				s := datastoretest.NewMockDeploymentStore(ctrl)
				s.EXPECT().
					Get(gomock.Any(), "deploymentID").Return(&model.Deployment{PipedId: "pipedID"}, nil)
				return s
			}(),
			wantErr: false,
		},
		{
			name:         "invalid with stored value",
			deploymentID: "deploymentID",
			pipedID:      "wrong",
			deploymentPipedCache: func() cache.Cache {
				c := cachetest.NewMockCache(ctrl)
				c.EXPECT().
					Get("deploymentID").Return("", errors.New("not found"))
				c.EXPECT().
					Put("deploymentID", "pipedID").Return(nil)
				return c
			}(),
			deploymentStore: func() datastore.DeploymentStore {
				s := datastoretest.NewMockDeploymentStore(ctrl)
				s.EXPECT().
					Get(gomock.Any(), "deploymentID").Return(&model.Deployment{PipedId: "pipedID"}, nil)
				return s
			}(),
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := &PipedAPI{
				deploymentPipedCache: tt.deploymentPipedCache,
				deploymentStore:      tt.deploymentStore,
			}
			err := api.validateDeploymentBelongsToPiped(ctx, tt.deploymentID, tt.pipedID)
			assert.Equal(t, tt.wantErr, err != nil)
		})
	}
}
