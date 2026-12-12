/*
Copyright 2022 The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package factory

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/server/v3/embed"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apiserver/pkg/features"
	"k8s.io/apiserver/pkg/storage/etcd3/testserver"
	"k8s.io/apiserver/pkg/storage/storagebackend"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	featuregatetesting "k8s.io/component-base/featuregate/testing"
)

func Test_atomicLastError(t *testing.T) {
	aError := &atomicLastError{err: fmt.Errorf("initial error")}
	// no timestamp is always updated
	aError.Store(errors.New("updated error"), time.Time{})
	err := aError.Load()
	if err.Error() != "updated error" {
		t.Fatalf("Expected: \"updated error\" got: %s", err.Error())
	}
	// update to current time
	now := time.Now()
	aError.Store(errors.New("now error"), now)
	err = aError.Load()
	if err.Error() != "now error" {
		t.Fatalf("Expected: \"now error\" got: %s", err.Error())
	}
	// no update to past time
	past := now.Add(-5 * time.Second)
	aError.Store(errors.New("past error"), past)
	err = aError.Load()
	if err.Error() != "now error" {
		t.Fatalf("Expected: \"now error\" got: %s", err.Error())
	}
}

func TestCompactorSharing(t *testing.T) {
	client := testserver.RunEtcd(t)
	cfg := storagebackend.NewDefaultConfig("/registry", nil)
	cfg.Transport.ServerList = client.Endpoints()

	for _, tt := range []struct {
		name      string
		dedicated bool
		interval  time.Duration
	}{
		{"shared", false, time.Hour},
		{"per resource", true, time.Hour},
		{"disabled", true, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg.CompactionPerResource = tt.dedicated
			cfg.CompactionInterval = tt.interval
			first, stop, err := startCompactor(*cfg, client.Client)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(stop)
			second, stop, err := startCompactor(*cfg, client.Client)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(stop)
			if tt.interval == 0 {
				if first != nil || second != nil {
					t.Fatal("zero compaction interval started a compactor")
				}
			} else if first == nil || second == nil || (first != second) != tt.dedicated {
				t.Errorf("compactors %p and %p, want dedicated=%t", first, second, tt.dedicated)
			}
		})
	}
}

func TestResourceKindMetadata(t *testing.T) {
	featuregatetesting.SetFeatureGateDuringTest(t, utilfeature.DefaultFeatureGate, features.ListFromCacheSnapshot, true)
	var reads, compactors, watches sync.Map
	client := testserver.RunEtcd(t, func(cfg *embed.Config) {
		cfg.GRPCAdditionalServerOptions = append(cfg.GRPCAdditionalServerOptions,
			grpc.ChainUnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
				kinds := metadata.ValueFromIncomingContext(ctx, "resourcekind")
				if info.FullMethod == pb.KV_Txn_FullMethodName && len(kinds) == 1 {
					compactors.Store(kinds[0], true)
				}
				if r, ok := req.(*pb.RangeRequest); ok {
					reads.Store(string(r.Key), kinds)
				}
				return handler(ctx, req)
			}),
			grpc.ChainStreamInterceptor(func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
				kinds := metadata.ValueFromIncomingContext(stream.Context(), "resourcekind")
				if info.FullMethod == pb.Watch_Watch_FullMethodName && len(kinds) == 1 {
					watches.Store(kinds[0], true)
				}
				return handler(srv, stream)
			}),
		)
	})
	cfg := storagebackend.NewDefaultConfig("/registry", nil)
	cfg.Transport.ServerList = client.Endpoints()
	for _, tt := range []struct {
		resource  string
		dedicated bool
		interval  time.Duration
		want      []string
	}{
		{"pods", true, 100 * time.Millisecond, []string{"pods"}},
		{"deployments.apps", true, 100 * time.Millisecond, []string{"deployments.apps"}},
		{"secrets", true, 0, []string{"secrets"}},
		{"services", false, 0, nil},
	} {
		cfg.CompactionPerResource = tt.dedicated
		cfg.CompactionInterval = tt.interval
		resource := schema.ParseGroupResource(tt.resource)
		store, destroy, err := newETCD3Storage(*cfg.ForResource(resource), nil, nil, nil, "/"+resource.Resource)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(destroy)
		if _, err := store.GetCurrentResourceVersion(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, ok := reads.Load("/registry/" + resource.Resource)
		if !ok || !slices.Equal(got.([]string), tt.want) {
			t.Errorf("read for %s received resourcekind %v, want %v", resource, got, tt.want)
		}
	}
	for _, kind := range []string{"pods", "deployments.apps"} {
		err := wait.PollUntilContextTimeout(t.Context(), 10*time.Millisecond, wait.ForeverTestTimeout, true, func(context.Context) (bool, error) {
			_, txn := compactors.Load(kind)
			_, watch := watches.Load(kind)
			return txn && watch, nil
		})
		if err != nil {
			t.Fatalf("waiting for compactor transaction and watch carrying resourcekind %q: %v", kind, err)
		}
	}
}
