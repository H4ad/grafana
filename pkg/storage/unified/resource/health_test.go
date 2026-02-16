package resource

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/grafana/dskit/services"

	"github.com/grafana/grafana/pkg/storage/unified/resourcepb"
)

func TestHealthCheck(t *testing.T) {
	t.Run("will return serving response when healthy", func(t *testing.T) {
		stub := &diag{healthResponse: resourcepb.HealthCheckResponse_SERVING}
		svc, err := ProvideHealthService(stub)
		require.NoError(t, err)

		req := &grpc_health_v1.HealthCheckRequest{}
		res, err := svc.Check(context.Background(), req)

		require.NoError(t, err)
		assert.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, res.Status)
	})

	t.Run("will return not serving response when not healthy", func(t *testing.T) {
		stub := &diag{healthResponse: resourcepb.HealthCheckResponse_NOT_SERVING}
		svc, err := ProvideHealthService(stub)
		require.NoError(t, err)

		req := &grpc_health_v1.HealthCheckRequest{}
		res, err := svc.Check(context.Background(), req)

		require.NoError(t, err)
		assert.Equal(t, grpc_health_v1.HealthCheckResponse_NOT_SERVING, res.Status)
	})
}

func TestHealthWatch(t *testing.T) {
	t.Run("watch will return message when called", func(t *testing.T) {
		stub := &diag{healthResponse: resourcepb.HealthCheckResponse_SERVING}
		svc, err := ProvideHealthService(stub)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), svc))
		t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), svc) })

		req := &grpc_health_v1.HealthCheckRequest{}
		stream := &fakeHealthWatchServer{}
		go func() {
			_ = svc.Watch(req, stream)
		}()

		time.Sleep(100 * time.Millisecond)
		err = stream.RecvMsg(nil)
		require.NoError(t, err)
	})

	t.Run("watch will return error when context cancelled", func(t *testing.T) {
		stub := &diag{healthResponse: resourcepb.HealthCheckResponse_NOT_SERVING}
		svc, err := ProvideHealthService(stub)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), svc))
		t.Cleanup(func() { _ = services.StopAndAwaitTerminated(context.Background(), svc) })

		req := &grpc_health_v1.HealthCheckRequest{}
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		stream := &fakeHealthWatchServer{context: ctx}
		err = svc.Watch(req, stream)

		require.Error(t, err)
	})

	t.Run("watch sends NOT_SERVING on shutdown", func(t *testing.T) {
		stub := &diag{healthResponse: resourcepb.HealthCheckResponse_SERVING}
		svc, err := ProvideHealthService(stub)
		require.NoError(t, err)
		require.NoError(t, services.StartAndAwaitRunning(context.Background(), svc))

		req := &grpc_health_v1.HealthCheckRequest{}
		stream := &fakeHealthWatchServer{}
		watchDone := make(chan error, 1)
		go func() {
			watchDone <- svc.Watch(req, stream)
		}()

		// Wait for initial health message
		time.Sleep(100 * time.Millisecond)
		stream.mu.Lock()
		require.Len(t, stream.healthChecks, 1)
		assert.Equal(t, grpc_health_v1.HealthCheckResponse_SERVING, stream.healthChecks[0].Status)
		stream.mu.Unlock()

		// Stop the health service — should trigger NOT_SERVING
		require.NoError(t, services.StopAndAwaitTerminated(context.Background(), svc))

		// Watch should have returned
		select {
		case err := <-watchDone:
			require.NoError(t, err)
		case <-time.After(2 * time.Second):
			t.Fatal("Watch did not return after shutdown")
		}

		// Verify NOT_SERVING was sent
		stream.mu.Lock()
		defer stream.mu.Unlock()
		require.Len(t, stream.healthChecks, 2)
		assert.Equal(t, grpc_health_v1.HealthCheckResponse_NOT_SERVING, stream.healthChecks[1].Status)
	})
}

var _ resourcepb.DiagnosticsServer = &diag{}

type diag struct {
	healthResponse resourcepb.HealthCheckResponse_ServingStatus
	error          error
}

func (s *diag) IsHealthy(ctx context.Context, req *resourcepb.HealthCheckRequest) (*resourcepb.HealthCheckResponse, error) {
	if s.error != nil {
		return nil, s.error
	}

	return &resourcepb.HealthCheckResponse{Status: s.healthResponse}, nil
}

type fakeHealthWatchServer struct {
	mu sync.Mutex
	grpc.ServerStream
	healthChecks []*grpc_health_v1.HealthCheckResponse
	context      context.Context
}

func (f *fakeHealthWatchServer) Send(resp *grpc_health_v1.HealthCheckResponse) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.healthChecks = append(f.healthChecks, resp)
	return nil
}

func (f *fakeHealthWatchServer) RecvMsg(m interface{}) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.healthChecks) == 0 {
		return errors.New("no health checks received")
	}
	f.healthChecks = f.healthChecks[1:]
	return nil
}

func (f *fakeHealthWatchServer) SendMsg(m interface{}) error {
	return errors.New("not implemented")
}

func (f *fakeHealthWatchServer) Context() context.Context {
	if f.context == nil {
		f.context = context.Background()
	}
	return f.context
}
