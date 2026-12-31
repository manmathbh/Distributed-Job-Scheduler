package worker

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/manmathbh/distributed-job-scheduler/internal/metrics"
	"github.com/manmathbh/distributed-job-scheduler/internal/models"
	"github.com/manmathbh/distributed-job-scheduler/internal/service"
	"github.com/manmathbh/distributed-job-scheduler/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func submitOne(t *testing.T, svc *service.Service) *models.Job {
	t.Helper()
	ctx := context.Background()
	p, err := svc.CreateProject(ctx, "owner", "P", "")
	require.NoError(t, err)
	q, err := svc.CreateQueue(ctx, p.ID, service.QueueConfig{Name: "q", Concurrency: 10, MaxAttempts: 3})
	require.NoError(t, err)
	job, err := svc.SubmitJob(ctx, service.SubmitJobRequest{ProjectID: p.ID, QueueID: q.ID})
	require.NoError(t, err)
	return job
}

// A job that outlasts its lease must not be handed to a second worker.
func TestWorker_RenewsLeaseForLongJob(t *testing.T) {
	st := store.NewMemoryStore()
	svc := service.New(st, metrics.NewRegistry())
	job := submitOne(t, svc)

	const lease = 300 * time.Millisecond
	var runs atomic.Int64
	handler := HandlerFunc(func(ctx context.Context, _ *models.Job) (json.RawMessage, error) {
		runs.Add(1)
		select {
		case <-time.After(4 * lease):
			return json.RawMessage(`{}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, id := range []string{"worker-a", "worker-b"} {
		w := New(st, svc, metrics.NewRegistry(), Config{
			ID: id, PollInterval: 10 * time.Millisecond, LeaseDuration: lease, Handler: handler,
		})
		go func() { _ = w.Run(ctx) }()
	}
	// Recover expired leases the way the scheduler does.
	go func() {
		for ctx.Err() == nil {
			_, _ = st.RecoverExpiredLeases(ctx, time.Now())
			time.Sleep(10 * time.Millisecond)
		}
	}()

	require.Eventually(t, func() bool {
		j, err := st.GetJob(ctx, job.ID)
		return err == nil && j.Status == models.JobStatusCompleted
	}, 5*time.Second, 20*time.Millisecond)
	got, err := st.GetJob(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, 1, got.Attempts)
	assert.EqualValues(t, 1, runs.Load(), "job must run exactly once")
}

// When the lease is lost, the handler is stopped and the job is left to its new owner.
func TestWorker_StopsHandlerWhenLeaseIsLost(t *testing.T) {
	st := store.NewMemoryStore()
	svc := service.New(st, metrics.NewRegistry())
	job := submitOne(t, svc)
	ctx := context.Background()

	const lease = 60 * time.Millisecond
	started := make(chan struct{})
	w := New(st, svc, metrics.NewRegistry(), Config{
		ID: "old", LeaseDuration: lease,
		Handler: HandlerFunc(func(ctx context.Context, _ *models.Job) (json.RawMessage, error) {
			close(started)
			<-ctx.Done()
			return nil, ctx.Err()
		}),
	})
	claimed, err := st.ClaimJob(ctx, job.QueueID, "old", "token-old", lease)
	require.NoError(t, err)
	done := make(chan struct{})
	go func() { defer close(done); w.execute(ctx, claimed) }()
	<-started

	// The scheduler decides the lease expired and another worker takes over.
	n, err := st.RecoverExpiredLeases(ctx, time.Now().Add(2*lease))
	require.NoError(t, err)
	require.Equal(t, 1, n)
	require.Eventually(t, func() bool {
		_, err := st.ClaimJob(ctx, job.QueueID, "new", "token-new", time.Minute)
		return err == nil
	}, 3*time.Second, 10*time.Millisecond)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("handler was not stopped")
	}
	got, err := st.GetJob(ctx, job.ID)
	require.NoError(t, err)
	assert.Equal(t, models.JobStatusClaimed, got.Status)
	assert.Equal(t, "new", *got.WorkerID)
	execs, err := st.ListExecutions(ctx, job.ID)
	require.NoError(t, err)
	require.Len(t, execs, 1)
	assert.Equal(t, models.JobStatusFailed, execs[0].Status)
	assert.Equal(t, "lease lost", execs[0].Error)
}
