package worker

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/manmathbh/distributed-job-scheduler/internal/metrics"
	"github.com/manmathbh/distributed-job-scheduler/internal/models"
	"github.com/manmathbh/distributed-job-scheduler/internal/service"
	"github.com/manmathbh/distributed-job-scheduler/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ctxStore rejects writes on a cancelled context, as PostgreSQL does.
type ctxStore struct{ *store.MemoryStore }

func (s ctxStore) TransitionJob(ctx context.Context, id string, from, to models.JobStatus, token string) (*models.Job, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return s.MemoryStore.TransitionJob(ctx, id, from, to, token)
}

func (s ctxStore) RetryAttempt(ctx context.Context, id, token string, to models.JobStatus, at time.Time, msg string) (*models.Job, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	return s.MemoryStore.RetryAttempt(ctx, id, token, to, at, msg)
}

func (s ctxStore) UpdateExecution(ctx context.Context, e *models.JobExecution) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return s.MemoryStore.UpdateExecution(ctx, e)
}

// runAndShutDown starts a worker, begins shutdown once the handler is running,
// waits for the worker to stop, and returns the job.
func runAndShutDown(t *testing.T, drain time.Duration, handle HandlerFunc) *models.Job {
	t.Helper()
	st := ctxStore{store.NewMemoryStore()}
	svc := service.New(st, metrics.NewRegistry())
	job := submitOne(t, svc)

	started := make(chan struct{})
	w := New(st, svc, metrics.NewRegistry(), Config{
		PollInterval: 5 * time.Millisecond, LeaseDuration: 150 * time.Millisecond, DrainTimeout: drain,
		Handler: HandlerFunc(func(ctx context.Context, j *models.Job) (json.RawMessage, error) {
			close(started)
			return handle(ctx, j)
		}),
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); _ = w.Run(ctx) }()
	<-started
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not shut down")
	}
	n, err := st.RecoverExpiredLeases(context.Background(), time.Now())
	require.NoError(t, err)
	assert.Zero(t, n, "no lease may be left behind")
	got, err := st.GetJob(context.Background(), job.ID)
	require.NoError(t, err)
	return got
}

func TestWorker_ShutdownRecordsFinishedJob(t *testing.T) {
	// Longer than one lease, so renewal must also continue while draining.
	got := runAndShutDown(t, 3*time.Second, func(ctx context.Context, _ *models.Job) (json.RawMessage, error) {
		select {
		case <-time.After(400 * time.Millisecond):
			return json.RawMessage(`{}`), nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	})
	assert.Equal(t, models.JobStatusCompleted, got.Status)
}

func TestWorker_ShutdownRetriesUnfinishedJob(t *testing.T) {
	got := runAndShutDown(t, 50*time.Millisecond, func(ctx context.Context, _ *models.Job) (json.RawMessage, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	})
	assert.Equal(t, models.JobStatusScheduled, got.Status)
	assert.Nil(t, got.ClaimToken)
}
