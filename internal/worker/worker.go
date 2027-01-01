package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/manmathbh/distributed-job-scheduler/internal/id"
	"github.com/manmathbh/distributed-job-scheduler/internal/metrics"
	"github.com/manmathbh/distributed-job-scheduler/internal/models"
	"github.com/manmathbh/distributed-job-scheduler/internal/service"
	"github.com/manmathbh/distributed-job-scheduler/internal/store"
)

// Handler executes a single claimed job. It should be idempotent; delivery is
// at-least-once and a job may be re-executed after a lease expiry.
type Handler interface {
	Handle(ctx context.Context, job *models.Job) (json.RawMessage, error)
}

// HandlerFunc adapts a function to the Handler interface.
type HandlerFunc func(ctx context.Context, job *models.Job) (json.RawMessage, error)

func (f HandlerFunc) Handle(ctx context.Context, job *models.Job) (json.RawMessage, error) {
	return f(ctx, job)
}

// EchoHandler returns the job payload as the result, recording a log line.
func EchoHandler(logger *log.Logger) HandlerFunc {
	return func(ctx context.Context, job *models.Job) (json.RawMessage, error) {
		if logger != nil {
			logger.Printf("worker: executing job %s (type=%s queue=%s attempt=%d)", job.ID, job.Type, job.QueueID, job.Attempts)
		}
		return job.Payload, nil
	}
}

// Config configures a Worker.
type Config struct {
	ID                string
	ProjectID         string
	Concurrency       int
	PollInterval      time.Duration
	LeaseDuration     time.Duration
	HeartbeatInterval time.Duration
	DrainTimeout      time.Duration // how long running jobs may finish after shutdown starts
	Handler           Handler
	Logger            *log.Logger
}

// Worker polls queues, atomically claims jobs, executes them concurrently,
// sends heartbeats, and shuts down gracefully.
type Worker struct {
	cfg     Config
	store   store.Store
	service *service.Service
	metrics *metrics.Registry
	logger  *log.Logger

	running atomic.Int64
	mu      sync.Mutex
	claimed map[string]struct{}
}

// New constructs a Worker with sensible defaults.
func New(st store.Store, svc *service.Service, m *metrics.Registry, cfg Config) *Worker {
	if cfg.ID == "" {
		host, _ := os.Hostname()
		cfg.ID = fmt.Sprintf("worker-%s-%s", host, id.New()[:8])
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 4
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 500 * time.Millisecond
	}
	if cfg.LeaseDuration <= 0 {
		cfg.LeaseDuration = 30 * time.Second
	}
	if cfg.HeartbeatInterval <= 0 {
		cfg.HeartbeatInterval = 10 * time.Second
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = 20 * time.Second
	}
	if cfg.Handler == nil {
		cfg.Handler = EchoHandler(cfg.Logger)
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	return &Worker{
		cfg:     cfg,
		store:   st,
		service: svc,
		metrics: m,
		logger:  cfg.Logger,
		claimed: make(map[string]struct{}),
	}
}

// ID returns the worker identifier.
func (w *Worker) ID() string { return w.cfg.ID }

// recordTimeout bounds how long Run waits for interrupted jobs to be recorded.
const recordTimeout = 5 * time.Second

// Run starts the worker and blocks until it has shut down. It registers the
// worker, sends heartbeats, and processes jobs concurrently.
//
// When ctx is cancelled the worker stops claiming and lets running jobs finish
// for up to DrainTimeout. Handlers still running after that are cancelled, and
// their jobs are recorded as failed so they can be retried.
func (w *Worker) Run(ctx context.Context) error {
	if err := w.register(ctx); err != nil {
		return fmt.Errorf("register worker: %w", err)
	}
	w.logger.Printf("worker %s started (concurrency=%d)", w.cfg.ID, w.cfg.Concurrency)

	// Running jobs, their leases and heartbeats outlive ctx while draining.
	jobsCtx, stopJobs := context.WithCancel(context.WithoutCancel(ctx))
	defer stopJobs()

	var wg sync.WaitGroup
	sem := make(chan struct{}, w.cfg.Concurrency)

	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		w.heartbeatLoop(jobsCtx)
	}()

	poll := time.NewTicker(w.cfg.PollInterval)
	defer poll.Stop()

	for {
		select {
		case <-ctx.Done():
			// Stop claiming; let in-flight jobs finish (bounded).
			done := make(chan struct{})
			go func() { wg.Wait(); close(done) }()
			select {
			case <-done:
			case <-time.After(w.cfg.DrainTimeout):
				w.logger.Printf("worker %s: drain timed out, cancelling running jobs", w.cfg.ID)
				stopJobs()
				select {
				case <-done:
				case <-time.After(recordTimeout):
					w.logger.Printf("worker %s: some jobs did not stop in time", w.cfg.ID)
				}
			}
			stopJobs()
			<-heartbeatDone
			w.logger.Printf("worker %s stopped", w.cfg.ID)
			return ctx.Err()
		case <-poll.C:
			if ctx.Err() != nil {
				continue // shutting down: do not claim more work
			}
			select {
			case sem <- struct{}{}:
				wg.Add(1)
				go func() {
					defer wg.Done()
					defer func() { <-sem }()
					w.processOne(jobsCtx)
				}()
			default:
				// Concurrency limit reached.
			}
		}
	}
}

func (w *Worker) register(ctx context.Context) error {
	now := time.Now()
	worker := &models.Worker{
		ID:            w.cfg.ID,
		ProjectID:     w.cfg.ProjectID,
		Hostname:      hostname(),
		Status:        models.WorkerStatusActive,
		Concurrency:   w.cfg.Concurrency,
		LastHeartbeat: now,
		StartedAt:     now,
		LastSeenAt:    now,
	}
	return w.store.RegisterWorker(ctx, worker)
}

func (w *Worker) heartbeatLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.HeartbeatInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.store.Heartbeat(ctx, w.cfg.ID, int(w.running.Load()), time.Now()); err != nil {
				w.logger.Printf("worker %s: heartbeat failed: %v", w.cfg.ID, err)
			}
		}
	}
}

func (w *Worker) processOne(ctx context.Context) {
	queues, err := w.store.ListQueues(ctx, w.cfg.ProjectID)
	if err != nil {
		return
	}
	for _, q := range queues {
		if q.Status != models.QueueStatusActive {
			continue
		}
		claimToken := id.New()
		job, err := w.store.ClaimJob(ctx, q.ID, w.cfg.ID, claimToken, w.cfg.LeaseDuration)
		if err != nil {
			if err == store.ErrNoJobs || err == store.ErrNotFound {
				continue
			}
			w.logger.Printf("worker %s: claim from queue %s: %v", w.cfg.ID, q.ID, err)
			return
		}
		w.metrics.IncClaims()
		w.execute(ctx, job)
		return
	}
}

func (w *Worker) execute(ctx context.Context, job *models.Job) {
	w.running.Add(1)
	defer w.running.Add(-1)

	w.appendLog(ctx, job, "info", fmt.Sprintf("claimed by worker %s (attempt %d)", w.cfg.ID, job.Attempts))

	exec, err := w.service.RecordExecutionStart(ctx, job)
	if err != nil {
		w.logger.Printf("worker %s: start job %s: %v", w.cfg.ID, job.ID, err)
		return
	}
	started := time.Now()
	jobCtx, stopRenewing := w.keepLease(ctx, job)
	result, handleErr := w.cfg.Handler.Handle(jobCtx, job)
	lost := stopRenewing()
	// Record the outcome even if the job was cancelled by a shutdown.
	ctx = context.WithoutCancel(ctx)
	if lost {
		// Another worker may own the job now, so only close this execution record.
		w.appendLog(ctx, job, "error", fmt.Sprintf("attempt %d stopped: lease lost", job.Attempts))
		now := time.Now()
		exec.Status = models.JobStatusFailed
		exec.CompletedAt = &now
		exec.DurationMS = now.Sub(started).Milliseconds()
		exec.Error = "lease lost"
		if err := w.store.UpdateExecution(ctx, exec); err != nil {
			w.logger.Printf("worker %s: record lost lease for job %s: %v", w.cfg.ID, job.ID, err)
		}
		return
	}

	if handleErr != nil {
		w.appendLog(ctx, job, "error", fmt.Sprintf("attempt %d failed: %v", job.Attempts, handleErr))
		if err := w.service.FailJob(ctx, job, exec, handleErr.Error()); err != nil {
			w.logger.Printf("worker %s: fail job %s: %v", w.cfg.ID, job.ID, err)
		}
		return
	}

	w.appendLog(ctx, job, "info", fmt.Sprintf("attempt %d completed in %s", job.Attempts, time.Since(started)))
	if err := w.service.CompleteJob(ctx, job, exec, result); err != nil {
		w.logger.Printf("worker %s: complete job %s: %v", w.cfg.ID, job.ID, err)
	}
}

// keepLease renews the job's lease until the returned stop function is called,
// so a job can safely run for longer than one lease. If the lease is lost, the
// returned context is cancelled to stop the handler, and stop reports true.
func (w *Worker) keepLease(ctx context.Context, job *models.Job) (context.Context, func() bool) {
	jobCtx, cancel := context.WithCancel(ctx)
	if job.ClaimToken == nil {
		return jobCtx, func() bool { cancel(); return false }
	}
	lost := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		// Three tries per lease leaves room for a failed renewal.
		ticker := time.NewTicker(max(w.cfg.LeaseDuration/3, time.Millisecond))
		defer ticker.Stop()
		for {
			select {
			case <-jobCtx.Done():
				return
			case <-ticker.C:
				err := w.store.RenewLease(jobCtx, job.ID, *job.ClaimToken, w.cfg.LeaseDuration)
				if errors.Is(err, store.ErrConflict) {
					w.logger.Printf("worker %s: lost lease on job %s", w.cfg.ID, job.ID)
					lost = true
					cancel()
					return
				}
				if err != nil && jobCtx.Err() == nil {
					w.logger.Printf("worker %s: renew lease on job %s: %v", w.cfg.ID, job.ID, err)
				}
			}
		}
	}()
	return jobCtx, func() bool {
		cancel()
		<-done
		return lost
	}
}

func (w *Worker) appendLog(ctx context.Context, job *models.Job, level, msg string) {
	_ = w.store.AppendLog(ctx, &models.JobLog{
		ID:        id.New(),
		JobID:     job.ID,
		Attempt:   job.Attempts,
		Level:     level,
		Message:   msg,
		CreatedAt: time.Now(),
	})
}

func hostname() string {
	h, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return h
}
