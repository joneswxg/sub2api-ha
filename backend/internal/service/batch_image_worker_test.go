//go:build unit

package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBatchImageWorker_ProcessesJobOnce(t *testing.T) {
	queue := newFakeBatchImageQueue("imgbatch_worker_once")
	processor := &fakeBatchImageProcessor{}
	worker := NewBatchImageWorker(queue, processor, BatchImageWorkerOptions{ReserveBlockTimeout: time.Millisecond})

	require.NoError(t, worker.RunOnce(context.Background()))
	require.Equal(t, []string{"imgbatch_worker_once"}, processor.processed)
	require.Len(t, queue.requeued, 1)
	require.Equal(t, defaultBatchImageWorkerRequeueDelay, queue.requeued[0].delay)
	require.Equal(t, 1, queue.releaseCount)
}

func TestBatchImageWorker_RequeuesNonTerminalResultWithRequestedDelay(t *testing.T) {
	queue := newFakeBatchImageQueue("imgbatch_worker_requeue")
	processor := &fakeBatchImageProcessor{result: BatchImageProcessResult{RequeueAfter: 42 * time.Second}}
	worker := NewBatchImageWorker(queue, processor, BatchImageWorkerOptions{})

	require.NoError(t, worker.RunOnce(context.Background()))
	require.Len(t, queue.requeued, 1)
	require.Equal(t, "imgbatch_worker_requeue", queue.requeued[0].batchID)
	require.Equal(t, 42*time.Second, queue.requeued[0].delay)
	require.Empty(t, queue.acked)
}

func TestBatchImageWorker_AcksTerminalResult(t *testing.T) {
	queue := newFakeBatchImageQueue("imgbatch_worker_terminal")
	processor := &fakeBatchImageProcessor{result: BatchImageProcessResult{Terminal: true}}
	worker := NewBatchImageWorker(queue, processor, BatchImageWorkerOptions{})

	require.NoError(t, worker.RunOnce(context.Background()))
	require.Equal(t, []string{"imgbatch_worker_terminal"}, queue.acked)
	require.Empty(t, queue.requeued)
}

func TestBatchImageWorker_RequeuesOnProcessorError(t *testing.T) {
	queue := newFakeBatchImageQueue("imgbatch_worker_error")
	processor := &fakeBatchImageProcessor{err: errors.New("processor failed")}
	worker := NewBatchImageWorker(queue, processor, BatchImageWorkerOptions{ErrorRetryDelay: 7 * time.Second})

	require.NoError(t, worker.RunOnce(context.Background()))
	require.Len(t, queue.requeued, 1)
	require.Equal(t, 7*time.Second, queue.requeued[0].delay)
	require.Empty(t, queue.acked)
}

func TestBatchImageWorker_ClaimLossCancelsProcessingWithoutQueueTransition(t *testing.T) {
	queue := newFakeBatchImageQueue("imgbatch_worker_claim_lost")
	queue.heartbeatErr = ErrBatchImageClaimLost
	processor := &blockingBatchImageProcessor{started: make(chan struct{})}
	worker := NewBatchImageWorker(queue, processor, BatchImageWorkerOptions{
		JobLockTTL:       3 * time.Second,
		StaleActiveAfter: 3 * time.Second,
	})

	err := worker.RunOnce(context.Background())
	require.ErrorIs(t, err, ErrBatchImageClaimLost)
	require.Empty(t, queue.acked)
	require.Empty(t, queue.requeued)
	require.Equal(t, 1, queue.releaseCount)
}

func TestNewBatchImageWorkerOptionsFromConfig_UsesFiniteReserveTimeout(t *testing.T) {
	opts := NewBatchImageWorkerOptionsFromConfig(nil)
	require.Equal(t, defaultBatchImageWorkerReserveBlockTimeout, opts.ReserveBlockTimeout)
	require.Positive(t, opts.ReserveBlockTimeout)
}

type fakeBatchImageQueue struct {
	reserved     ReservedBatchImageJob
	lockAcquired bool
	heartbeatErr error
	acked        []string
	requeued     []fakeBatchImageRequeue
	releaseCount int
}

type fakeBatchImageRequeue struct {
	batchID string
	delay   time.Duration
}

func newFakeBatchImageQueue(batchID string) *fakeBatchImageQueue {
	queue := &fakeBatchImageQueue{lockAcquired: true}
	lock := fakeBatchImageLock{claim: "worker-claim", release: func() { queue.releaseCount++ }}
	queue.reserved = ReservedBatchImageJob{BatchID: batchID, Claim: lock.Claim(), Lock: lock}
	return queue
}

func (q *fakeBatchImageQueue) Enqueue(context.Context, string) error {
	return nil
}

func (q *fakeBatchImageQueue) Reserve(context.Context, time.Duration) (ReservedBatchImageJob, error) {
	return q.reserved, nil
}

func (q *fakeBatchImageQueue) RequeueAfter(_ context.Context, reserved ReservedBatchImageJob, delay time.Duration) error {
	q.requeued = append(q.requeued, fakeBatchImageRequeue{batchID: reserved.BatchID, delay: delay})
	return nil
}

func (q *fakeBatchImageQueue) Ack(_ context.Context, reserved ReservedBatchImageJob) error {
	q.acked = append(q.acked, reserved.BatchID)
	return nil
}

func (q *fakeBatchImageQueue) Heartbeat(context.Context, ReservedBatchImageJob) error {
	return q.heartbeatErr
}

func (q *fakeBatchImageQueue) MoveDueDelayedToReady(context.Context, int) (int, error) {
	return 0, nil
}

func (q *fakeBatchImageQueue) RecoverStaleActive(context.Context, time.Duration, int) (int, error) {
	return 0, nil
}

func (q *fakeBatchImageQueue) TryAcquireJobLock(context.Context, string, time.Duration) (BatchImageJobLock, bool, error) {
	if !q.lockAcquired {
		return nil, false, nil
	}
	return fakeBatchImageLock{claim: "worker-claim", release: func() { q.releaseCount++ }}, true, nil
}

type fakeBatchImageLock struct {
	claim   string
	release func()
}

func (l fakeBatchImageLock) Claim() string {
	return l.claim
}

func (l fakeBatchImageLock) Release(context.Context) error {
	if l.release != nil {
		l.release()
	}
	return nil
}

type fakeBatchImageProcessor struct {
	result    BatchImageProcessResult
	err       error
	processed []string
}

func (p *fakeBatchImageProcessor) Process(_ context.Context, batchID string) (BatchImageProcessResult, error) {
	p.processed = append(p.processed, batchID)
	return p.result, p.err
}

type blockingBatchImageProcessor struct {
	started chan struct{}
}

func (p *blockingBatchImageProcessor) Process(ctx context.Context, _ string) (BatchImageProcessResult, error) {
	close(p.started)
	<-ctx.Done()
	return BatchImageProcessResult{}, ctx.Err()
}
