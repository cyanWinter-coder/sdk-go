// These tests pin the explicit run/drain/stop shutdown phases of baseWorker:
// repeated Stop calls share one cleanup, a panicking poller cannot mask the rest
// of the cleanup, and shutdown only completes once the last reserved slot is
// released.
package internal

import (
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/internal/common/metrics"
	ilog "go.temporal.io/sdk/internal/log"
)

// TestBaseWorkerStopIsIdempotent verifies that many concurrent and sequential
// Stop calls run the shutdown sequence exactly once and all return.
func TestBaseWorkerStopIsIdempotent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tp := newBlockingProbeTaskPoller()
		bw := newBaseWorker(baseWorkerOptions{
			slotSupplier:     &testSlotSupplier{},
			maxTaskPerSecond: 1000,
			taskPollers: []scalableTaskPoller{
				{taskPollerType: "test", pollerCount: 2, taskPoller: tp},
			},
			taskProcessor:  noopTaskProcessor{},
			workerType:     "IdempotentStopTest",
			logger:         ilog.NewNopLogger(),
			stopTimeout:    time.Minute,
			metricsHandler: metrics.NopHandler,
		})
		bw.Start()
		tp.Allow(4) // let the empty polls run so the pollers are actively looping

		// stopCh must be closed exactly once; a second close would panic.
		var stops sync.WaitGroup
		for range 8 {
			stops.Add(1)
			go func() {
				defer stops.Done()
				bw.Stop()
			}()
		}
		stops.Wait()

		// A further sequential Stop must be a safe no-op rather than a double-close.
		assert.NotPanics(t, func() { bw.Stop() })
		assert.False(t, bw.isWorkerStarted)
	})
}

// panickingPoller panics on its first PollTask and returns empty work afterward.
type panickingPoller struct {
	panicked atomic.Bool
}

func (p *panickingPoller) PollTask(pollerGroupLease) (taskForWorker, error) {
	if p.panicked.CompareAndSwap(false, true) {
		panic("synthetic poller panic")
	}
	return nil, nil
}

// TestPollerPanicDoesNotMaskCleanup verifies that a poll goroutine that panics
// is recovered and the rest of the worker (the dispatchers and the slot
// supplier) still shuts down cleanly instead of crashing the process or leaking
// the slot that was held when the panic unwound.
func TestPollerPanicDoesNotMaskCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		recorded := &releaseRecordingSlotSupplier{released: make(chan SlotReleaseReason, 8)}
		panicker := &panickingPoller{}

		bw := newBaseWorker(baseWorkerOptions{
			slotSupplier:     recorded,
			maxTaskPerSecond: 1000,
			taskPollers: []scalableTaskPoller{
				{taskPollerType: "panic", pollerCount: 1, taskPoller: panicker},
			},
			taskProcessor:  noopTaskProcessor{},
			workerType:     "PanicIsolationTest",
			logger:         ilog.NewNopLogger(),
			stopTimeout:    time.Minute,
			metricsHandler: metrics.NopHandler,
		})
		bw.Start()

		// Wait until the poll has actually panicked and been recovered.
		require.Eventually(t, func() bool { return panicker.panicked.Load() },
			time.Second, time.Millisecond)

		// Stop must return rather than crash the process or hang waiting on the
		// poller group that contained the panicking loop.
		done := make(chan struct{})
		go func() {
			bw.Stop()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Stop did not complete after a poller panicked")
		}

		// Every reserved slot, including the one held when the panic unwound, must
		// have been returned by the poller's deferred release.
		require.True(t, awaitWaitGroup(&bw.stopWG, time.Second),
			"worker goroutines did not retire after a poller panic")
		assert.Zero(t, bw.slotSupplier.issuedSlotsAtomic.Load(),
			"a panicked poller leaked a reserved slot")
	})
}

// TestStopWaitsForLastSlotRelease verifies that Stop does not complete while a
// dispatched task still holds a slot, and returns once that slot is released.
func TestStopWaitsForLastSlotRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		taskStarted := make(chan struct{})
		releaseTask := make(chan struct{})
		processor := &blockingTaskProcessor{
			started: taskStarted,
			release: releaseTask,
		}
		// One task, then the poller parks until the worker stops it.
		tp := &oneTaskThenBlockPoller{task: &testTask{}}
		tp.init()
		drain := &atomic.Bool{}
		drain.Store(true)

		bw := newBaseWorker(baseWorkerOptions{
			slotSupplier:                 &testSlotSupplier{},
			maxTaskPerSecond:             1000,
			taskPollers:                  []scalableTaskPoller{{taskPollerType: "test", pollerCount: 1, taskPoller: tp}},
			taskProcessor:                processor,
			workerType:                   "LastSlotTest",
			logger:                       ilog.NewNopLogger(),
			stopTimeout:                  time.Minute,
			metricsHandler:               metrics.NopHandler,
			workerPollCompleteOnShutdown: drain,
		})
		bw.Start()
		tp.stopC = bw.stopCh
		<-tp.pollStarted
		close(tp.deliver) // deliver the single task
		<-taskStarted     // it is now executing and holds a used slot
		synctest.Wait()

		bw.noRepoll.Store(true)
		stopDone := make(chan struct{})
		go func() {
			bw.Stop()
			close(stopDone)
		}()

		// While the task is still running the shutdown must not finish.
		synctest.Wait()
		select {
		case <-stopDone:
			t.Fatal("Stop completed while a task still held a slot")
		default:
		}

		close(releaseTask) // let the task finish and release its slot
		select {
		case <-stopDone:
		case <-time.After(time.Second):
			t.Fatal("Stop did not complete after the last slot was released")
		}
		assert.Zero(t, bw.slotSupplier.issuedSlotsAtomic.Load())
	})
}

// oneTaskThenBlockPoller returns a single task on its first poll and then blocks
// until its stop channel closes, so it never spins on empty polls.
type oneTaskThenBlockPoller struct {
	task        taskForWorker
	deliver     chan struct{}
	pollStarted chan struct{}
	delivered   atomic.Bool
	stopC       chan struct{}
}

func (p *oneTaskThenBlockPoller) init() {
	p.deliver = make(chan struct{})
	p.pollStarted = make(chan struct{}, 1)
	p.stopC = make(chan struct{})
}

func (p *oneTaskThenBlockPoller) PollTask(pollerGroupLease) (taskForWorker, error) {
	select {
	case p.pollStarted <- struct{}{}:
	default:
	}
	if p.delivered.CompareAndSwap(false, true) {
		<-p.deliver
		return p.task, nil
	}
	<-p.stopC
	return nil, nil
}

// blockingTaskProcessor runs ProcessTask until release is closed.
type blockingTaskProcessor struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (p *blockingTaskProcessor) ProcessTask(any) error {
	p.once.Do(func() { close(p.started) })
	<-p.release
	return nil
}

// slowPoller returns a task on every poll and only unblocks when release closes.
// Combined with a blocking processor that consumes the first task, its second
// poll result stays blocked on the unbuffered handoff channel, modeling a poll
// that outlives the shutdown deadline.
type slowPoller struct {
	task        taskForWorker
	release     chan struct{}
	pollStarted chan struct{}
	stopC       chan struct{}
}

func (p *slowPoller) PollTask(pollerGroupLease) (taskForWorker, error) {
	select {
	case p.pollStarted <- struct{}{}:
	default:
	}
	select {
	case <-p.release:
		return nil, nil
	case <-p.stopC:
		return nil, nil
	default:
	}
	return p.task, nil
}

// TestStopDeadlineDoesNotLeakBlockedHandoff verifies that when the drain
// deadline fires while a poller is still blocked handing a task into the
// unbuffered queue, Stop still returns within the timeout and the poller's slot
// and goroutine are reclaimed once the slow poll ends (no permanent leak).
func TestStopDeadlineDoesNotLeakBlockedHandoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		processorStarted := make(chan struct{})
		releaseProcessor := make(chan struct{})
		releasePoller := make(chan struct{})
		poller := &slowPoller{
			task:        &testTask{},
			release:     releasePoller,
			pollStarted: make(chan struct{}, 1),
			stopC:       make(chan struct{}),
		}
		// The processor blocks on the first task so the poller's next handoff has
		// no receiver and parks on the unbuffered channel.
		processor := &blockingTaskProcessor{
			started: processorStarted,
			release: releaseProcessor,
		}
		drain := &atomic.Bool{}
		drain.Store(true)

		bw := newBaseWorker(baseWorkerOptions{
			slotSupplier:                 &testSlotSupplier{},
			maxTaskPerSecond:             1000,
			taskPollers:                  []scalableTaskPoller{{taskPollerType: "test", pollerCount: 1, taskPoller: poller}},
			taskProcessor:                processor,
			workerType:                   "DeadlineHandoffTest",
			logger:                       ilog.NewNopLogger(),
			stopTimeout:                  50 * time.Millisecond,
			metricsHandler:               metrics.NopHandler,
			workerPollCompleteOnShutdown: drain,
		})
		poller.stopC = bw.stopCh
		bw.Start()
		<-poller.pollStarted
		<-processorStarted // first task is running and holds a slot
		synctest.Wait()

		stopDone := make(chan struct{})
		start := time.Now()
		go func() {
			bw.Stop()
			close(stopDone)
		}()

		// Stop must not wait for the stuck poller; it returns around the timeout.
		select {
		case <-stopDone:
		case <-time.After(time.Second):
			t.Fatal("Stop did not return within the configured stop timeout")
		}
		assert.Less(t, time.Since(start), time.Second,
			"Stop blocked on a poller handoff past the stop timeout")

		// Releasing the slow poller lets its blocked handoff unwind; the dispatcher's
		// discard path receives it and returns its slot. Nothing stays reserved.
		close(releasePoller)
		close(releaseProcessor)
		require.True(t, awaitWaitGroup(&bw.stopWG, time.Second),
			"blocked handoff goroutine/slot was not reclaimed after the poll ended")
		assert.Zero(t, bw.slotSupplier.issuedSlotsAtomic.Load(),
			"a blocked handoff leaked its slot past shutdown")
	})
}
