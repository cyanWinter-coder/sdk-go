package internal

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestStableWakeupOrderUnderCancellationAndTimer drives several workflow
// goroutines that become unblocked while the workflow runs: some by the
// cancellation of a shared scope, others by a timer firing. The wakeup order
// must depend only on the deterministic coroutine creation order, never on Go
// map iteration, so replaying the same history always yields the same result.
func TestStableWakeupOrderUnderCancellationAndTimer(t *testing.T) {
	const goroutineCount = 8

	wakeupOrderWorkflow := func(ctx Context) ([]int, error) {
		// Two sibling scopes: one is canceled, the other keeps its timers.
		cancelScope, cancelScopeCancel := WithCancel(ctx)
		fireScope, fireScopeCancel := WithCancel(ctx)
		defer fireScopeCancel()
		order := make([]int, 0, goroutineCount)

		// Interleave goroutines that are unblocked by cancellation with ones
		// unblocked by a timer deadline.
		for i := range goroutineCount {
			i := i
			if i%2 == 0 {
				Go(cancelScope, func(gctx Context) {
					_ = Sleep(gctx, time.Hour)
					order = append(order, i)
				})
			} else {
				Go(fireScope, func(gctx Context) {
					_ = Sleep(gctx, time.Minute)
					order = append(order, i)
				})
			}
		}

		// Cancel one subtree, then wait long enough for the fire-scope timers
		// to reach their deadline as well.
		cancelScopeCancel()
		_ = Sleep(ctx, 2*time.Minute)
		return order, nil
	}

	// Repeated execution rules out any remaining dependence on randomized map
	// traversal: a deterministic ordering is identical on every attempt.
	// Canceled goroutines resume first in creation order, followed by the
	// timer-fired goroutines, also in creation order.
	expected := []int{0, 2, 4, 6, 1, 3, 5, 7}
	for range 25 {
		var suite WorkflowTestSuite
		env := suite.NewTestWorkflowEnvironment()
		env.RegisterWorkflow(wakeupOrderWorkflow)
		env.ExecuteWorkflow(wakeupOrderWorkflow)
		require.NoError(t, env.GetWorkflowError())

		var order []int
		require.NoError(t, env.GetWorkflowResult(&order))
		require.Equal(t, expected, order)
	}
}

// TestParentCancellationOnlyAffectsItsChildren verifies that canceling a scope
// cancels exactly the contexts created beneath it and nothing outside the
// subtree, while each completed result and each queued callback is consumed
// exactly once.
func TestParentCancellationOnlyAffectsItsChildren(t *testing.T) {
	scopedCancelWorkflow := func(ctx Context) (string, error) {
		siblingCtx, siblingCancel := WithCancel(ctx)
		defer siblingCancel()

		parentCtx, parentCancel := WithCancel(ctx)
		childCtx, childCancel := WithCancel(parentCtx)
		defer childCancel()

		parentCancel()

		// The canceled subtree reports cancellation ...
		if !IsCanceledError(parentCtx.Err()) {
			return "", errors.New("parent scope should be canceled")
		}
		if !IsCanceledError(childCtx.Err()) {
			return "", errors.New("child scope should be canceled with its parent")
		}
		// ... while the unrelated sibling and the root stay open.
		if siblingCtx.Err() != nil {
			return "", errors.New("sibling scope must not be canceled by another scope")
		}
		if ctx.Err() != nil {
			return "", errors.New("root scope must not be canceled by a descendant")
		}

		// A timer started on the canceled scope resolves once, with a
		// cancellation error, and never delivers a later fire.
		timer := NewTimer(childCtx, time.Hour)
		err := timer.Get(ctx, nil)
		require.Error(t, err)
		if !IsCanceledError(err) {
			return "", err
		}
		require.True(t, timer.IsReady())
		// A second Get must observe the same already-consumed result rather
		// than panicking or delivering a second value.
		errAgain := timer.Get(ctx, nil)
		require.Equal(t, err, errAgain)

		// A value queued on a channel is handed to exactly one receiver.
		ch := NewBufferedChannel(ctx, 1)
		ch.SendAsync("once")
		var got string
		require.True(t, ch.ReceiveAsync(&got))
		require.Equal(t, "once", got)
		var second string
		require.False(t, ch.ReceiveAsync(&second))

		// A normal timer outside the canceled subtree still fires on schedule.
		if err := Sleep(siblingCtx, time.Second); err != nil {
			return "", err
		}
		return "ok", nil
	}

	var suite WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(scopedCancelWorkflow)
	env.ExecuteWorkflow(scopedCancelWorkflow)
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "ok", result)
}

// TestCanceledTimerSuppressesLateFire covers the guarantee behind
// RequestCancelTimer: once a timer is canceled its future is settled with a
// cancellation error and a later fire is never delivered. The production
// replay path for the symmetric race (TimerFired already in history) is
// covered by TestReplayUnhandledTimerFiredWithCancel in test/replaytests.
func TestCanceledTimerSuppressesLateFire(t *testing.T) {
	lateFireWorkflow := func(ctx Context) error {
		timerCtx, cancelTimer := WithCancel(ctx)
		timer := NewTimer(timerCtx, time.Minute)

		cancelTimer()
		err := timer.Get(ctx, nil)
		if !IsCanceledError(err) {
			return err
		}

		// After cancellation the future is settled exactly once and remains a
		// cancellation error even if the underlying timer would now fire.
		err = timer.Get(ctx, nil)
		if !IsCanceledError(err) {
			return err
		}
		return nil
	}

	var suite WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	var canceled, fired int
	env.SetOnTimerCanceledListener(func(timerID string) { canceled++ })
	env.SetOnTimerFiredListener(func(timerID string) { fired++ })
	env.RegisterWorkflow(lateFireWorkflow)
	env.ExecuteWorkflow(lateFireWorkflow)
	require.NoError(t, env.GetWorkflowError())
	require.Equal(t, 1, canceled)
	require.Zero(t, fired, "a canceled timer must never fire")
}

// TestCancellationCauseStaysDistinctFromTimeout ensures the user-visible
// cancellation reason is preserved separately from timeout errors: a canceled
// context exposes its cause while a deadline-driven failure remains a timeout.
func TestCancellationCauseStaysDistinctFromTimeout(t *testing.T) {
	const reason = "explicitly abandoned"

	causeWorkflow := func(ctx Context) (string, error) {
		cancelCtx, cancel := WithCancelCause(ctx)
		cancel(NewCanceledErrorWithOptions(CanceledErrorOptions{Message: reason}))

		if !IsCanceledError(cancelCtx.Err()) {
			return "", errors.New("canceled context must report ErrCanceled")
		}
		cause := Cause(cancelCtx)
		if cause == nil || cause.Error() != reason {
			return "", errors.New("cancellation cause must retain its reason")
		}

		// Timeout errors are a distinct type and must never be confused with a
		// cancellation cause.
		var timeoutErr *TimeoutError
		if !errors.As(ErrDeadlineExceeded, &timeoutErr) {
			return "", errors.New("ErrDeadlineExceeded must remain a timeout error")
		}
		if IsCanceledError(ErrDeadlineExceeded) {
			return "", errors.New("a timeout must not be reported as a cancellation")
		}
		return reason, nil
	}

	var suite WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(causeWorkflow)
	env.ExecuteWorkflow(causeWorkflow)
	require.NoError(t, env.GetWorkflowError())

	var result string
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, reason, result)
}
