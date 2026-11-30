package internal

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	commandpb "go.temporal.io/api/command/v1"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	historypb "go.temporal.io/api/history/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"

	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/internal/codecerror"
)

func scheduleActivityCommand(activityID, activityType string) *commandpb.Command {
	return &commandpb.Command{
		CommandType: enumspb.COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
		Attributes: &commandpb.Command_ScheduleActivityTaskCommandAttributes{
			ScheduleActivityTaskCommandAttributes: &commandpb.ScheduleActivityTaskCommandAttributes{
				ActivityId:   activityID,
				ActivityType: &commonpb.ActivityType{Name: activityType},
			},
		},
	}
}

func activityScheduledEvent(eventID int64, activityID, activityType string) *historypb.HistoryEvent {
	return createTestEventActivityTaskScheduled(eventID, &historypb.ActivityTaskScheduledEventAttributes{
		ActivityId:   activityID,
		ActivityType: &commonpb.ActivityType{Name: activityType},
		TaskQueue:    &taskqueuepb.TaskQueue{Name: "task-queue"},
	})
}

func newMatchTestSDKFlags() *sdkFlags {
	return newSDKFlagSet(&workflowservice.GetSystemInfoResponse_Capabilities{SdkMetadata: true})
}

func TestMatchReplayWithHistory_ReportsFirstMismatch(t *testing.T) {
	// The first two pairs agree; the third replay command schedules a different
	// activity than history, which is the first place replay diverged.
	events := []*historypb.HistoryEvent{
		activityScheduledEvent(5, "a", "ActivityA"),
		activityScheduledEvent(7, "b", "ActivityB"),
		activityScheduledEvent(9, "c", "ActivityC"),
	}
	commands := []*commandpb.Command{
		scheduleActivityCommand("a", "ActivityA"),
		scheduleActivityCommand("b", "ActivityB"),
		scheduleActivityCommand("c", "WRONG"),
	}

	err := matchReplayWithHistory(commands, events, nil, newMatchTestSDKFlags())
	var mismatch historyMismatchError
	require.ErrorAs(t, err, &mismatch)

	position, ok := mismatch.firstMismatchPosition()
	require.True(t, ok)
	require.Equal(t, int64(9), position.eventID)
	require.Equal(t, 2, position.eventIndex)
	require.Equal(t, 2, position.commandIndex)
	require.Contains(t, err.Error(), "nondeterministic workflow")
	require.Contains(t, err.Error(), "eventId 9")
}

func TestMatchReplayWithHistory_Success(t *testing.T) {
	events := []*historypb.HistoryEvent{
		activityScheduledEvent(5, "a", "ActivityA"),
		activityScheduledEvent(7, "b", "ActivityB"),
	}
	commands := []*commandpb.Command{
		scheduleActivityCommand("a", "ActivityA"),
		scheduleActivityCommand("b", "ActivityB"),
	}
	require.NoError(t, matchReplayWithHistory(commands, events, nil, newMatchTestSDKFlags()))
}

func TestMatchReplayWithHistory_MissingAndExtraCommands(t *testing.T) {
	flags := newMatchTestSDKFlags()

	t.Run("missing replay command", func(t *testing.T) {
		err := matchReplayWithHistory(nil, []*historypb.HistoryEvent{activityScheduledEvent(5, "a", "ActivityA")}, nil, flags)
		var mismatch historyMismatchError
		require.ErrorAs(t, err, &mismatch)
		position, ok := mismatch.firstMismatchPosition()
		require.True(t, ok)
		require.Equal(t, int64(5), position.eventID)
		require.Equal(t, 0, position.commandIndex)
		require.Contains(t, err.Error(), "missing replay command")
	})

	t.Run("extra replay command", func(t *testing.T) {
		err := matchReplayWithHistory([]*commandpb.Command{scheduleActivityCommand("a", "ActivityA")}, nil, nil, flags)
		var mismatch historyMismatchError
		require.ErrorAs(t, err, &mismatch)
		position, ok := mismatch.firstMismatchPosition()
		require.True(t, ok)
		require.Zero(t, position.eventID)
		require.Equal(t, 0, position.commandIndex)
		require.Contains(t, err.Error(), "extra replay command")
	})
}

func TestClassifyWorkflowTaskFailure(t *testing.T) {
	codecErr := codecerror.Tag(converter.NewWorkflowTaskFailureError(errors.New("codec backend unavailable")))
	tests := []struct {
		name string
		err  error
		want workflowTaskFailureClass
	}{
		{name: "nil", err: nil, want: workflowTaskFailureUserException},
		{name: "generic error", err: errors.New("boom"), want: workflowTaskFailureUserException},
		{name: "user panic", err: newWorkflowPanicError(errors.New("user bug"), "stack"), want: workflowTaskFailureUserException},
		{name: "returned PanicError", err: newPanicError("user bug", "stack"), want: workflowTaskFailureUserException},
		{name: "history mismatch", err: historyMismatchError{}, want: workflowTaskFailureNonDeterministic},
		{name: "unknown sdk flag", err: unknownSdkFlagError{}, want: workflowTaskFailureNonDeterministic},
		{
			name: "illegal state machine panic",
			err:  newWorkflowPanicError(stateMachineIllegalStatePanic{message: "bad state"}, "stack"),
			want: workflowTaskFailureNonDeterministic,
		},
		{name: "codec-requested task failure", err: codecErr, want: workflowTaskFailureRetryableInfrastructure},
		{
			name: "wrapped codec-requested task failure",
			err:  &workflowTaskCompletionDiscardedError{cause: codecErr},
			want: workflowTaskFailureRetryableInfrastructure,
		},
		{
			name: "wrapped history mismatch",
			err:  &workflowTaskCompletionDiscardedError{cause: historyMismatchError{}},
			want: workflowTaskFailureNonDeterministic,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, classifyWorkflowTaskFailure(tt.err))
		})
	}
}

func TestWorkflowTaskFailureCause_ClassificationPreserved(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want enumspb.WorkflowTaskFailedCause
	}{
		{name: "generic", err: errors.New("boom"), want: enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE},
		{name: "history mismatch", err: historyMismatchError{}, want: enumspb.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR},
		{name: "unknown flag", err: unknownSdkFlagError{}, want: enumspb.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR},
		{
			name: "illegal state",
			err:  newWorkflowPanicError(stateMachineIllegalStatePanic{}, "stack"),
			want: enumspb.WORKFLOW_TASK_FAILED_CAUSE_NON_DETERMINISTIC_ERROR,
		},
		{
			name: "payload size",
			err:  payloadSizeError{message: "too large", size: 10, limit: 5},
			want: enumspb.WORKFLOW_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE,
		},
		{
			name: "retryable codec failure",
			err:  codecerror.Tag(converter.NewWorkflowTaskFailureError(errors.New("codec"))),
			want: enumspb.WORKFLOW_TASK_FAILED_CAUSE_WORKFLOW_WORKER_UNHANDLED_FAILURE,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.want, workflowTaskFailureCause(tt.err))
		})
	}
}

func TestStateMachineErrorsDoNotLeakInternalState(t *testing.T) {
	// A duplicate command used to format the command state machine itself,
	// exposing its state and transition history in a task failure message.
	h := newCommandsHelper()
	timerID := "t"
	h.startTimer(&commandpb.StartTimerCommandAttributes{TimerId: timerID}, TimerOptions{}, converter.GetDefaultDataConverter(), nil)

	message := captureStateMachinePanic(t, func() {
		h.startTimer(&commandpb.StartTimerCommandAttributes{TimerId: timerID}, TimerOptions{}, converter.GetDefaultDataConverter(), nil)
	})
	require.Contains(t, message, "adding duplicate command")
	for _, marker := range []string{"state=", "isDone()=", "history="} {
		require.NotContains(t, message, marker)
	}
}

func captureStateMachinePanic(t *testing.T, f func()) string {
	t.Helper()
	var message string
	func() {
		defer func() {
			p := recover()
			require.NotNil(t, p)
			statePanic, ok := p.(stateMachineIllegalStatePanic)
			require.Truef(t, ok, "expected state machine panic, got %T", p)
			message = statePanic.String()
		}()
		f()
	}()
	return message
}
