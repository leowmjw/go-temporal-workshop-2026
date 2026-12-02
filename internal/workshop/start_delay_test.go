package workshop

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/testsuite"
)

func TestDelayedReportWorkflowNormalExecution(t *testing.T) {
	t.Parallel()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(DelayedReportWorkflow)

	requestedAt := env.Now().Add(-30 * time.Second)
	env.ExecuteWorkflow(DelayedReportWorkflow, DelayedReportInput{
		ReportName:            "quarterly-summary",
		ScheduledDelaySeconds: 30,
		RequestedAt:           requestedAt,
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result DelayedReportResult
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "quarterly-summary", result.ReportName)
	require.False(t, result.Expedited)
	require.Empty(t, result.ExpediteReason)
	require.Equal(t, requestedAt, result.RequestedAt)
	require.False(t, result.StartedAt.IsZero())
	require.False(t, result.CompletedAt.IsZero())
	require.InDelta(t, 30.0, result.ActualDelaySeconds, 1.0)

	encoded, err := env.QueryWorkflow("Status")
	require.NoError(t, err)
	var queried DelayedReportResult
	require.NoError(t, encoded.Get(&queried))
	require.Equal(t, result, queried)
}

func TestDelayedReportWorkflowExpeditedOnFirstTask(t *testing.T) {
	t.Parallel()
	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(DelayedReportWorkflow)

	requestedAt := env.Now()
	const expediteReason = "operator expedited via Signal-With-Start"
	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(DelayedReportExpediteSignal, expediteReason)
	}, 0)

	env.ExecuteWorkflow(DelayedReportWorkflow, DelayedReportInput{
		ReportName:            "urgent-ledger",
		ScheduledDelaySeconds: 30,
		RequestedAt:           requestedAt,
	})

	require.True(t, env.IsWorkflowCompleted())
	require.NoError(t, env.GetWorkflowError())

	var result DelayedReportResult
	require.NoError(t, env.GetWorkflowResult(&result))
	require.Equal(t, "urgent-ledger", result.ReportName)
	require.True(t, result.Expedited)
	require.Equal(t, expediteReason, result.ExpediteReason)
	require.GreaterOrEqual(t, result.ActualDelaySeconds, 0.0)
	require.Less(t, result.ActualDelaySeconds, 5.0)
}
