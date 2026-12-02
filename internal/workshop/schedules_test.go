package workshop

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestScheduledReportWorkflowRegularExecution(t *testing.T) {
	t.Parallel()

	t.Run("falls back to executed time when search attribute absent", func(t *testing.T) {
		t.Parallel()
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		startTime := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
		env.SetStartTime(startTime)

		env.ExecuteWorkflow(ScheduledReportWorkflow, ScheduledReportInput{
			ScheduleID: "demo-report-schedule",
			Label:      "daily-ops-report",
		})

		require.NoError(t, env.GetWorkflowError())
		var result ScheduledReportResult
		require.NoError(t, env.GetWorkflowResult(&result))

		require.NotEmpty(t, result.WorkflowID)
		require.Equal(t, "demo-report-schedule", result.ScheduleID)
		require.Equal(t, "daily-ops-report", result.Label)
		require.True(t, startTime.Equal(result.ExecutedAt))
		require.True(t, startTime.Equal(result.ScheduledAt))
		require.False(t, result.Backfilled)
	})

	t.Run("on-time execution with TemporalScheduledStartTime", func(t *testing.T) {
		t.Parallel()
		env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
		startTime := time.Date(2026, 3, 1, 10, 0, 5, 0, time.UTC)
		scheduledAt := time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
		env.SetStartTime(startTime)
		require.NoError(t, env.SetTypedSearchAttributesOnStart(
			temporal.NewSearchAttributes(
				temporal.NewSearchAttributeKeyTime(ScheduledStartTimeSearchAttribute).ValueSet(scheduledAt),
			),
		))

		env.ExecuteWorkflow(ScheduledReportWorkflow, ScheduledReportInput{
			ScheduleID: "demo-report-schedule",
			Label:      "daily-ops-report",
		})

		require.NoError(t, env.GetWorkflowError())
		var result ScheduledReportResult
		require.NoError(t, env.GetWorkflowResult(&result))

		require.True(t, scheduledAt.Equal(result.ScheduledAt))
		require.True(t, startTime.Equal(result.ExecutedAt))
		require.False(t, result.Backfilled)
	})
}

func TestScheduledReportWorkflowBackfillDetection(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name           string
		lag            time.Duration
		wantBackfilled bool
	}{
		{name: "exactly at two minute boundary is not backfilled", lag: 2 * time.Minute, wantBackfilled: false},
		{name: "over two minutes is marked backfilled", lag: 3 * time.Minute, wantBackfilled: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
			startTime := time.Date(2026, 3, 1, 10, 5, 0, 0, time.UTC)
			scheduledAt := startTime.Add(-tc.lag)
			env.SetStartTime(startTime)
			require.NoError(t, env.SetTypedSearchAttributesOnStart(
				temporal.NewSearchAttributes(
					temporal.NewSearchAttributeKeyTime(ScheduledStartTimeSearchAttribute).ValueSet(scheduledAt),
				),
			))

			env.ExecuteWorkflow(ScheduledReportWorkflow, ScheduledReportInput{
				ScheduleID: "demo-report-schedule",
				Label:      "daily-ops-report",
			})

			require.NoError(t, env.GetWorkflowError())
			var result ScheduledReportResult
			require.NoError(t, env.GetWorkflowResult(&result))

			require.True(t, scheduledAt.Equal(result.ScheduledAt))
			require.True(t, startTime.Equal(result.ExecutedAt))
			require.Equal(t, tc.wantBackfilled, result.Backfilled)
		})
	}
}
