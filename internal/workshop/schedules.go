package workshop

import (
	"time"

	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
)

// ScheduledStartTimeSearchAttribute is the system search attribute Temporal
// attaches to every workflow execution started by a Schedule.
const ScheduledStartTimeSearchAttribute = "TemporalScheduledStartTime"

// BackfillThreshold marks a scheduled execution as backfilled when its actual
// execution time trails its nominal scheduled time by more than two minutes.
const BackfillThreshold = 2 * time.Minute

var scheduledStartTimeKey = temporal.NewSearchAttributeKeyTime(ScheduledStartTimeSearchAttribute)

// ScheduledReportInput configures a scheduled report workflow execution.
type ScheduledReportInput struct {
	ScheduleID string `json:"scheduleId"`
	Label      string `json:"label"`
}

// ScheduledReportResult records the nominal scheduled time alongside the actual
// execution time so live runs and backfilled runs are easy to distinguish.
type ScheduledReportResult struct {
	WorkflowID  string    `json:"workflowId"`
	ScheduleID  string    `json:"scheduleId"`
	Label       string    `json:"label"`
	ScheduledAt time.Time `json:"scheduledAt"`
	ExecutedAt  time.Time `json:"executedAt"`
	Backfilled  bool      `json:"backfilled"`
}

// ScheduledReportWorkflow runs on a Temporal Schedule and compares workflow.Now
// against TemporalScheduledStartTime to detect backfilled invocations.
func ScheduledReportWorkflow(ctx workflow.Context, input ScheduledReportInput) (ScheduledReportResult, error) {
	info := workflow.GetInfo(ctx)
	executedAt := workflow.Now(ctx).UTC()
	scheduledAt := executedAt
	backfilled := false

	if scheduled, ok := workflow.GetTypedSearchAttributes(ctx).GetTime(scheduledStartTimeKey); ok {
		scheduledAt = scheduled.UTC()
		backfilled = executedAt.Sub(scheduledAt) > BackfillThreshold
	}

	return ScheduledReportResult{
		WorkflowID:  info.WorkflowExecution.ID,
		ScheduleID:  input.ScheduleID,
		Label:       input.Label,
		ScheduledAt: scheduledAt,
		ExecutedAt:  executedAt,
		Backfilled:  backfilled,
	}, nil
}
