package workshop

import (
	"time"

	"go.temporal.io/sdk/workflow"
)

// DelayedReportExpediteSignal is the signal name used to bypass or mark an
// expedited start on DelayedReportWorkflow.
const DelayedReportExpediteSignal = "expedite"

// DelayedReportInput configures a deferred report workflow started with
// client.StartWorkflowOptions.StartDelay.
type DelayedReportInput struct {
	ReportName            string    `json:"reportName"`
	ScheduledDelaySeconds int       `json:"scheduledDelaySeconds"`
	RequestedAt           time.Time `json:"requestedAt"`
}

// DelayedReportResult captures when a deferred report was requested, when its
// first workflow task actually ran, and whether an expedite signal arrived.
type DelayedReportResult struct {
	WorkflowID         string    `json:"workflowId"`
	ReportName         string    `json:"reportName"`
	Expedited          bool      `json:"expedited"`
	ExpediteReason     string    `json:"expediteReason"`
	RequestedAt        time.Time `json:"requestedAt"`
	StartedAt          time.Time `json:"startedAt"`
	CompletedAt        time.Time `json:"completedAt"`
	ActualDelaySeconds float64   `json:"actualDelaySeconds"`
}

// DelayedReportWorkflow runs after StartDelay (or immediately if bypassed via
// SignalWithStartWorkflow). It drains any expedite signal delivered on the first
// workflow task, records workflow timestamps, and exposes a "Status" query.
func DelayedReportWorkflow(ctx workflow.Context, input DelayedReportInput) (DelayedReportResult, error) {
	info := workflow.GetInfo(ctx)
	startedAt := workflow.Now(ctx)

	requestedAt := input.RequestedAt
	if requestedAt.IsZero() {
		requestedAt = info.WorkflowStartTime
	}

	var reason string
	expedited := workflow.GetSignalChannel(ctx, DelayedReportExpediteSignal).ReceiveAsync(&reason)

	actualDelay := startedAt.Sub(requestedAt).Seconds()
	if actualDelay < 0 {
		actualDelay = 0
	}

	result := DelayedReportResult{
		WorkflowID:         info.WorkflowExecution.ID,
		ReportName:         input.ReportName,
		Expedited:          expedited,
		ExpediteReason:     reason,
		RequestedAt:        requestedAt,
		StartedAt:          startedAt,
		CompletedAt:        startedAt,
		ActualDelaySeconds: actualDelay,
	}

	if err := workflow.SetQueryHandler(ctx, "Status", func() (DelayedReportResult, error) {
		return result, nil
	}); err != nil {
		return DelayedReportResult{}, err
	}

	result.CompletedAt = workflow.Now(ctx)
	return result, nil
}
