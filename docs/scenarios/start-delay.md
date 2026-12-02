# Workflow Start Delay

**Introduced:** All SDKs, June 2024.

Open `/scenario/start-delay`.

## What was harder

Scheduling a workflow to start in the future meant either launching a workflow immediately and beginning it with `workflow.Sleep` (which still occupies a workflow task and writes `TimerStarted` / `TimerFired` events to Event History) or running an external scheduler / one-shot timer outside Temporal to call `ExecuteWorkflow` later.

## What is simpler

Set `StartDelay` on `StartWorkflowOptions` when calling `ExecuteWorkflow`. Temporal persists the execution immediately and defers dispatching the very first Workflow Task until the delay elapses — no wrapper sleep, no extra timer events in history, and no external cron table.

## Local demo

The playground drives `DelayedReportWorkflow` using three server actions and a 1-second status poller:

| Control | Temporal RPC | What happens |
|---|---|---|
| **Schedule with Start Delay** | `ExecuteWorkflow` with `StartDelay` | Starts `delayed-report-<unix>` in `WAITING_IN_START_DELAY` with `HistoryLength == 1` (`WorkflowExecutionStarted` only) and no pending Workflow Task. |
| **Bypass delay (Signal-With-Start)** | `SignalWithStartWorkflow` with `expedite` | Immediately dispatches the first Workflow Task, bypassing the remaining delay. `DelayedReportWorkflow` drains the signal in task 1 and completes with `Expedited: true`. |
| **Send plain Signal (does not wake delay)** | `SignalWorkflow` with `expedite` | Appends `WorkflowExecutionSignaled` (`HistoryLength` increments) without unblocking the initial `StartDelay` timer; the signal sits buffered until the delay expires. |

The status panel polls `GET /api/start-delay/status?workflowId=...` via `DescribeWorkflowExecution` and `GetWorkflowHistory` to distinguish `WAITING_IN_START_DELAY` from `COMPLETED`, and once completed fetches the `DelayedReportResult` showing `Expedited`, `ExpediteReason`, `ActualDelaySeconds`, and `HistoryLength`.

## Go SDK boundary

```go
// Client: defer the first workflow task without sleeping inside the workflow.
run, err := c.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
    ID:         wfID,
    TaskQueue:  taskQueue,
    StartDelay: 30 * time.Second,
}, workshop.DelayedReportWorkflow, input)

// Client: bypass a pending StartDelay by signaling on the first workflow task.
run, err = c.SignalWithStartWorkflow(ctx, wfID, workshop.DelayedReportExpediteSignal,
    "operator expedited via Signal-With-Start",
    client.StartWorkflowOptions{ID: wfID, TaskQueue: taskQueue},
    workshop.DelayedReportWorkflow, input)

// Workflow: read non-blocking at start; an expedite signal from Signal-With-Start
// is already queued in the channel on the very first workflow task.
var reason string
expedited := workflow.GetSignalChannel(ctx, workshop.DelayedReportExpediteSignal).ReceiveAsync(&reason)
```

Note that `StartDelay` cannot be combined with `CronSchedule` or `WithStartWorkflowOperation` on `StartWorkflowOptions`.

## Verify without the UI

```bash
mise exec -- temporal workflow show --workflow-id <id-from-the-page>
```

While waiting in `StartDelay`, Event History contains only event `1: WorkflowExecutionStarted` (plus `WorkflowExecutionSignaled` if a plain signal was sent). Once the delay expires or `SignalWithStartWorkflow` runs, the history appends `WorkflowTaskScheduled`, `WorkflowTaskStarted`, `WorkflowTaskCompleted`, and `WorkflowExecutionCompleted`.
