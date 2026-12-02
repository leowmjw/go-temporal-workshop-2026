package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/leowmjw/go-temporal-workshop-2026/internal/workshop"
	"github.com/starfederation/datastar-go/datastar"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const defaultDelayedReportName = "quarterly-summary"
const defaultDelayedReportSeconds = 30

// startDelayPage renders the Workflow Start Delay playground. It demonstrates
// starting a workflow with StartWorkflowOptions.StartDelay, watching it sit in
// WAITING_IN_START_DELAY before its first workflow task runs, comparing plain
// SignalWorkflow vs SignalWithStartWorkflow, and inspecting the final result.
func (s *server) startDelayPage(w http.ResponseWriter, r *http.Request) {
	seed := `{"reportName":"quarterly-summary","delaySeconds":"30","workflowId":"","status":"IDLE","completed":false,"historyLength":0,"pendingWorkflowTask":false,"hasSignaled":false,"startTime":"","executionTime":"","closeTime":"","note":"","error":"","result":null}`

	writeHTML(w, `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Workflow Start Delay</title><script type="module" src="/static/datastar.js"></script>
<style>
 body{font:16px system-ui;max-width:900px;margin:auto;padding:2rem;color:#111}
 .panel{border:1px solid #ddd;border-radius:.5rem;padding:1rem;margin:1rem 0}
 .row{display:flex;gap:1.5rem;flex-wrap:wrap;align-items:flex-end;font-variant-numeric:tabular-nums}
 .k{color:#666;font-size:.8rem;text-transform:uppercase;letter-spacing:.04em}
 button{font:inherit;padding:.45rem .9rem;border-radius:.4rem;border:1px solid #bbb;background:#fff;cursor:pointer}
 button:hover:not(:disabled){background:#f3f3f3}
 button:disabled{opacity:.4;cursor:not-allowed}
 select,input{font:inherit;padding:.4rem;border:1px solid #bbb;border-radius:.25rem}
 code{background:#f3f3f3;padding:.1rem .3rem;border-radius:.25rem}
 .pill{display:inline-block;padding:.15rem .55rem;border-radius:1rem;font-size:.75rem;font-weight:600;background:#eee;color:#333}
 .WAITING_IN_START_DELAY{background:#fff4d1;color:#8a6100}
 .RUNNING{background:#e3f0ff;color:#1a56b8}
 .COMPLETED{background:#e2f7e5;color:#1c6b2b}
 .FAILED,.CANCELED,.TERMINATED,.TIMED_OUT{background:#fde8e8;color:#a11}
 .muted{color:#666;font-size:.85rem}
</style></head><body>
<p><a href="/">← Overview</a></p>
<h1>Workflow Start Delay</h1>
<p><strong>All SDKs · June 2024</strong> — replaces sleep-first wrapper workflows or external one-shot timers.</p>
<p>Set <code>StartWorkflowOptions.StartDelay</code> to defer dispatching the very first Workflow Task without keeping a worker busy or appending a timer pair to Event History. While waiting, plain <code>SignalWorkflow</code> buffers a signal without waking the delay, whereas <code>SignalWithStartWorkflow</code> dispatches the first Workflow Task immediately.</p>
<div class="panel" data-signals="`+html.EscapeString(seed)+`">
 <div class="row">
  <div>
   <label class="k" for="reportName">Report name</label><br>
   <input id="reportName" data-bind="reportName" size="24" placeholder="quarterly-summary">
  </div>
  <div>
   <label class="k" for="delay">Start delay</label><br>
   <select id="delay" data-bind="delaySeconds">
    <option value="10">10s</option>
    <option value="20">20s</option>
    <option value="30" selected>30s</option>
    <option value="60">60s</option>
   </select>
  </div>
  <div>
   <div class="k">Workflow ID</div>
   <code data-text="$workflowId !== '' ? $workflowId : '—'"></code>
  </div>
 </div>
 <p class="row" style="margin-top:1rem">
  <button data-on:click="@post('/api/start-delay/schedule')">Schedule with Start Delay</button>
  <button data-attr:disabled="$workflowId === '' || $completed" data-on:click="@post('/api/start-delay/signal-with-start')">Bypass delay (Signal-With-Start)</button>
  <button data-attr:disabled="$workflowId === '' || $completed" data-on:click="@post('/api/start-delay/signal')">Send plain Signal (does not wake delay)</button>
 </p>
 <p class="muted">Schedule creates a fresh <code>delayed-report-&lt;unix&gt;</code> execution. Watch it hold in <code>WAITING_IN_START_DELAY</code> until either the delay expires or you bypass it.</p>
</div>
<div class="panel" data-on-interval__duration.1s="$workflowId !== '' && !$completed && @get('/api/start-delay/status?workflowId=' + encodeURIComponent($workflowId))">
 <div class="row">
  <div><div class="k">State</div><span class="pill" data-class="{'WAITING_IN_START_DELAY':$status==='WAITING_IN_START_DELAY','RUNNING':$status==='RUNNING','COMPLETED':$status==='COMPLETED','FAILED':$status==='FAILED','CANCELED':$status==='CANCELED','TERMINATED':$status==='TERMINATED','TIMED_OUT':$status==='TIMED_OUT'}" data-text="$status"></span></div>
  <div><div class="k">History length</div><code data-text="$historyLength"></code></div>
  <div><div class="k">Pending workflow task</div><code data-text="$pendingWorkflowTask ? 'yes' : 'no'"></code></div>
  <div><div class="k">Signal buffered</div><code data-text="$hasSignaled ? 'yes' : 'no'"></code></div>
 </div>
 <div class="row" style="margin-top:.8rem" data-show="$startTime !== ''">
  <div><div class="k">Start time</div><code data-text="$startTime"></code></div>
  <div data-show="$executionTime !== ''"><div class="k">Scheduled first task</div><code data-text="$executionTime"></code></div>
  <div data-show="$closeTime !== ''"><div class="k">Close time</div><code data-text="$closeTime"></code></div>
 </div>
 <div style="margin-top:1rem;padding-top:.8rem;border-top:1px solid #eee" data-show="$result !== null">
  <div class="row">
   <div><div class="k">Expedited</div><code data-text="$result ? ($result.expedited ? 'true' : 'false') : '—'"></code></div>
   <div><div class="k">Expedite reason</div><code data-text="$result && $result.expediteReason ? $result.expediteReason : '—'"></code></div>
   <div><div class="k">Actual delay</div><code data-text="$result ? $result.actualDelaySeconds.toFixed(2) + 's' : '—'"></code></div>
   <div><div class="k">History length</div><code data-text="$historyLength"></code></div>
  </div>
 </div>
 <p class="muted" data-show="$note !== ''" data-text="$note"></p>
 <p data-show="$error !== ''" style="color:#a11" data-text="$error"></p>
</div>
</body></html>`)
}

type startDelayRequest struct {
	WorkflowID   string `json:"workflowId"`
	ReportName   string `json:"reportName"`
	DelaySeconds any    `json:"delaySeconds"`
	Reason       string `json:"reason"`
}

// startDelaySchedule starts a new DelayedReportWorkflow with StartDelay set.
func (s *server) startDelaySchedule(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	req, err := readStartDelayRequest(r)
	if err != nil {
		startDelayReply(w, r, http.StatusBadRequest, nil, err)
		return
	}

	reportName := strings.TrimSpace(req.ReportName)
	if reportName == "" {
		reportName = defaultDelayedReportName
	}
	delaySeconds := coerceDelaySeconds(req.DelaySeconds, defaultDelayedReportSeconds)
	wfID := fmt.Sprintf("delayed-report-%d", time.Now().UnixMilli())
	now := time.Now().UTC()

	input := workshop.DelayedReportInput{
		ReportName:            reportName,
		ScheduledDelaySeconds: delaySeconds,
		RequestedAt:           now,
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	run, err := s.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:         wfID,
		TaskQueue:  s.taskQueue,
		StartDelay: time.Duration(delaySeconds) * time.Second,
	}, workshop.DelayedReportWorkflow, input)
	if err != nil {
		startDelayReply(w, r, http.StatusBadGateway, nil, err)
		return
	}

	startDelayReply(w, r, http.StatusOK, map[string]any{
		"workflowId":          run.GetID(),
		"runId":               run.GetRunID(),
		"reportName":          reportName,
		"delaySeconds":        delaySeconds,
		"status":              "WAITING_IN_START_DELAY",
		"completed":           false,
		"historyLength":       int64(1),
		"pendingWorkflowTask": false,
		"hasSignaled":         false,
		"startTime":           now.Format(time.RFC3339),
		"executionTime":       now.Add(time.Duration(delaySeconds) * time.Second).Format(time.RFC3339),
		"closeTime":           "",
		"result":              nil,
		"note":                fmt.Sprintf("Scheduled %q with StartDelay=%ds; Temporal will hold the first Workflow Task until the delay elapses.", wfID, delaySeconds),
	}, nil)
}

// startDelaySignalWithStart delivers the expedite signal via
// SignalWithStartWorkflow, immediately dispatching the first workflow task and
// bypassing any remaining StartDelay.
func (s *server) startDelaySignalWithStart(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	req, err := readStartDelayRequest(r)
	if err != nil {
		startDelayReply(w, r, http.StatusBadRequest, nil, err)
		return
	}
	wfID := strings.TrimSpace(req.WorkflowID)
	if wfID == "" {
		startDelayReply(w, r, http.StatusBadRequest, nil, errors.New("workflowId is required"))
		return
	}

	reportName := strings.TrimSpace(req.ReportName)
	if reportName == "" {
		reportName = defaultDelayedReportName
	}
	delaySeconds := coerceDelaySeconds(req.DelaySeconds, defaultDelayedReportSeconds)
	input := workshop.DelayedReportInput{
		ReportName:            reportName,
		ScheduledDelaySeconds: delaySeconds,
		RequestedAt:           time.Now().UTC(),
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	run, err := s.client.SignalWithStartWorkflow(
		ctx,
		wfID,
		workshop.DelayedReportExpediteSignal,
		"operator expedited via Signal-With-Start",
		client.StartWorkflowOptions{
			ID:        wfID,
			TaskQueue: s.taskQueue,
		},
		workshop.DelayedReportWorkflow,
		input,
	)
	if err != nil {
		startDelayReply(w, r, http.StatusBadGateway, nil, err)
		return
	}

	startDelayReply(w, r, http.StatusOK, map[string]any{
		"workflowId": wfID,
		"runId":      run.GetRunID(),
		"completed":  false,
		"note":       "SignalWithStartWorkflow sent — first Workflow Task dispatched immediately, bypassing remaining StartDelay.",
	}, nil)
}

// startDelaySignal sends a plain SignalWorkflow call to the delayed execution,
// buffering the signal in history without waking the initial StartDelay.
func (s *server) startDelaySignal(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	req, err := readStartDelayRequest(r)
	if err != nil {
		startDelayReply(w, r, http.StatusBadRequest, nil, err)
		return
	}
	wfID := strings.TrimSpace(req.WorkflowID)
	if wfID == "" {
		startDelayReply(w, r, http.StatusBadRequest, nil, errors.New("workflowId is required"))
		return
	}
	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = "plain signal"
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	if err := s.client.SignalWorkflow(ctx, wfID, "", workshop.DelayedReportExpediteSignal, reason); err != nil {
		startDelayReply(w, r, http.StatusBadGateway, nil, err)
		return
	}

	startDelayReply(w, r, http.StatusOK, map[string]any{
		"workflowId":  wfID,
		"signaled":    true,
		"hasSignaled": true,
		"reason":      reason,
		"note":        "Plain SignalWorkflow buffered the signal in Event History without unblocking the initial StartDelay.",
	}, nil)
}

// startDelayStatus inspects DescribeWorkflowExecution and Event History to
// distinguish WAITING_IN_START_DELAY from RUNNING/COMPLETED and retrieves the
// workflow result once completed.
func (s *server) startDelayStatus(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	wfID := strings.TrimSpace(r.URL.Query().Get("workflowId"))
	if wfID == "" {
		var sig struct {
			WorkflowID string `json:"workflowId"`
		}
		if err := datastar.ReadSignals(r, &sig); err == nil {
			wfID = strings.TrimSpace(sig.WorkflowID)
		}
	}
	if wfID == "" {
		startDelayReply(w, r, http.StatusBadRequest, nil, errors.New("workflowId is required"))
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	desc, err := s.client.DescribeWorkflowExecution(ctx, wfID, "")
	if err != nil {
		startDelayReply(w, r, http.StatusBadGateway, nil, err)
		return
	}

	info := desc.GetWorkflowExecutionInfo()
	execStatus := info.GetStatus()
	historyLength := info.GetHistoryLength()
	hasWorkflowTask, hasSignaled := s.inspectStartDelayHistory(ctx, wfID)

	state := strings.TrimPrefix(execStatus.String(), "WORKFLOW_EXECUTION_STATUS_")
	switch execStatus {
	case enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING:
		if !hasWorkflowTask {
			state = "WAITING_IN_START_DELAY"
		} else {
			state = "RUNNING"
		}
	case enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED:
		state = "COMPLETED"
	}

	completed := execStatus != enumspb.WORKFLOW_EXECUTION_STATUS_RUNNING
	payload := map[string]any{
		"workflowId":          wfID,
		"status":              state,
		"temporalStatus":      execStatus.String(),
		"completed":           completed,
		"historyLength":       historyLength,
		"pendingWorkflowTask": desc.GetPendingWorkflowTask() != nil,
		"hasSignaled":         hasSignaled,
		"startTime":           formatProtoTime(info.GetStartTime()),
		"executionTime":       formatProtoTime(info.GetExecutionTime()),
		"closeTime":           formatProtoTime(info.GetCloseTime()),
		"result":              nil,
	}

	if execStatus == enumspb.WORKFLOW_EXECUTION_STATUS_COMPLETED {
		var result workshop.DelayedReportResult
		if err := s.client.GetWorkflow(ctx, wfID, "").Get(ctx, &result); err == nil {
			payload["result"] = result
		}
	}

	startDelayReply(w, r, http.StatusOK, payload, nil)
}

func (s *server) inspectStartDelayHistory(ctx context.Context, wfID string) (hasWorkflowTask bool, hasSignaled bool) {
	iter := s.client.GetWorkflowHistory(ctx, wfID, "", false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	for iter.HasNext() {
		ev, err := iter.Next()
		if err != nil {
			return hasWorkflowTask, hasSignaled
		}
		switch ev.GetEventType() {
		case enumspb.EVENT_TYPE_WORKFLOW_TASK_STARTED, enumspb.EVENT_TYPE_WORKFLOW_TASK_COMPLETED:
			hasWorkflowTask = true
		case enumspb.EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED:
			hasSignaled = true
		}
	}
	return hasWorkflowTask, hasSignaled
}

func readStartDelayRequest(r *http.Request) (startDelayRequest, error) {
	var req startDelayRequest
	if err := datastar.ReadSignals(r, &req); err != nil && !errors.Is(err, io.EOF) {
		return startDelayRequest{}, err
	}
	return req, nil
}

func startDelayReply(w http.ResponseWriter, r *http.Request, status int, payload map[string]any, failure error) {
	if !isDatastar(r) {
		if failure != nil {
			writeJSON(w, status, map[string]any{"error": failure.Error()})
			return
		}
		writeJSON(w, status, payload)
		return
	}

	sse := datastar.NewSSE(w, r)
	signals := map[string]any{"error": ""}
	if failure != nil {
		signals["error"] = failure.Error()
	} else {
		maps.Copy(signals, payload)
	}
	_ = sse.MarshalAndPatchSignals(signals)
}

func coerceDelaySeconds(value any, fallback int) int {
	switch typed := value.(type) {
	case float64:
		if typed > 0 {
			return int(typed)
		}
	case int:
		if typed > 0 {
			return typed
		}
	case string:
		trimmed := strings.TrimSuffix(strings.TrimSpace(typed), "s")
		if parsed, err := strconv.Atoi(trimmed); err == nil && parsed > 0 {
			return parsed
		}
	}
	return fallback
}

func formatProtoTime(ts *timestamppb.Timestamp) string {
	if ts == nil || !ts.IsValid() {
		return ""
	}
	return ts.AsTime().UTC().Format(time.RFC3339)
}
