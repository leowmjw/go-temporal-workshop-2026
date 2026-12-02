package main

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/leowmjw/go-temporal-workshop-2026/internal/workshop"
	"github.com/starfederation/datastar-go/datastar"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultScheduleID       = "demo-report-schedule"
	defaultScheduleLabel    = "daily-ops-report"
	defaultScheduleInterval = "15s"
)

type scheduleRequest struct {
	ScheduleID string `json:"scheduleId"`
	Label      string `json:"label"`
	Interval   string `json:"interval"`
}

type scheduleActionRow struct {
	ScheduleTime time.Time `json:"scheduleTime"`
	ActualTime   time.Time `json:"actualTime"`
	WorkflowID   string    `json:"workflowId"`
}

type scheduleExecutionRow struct {
	WorkflowID  string    `json:"workflowId"`
	ScheduleID  string    `json:"scheduleId,omitempty"`
	Status      string    `json:"status"`
	ScheduledAt time.Time `json:"scheduledAt"`
	ActualAt    time.Time `json:"actualAt"`
	Backfilled  bool      `json:"backfilled"`
}

type scheduleSnapshot struct {
	ScheduleID    string                 `json:"scheduleId"`
	Exists        bool                   `json:"exists"`
	State         string                 `json:"state"`
	Paused        bool                   `json:"paused"`
	Note          string                 `json:"note"`
	Interval      string                 `json:"interval,omitempty"`
	ActionCount   int                    `json:"actionCount"`
	NextTimes     []time.Time            `json:"nextTimes"`
	RecentActions []scheduleActionRow    `json:"recentActions"`
	Executions    []scheduleExecutionRow `json:"executions"`
	Message       string                 `json:"message,omitempty"`
}

// schedulesPage renders the Temporal Schedules ("2024 archive") playground.
func (s *server) schedulesPage(w http.ResponseWriter, r *http.Request) {
	seed := fmt.Sprintf(
		`{"scheduleId":%q,"label":%q,"interval":%q,"exists":false,"paused":false,"state":"NOT CREATED","message":"","error":""}`,
		defaultScheduleID, defaultScheduleLabel, defaultScheduleInterval,
	)

	initialPanel := renderSchedulePanel(scheduleSnapshot{
		ScheduleID: defaultScheduleID,
		State:      "NOT CREATED",
	})

	writeHTML(w, `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Temporal Schedules</title><script type="module" src="/static/datastar.js"></script>
<style>
 body{font:16px system-ui;max-width:960px;margin:auto;padding:2rem;color:#111}
 .panel{border:1px solid #ddd;border-radius:.5rem;padding:1rem;margin:1rem 0}
 .row{display:flex;gap:1rem;flex-wrap:wrap;align-items:flex-end;font-variant-numeric:tabular-nums}
 .k{color:#666;font-size:.8rem;text-transform:uppercase;letter-spacing:.04em}
 button{font:inherit;padding:.45rem .9rem;border-radius:.4rem;border:1px solid #bbb;background:#fff;cursor:pointer}
 button:hover:not(:disabled){background:#f3f3f3}
 button:disabled{opacity:.4;cursor:not-allowed}
 .danger{border-color:#c33;color:#c33}
 select,input{font:inherit;padding:.4rem;border:1px solid #bbb;border-radius:.25rem}
 code{background:#f3f3f3;padding:.1rem .3rem;border-radius:.25rem}
 .pill{display:inline-block;padding:.15rem .5rem;border-radius:1rem;font-size:.75rem;font-weight:600}
 .ACTIVE{background:#e2f7e5;color:#1c6b2b}.PAUSED{background:#fff4d1;color:#8a6100}
 .NOT_CREATED{background:#f1f3f5;color:#555}.BACKFILLED{background:#e3f0ff;color:#1a56b8}
 table{width:100%;border-collapse:collapse;font-size:.9rem;margin-top:.5rem}
 th,td{text-align:left;padding:.4rem .5rem;border-bottom:1px solid #eee;font-variant-numeric:tabular-nums}
 th{color:#666;font-size:.78rem;text-transform:uppercase;letter-spacing:.04em}
 .muted{color:#666;font-size:.85rem}
</style></head><body>
<p><a href="/">← Overview</a></p>
<h1>Temporal Schedules</h1>
<p><strong>GA · Nov 2023 (2024 flagship)</strong> · Durable, inspectable server-side cron replacement with pause, manual trigger, and missed-window backfill.</p>
<div class="panel" data-signals="`+html.EscapeString(seed)+`" data-init="@get('/api/schedules/status?scheduleId=' + encodeURIComponent($scheduleId))">
 <div class="row">
  <div>
   <label class="k" for="scheduleId">Schedule ID</label><br>
   <input id="scheduleId" data-bind="scheduleId" size="24" placeholder="`+defaultScheduleID+`">
  </div>
  <div>
   <label class="k" for="label">Report label</label><br>
   <input id="label" data-bind="label" size="22" placeholder="`+defaultScheduleLabel+`">
  </div>
  <div>
   <label class="k" for="interval">Interval</label><br>
   <select id="interval" data-bind="interval">
    <option value="15s">15s (fast live demo)</option>
    <option value="30s">30s</option>
    <option value="1m">1m</option>
   </select>
  </div>
 </div>
 <div class="row" style="margin-top:1rem">
  <button data-on:click="@post('/api/schedules/create')">Create schedule</button>
  <button data-on:click="@post('/api/schedules/pause')" data-attr:disabled="!$exists || $paused">Pause</button>
  <button data-on:click="@post('/api/schedules/unpause')" data-attr:disabled="!$exists || !$paused">Unpause</button>
  <button data-on:click="@post('/api/schedules/trigger')" data-attr:disabled="!$exists">Trigger now</button>
  <button data-on:click="@post('/api/schedules/backfill')" data-attr:disabled="!$exists">Backfill missed 3m</button>
  <button class="danger" data-on:click="@post('/api/schedules/delete')" data-attr:disabled="!$exists">Delete</button>
  <button data-on:click="@get('/api/schedules/status?scheduleId=' + encodeURIComponent($scheduleId))">Refresh</button>
 </div>
 <p class="muted" data-show="$message !== ''" data-text="$message"></p>
 <p style="color:#a11" data-show="$error !== ''" data-text="$error"></p>
 <div data-on-interval__duration.3s="@get('/api/schedules/status?scheduleId=' + encodeURIComponent($scheduleId))">
  `+initialPanel+`
 </div>
</div>
</body></html>`)
}

// schedulesCreate creates a Temporal Schedule targeting ScheduledReportWorkflow.
func (s *server) schedulesCreate(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}
	req, err := readScheduleRequest(r)
	if err != nil {
		s.replyScheduleError(w, r, http.StatusBadRequest, err)
		return
	}
	interval, err := parseScheduleInterval(req.Interval)
	if err != nil {
		s.replyScheduleError(w, r, http.StatusBadRequest, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	_, err = s.client.ScheduleClient().Create(ctx, client.ScheduleOptions{
		ID: req.ScheduleID,
		Spec: client.ScheduleSpec{
			Intervals: []client.ScheduleIntervalSpec{{Every: interval}},
		},
		Action: &client.ScheduleWorkflowAction{
			ID:        fmt.Sprintf("%s-run", req.ScheduleID),
			Workflow:  workshop.ScheduledReportWorkflow,
			Args:      []any{workshop.ScheduledReportInput{ScheduleID: req.ScheduleID, Label: req.Label}},
			TaskQueue: s.taskQueue,
		},
		Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_SKIP,
	})

	message := fmt.Sprintf("Created schedule %q (%s interval).", req.ScheduleID, interval)
	if err != nil {
		if isScheduleAlreadyExists(err) {
			message = fmt.Sprintf("Schedule %q already exists — showing current state.", req.ScheduleID)
		} else {
			s.replyScheduleError(w, r, http.StatusBadGateway, err)
			return
		}
	}

	snapshot, err := s.fetchScheduleSnapshot(ctx, req.ScheduleID)
	if err != nil {
		s.replyScheduleError(w, r, http.StatusBadGateway, err)
		return
	}
	snapshot.Message = message
	s.replyScheduleSnapshot(w, r, snapshot, message, true)
}

// schedulesControl applies lifecycle commands (pause, unpause, trigger, backfill, delete)
// to an existing Temporal Schedule.
func (s *server) schedulesControl(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	action := r.PathValue("action")
	switch action {
	case "pause", "unpause", "trigger", "backfill", "delete":
	default:
		writeJSON(w, http.StatusNotFound, map[string]any{"error": "unknown action: " + action})
		return
	}

	req, err := readScheduleRequest(r)
	if err != nil {
		s.replyScheduleError(w, r, http.StatusBadRequest, err)
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	handle := s.client.ScheduleClient().GetHandle(ctx, req.ScheduleID)
	var message string
	switch action {
	case "pause":
		err = handle.Pause(ctx, client.SchedulePauseOptions{Note: "Paused from workshop UI"})
		message = fmt.Sprintf("Paused schedule %q.", req.ScheduleID)
	case "unpause":
		err = handle.Unpause(ctx, client.ScheduleUnpauseOptions{Note: "Resumed from workshop UI"})
		message = fmt.Sprintf("Unpaused schedule %q.", req.ScheduleID)
	case "trigger":
		err = handle.Trigger(ctx, client.ScheduleTriggerOptions{Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL})
		message = fmt.Sprintf("Triggered immediate run for %q.", req.ScheduleID)
	case "backfill":
		now := time.Now().UTC()
		err = handle.Backfill(ctx, client.ScheduleBackfillOptions{
			Backfill: []client.ScheduleBackfill{
				{
					Start:   now.Add(-3 * time.Minute),
					End:     now,
					Overlap: enumspb.SCHEDULE_OVERLAP_POLICY_ALLOW_ALL,
				},
			},
		})
		message = fmt.Sprintf("Backfilled missed 3m window for %q.", req.ScheduleID)
	case "delete":
		err = handle.Delete(ctx)
		message = fmt.Sprintf("Deleted schedule %q.", req.ScheduleID)
	}
	if err != nil {
		if isScheduleNotFound(err) {
			s.replyScheduleError(w, r, http.StatusNotFound, err)
			return
		}
		s.replyScheduleError(w, r, http.StatusBadGateway, err)
		return
	}

	snapshot, err := s.fetchScheduleSnapshot(ctx, req.ScheduleID)
	if err != nil {
		s.replyScheduleError(w, r, http.StatusBadGateway, err)
		return
	}
	snapshot.Message = message
	s.replyScheduleSnapshot(w, r, snapshot, message, true)
}

// schedulesStatus describes the current schedule state and recent
// ScheduledReportWorkflow runs.
func (s *server) schedulesStatus(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	scheduleID := strings.TrimSpace(r.URL.Query().Get("scheduleId"))
	if scheduleID == "" {
		scheduleID = defaultScheduleID
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	snapshot, err := s.fetchScheduleSnapshot(ctx, scheduleID)
	if err != nil {
		s.replyScheduleError(w, r, http.StatusBadGateway, err)
		return
	}
	s.replyScheduleSnapshot(w, r, snapshot, "", false)
}

func (s *server) fetchScheduleSnapshot(ctx context.Context, scheduleID string) (scheduleSnapshot, error) {
	snapshot := scheduleSnapshot{
		ScheduleID:    scheduleID,
		State:         "NOT CREATED",
		NextTimes:     []time.Time{},
		RecentActions: []scheduleActionRow{},
		Executions:    []scheduleExecutionRow{},
	}

	handle := s.client.ScheduleClient().GetHandle(ctx, scheduleID)
	desc, err := handle.Describe(ctx)
	if err != nil {
		if !isScheduleNotFound(err) {
			return snapshot, err
		}
	} else if desc != nil {
		snapshot.Exists = true
		snapshot.State = "ACTIVE"
		if desc.Schedule.State != nil {
			snapshot.Paused = desc.Schedule.State.Paused
			snapshot.Note = desc.Schedule.State.Note
			if snapshot.Paused {
				snapshot.State = "PAUSED"
			}
		}
		if desc.Schedule.Spec != nil && len(desc.Schedule.Spec.Intervals) > 0 {
			snapshot.Interval = desc.Schedule.Spec.Intervals[0].Every.String()
		}
		snapshot.ActionCount = desc.Info.NumActions

		limit := min(len(desc.Info.NextActionTimes), 5)
		snapshot.NextTimes = make([]time.Time, 0, limit)
		for _, next := range desc.Info.NextActionTimes[:limit] {
			snapshot.NextTimes = append(snapshot.NextTimes, next.UTC())
		}

		// RecentActions are sorted oldest-to-newest by the server; reverse for UI display.
		for _, action := range slices.Backward(desc.Info.RecentActions) {

			row := scheduleActionRow{
				ScheduleTime: action.ScheduleTime.UTC(),
				ActualTime:   action.ActualTime.UTC(),
			}
			if action.StartWorkflowResult != nil {
				row.WorkflowID = action.StartWorkflowResult.WorkflowID
			}
			snapshot.RecentActions = append(snapshot.RecentActions, row)
		}
	}

	namespace := s.namespace
	if namespace == "" {
		namespace = "default"
	}
	listResp, listErr := s.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: namespace,
		PageSize:  10,
		Query:     `WorkflowType="ScheduledReportWorkflow"`,
	})
	if listErr == nil && listResp != nil {
		dc := converter.GetDefaultDataConverter()
		for _, execution := range listResp.GetExecutions() {
			actualAt := execution.GetStartTime().AsTime().UTC()
			scheduledAt := actualAt
			hasScheduledAttr := false
			runScheduleID := ""

			fields := execution.GetSearchAttributes().GetIndexedFields()
			if payload, ok := fields[workshop.ScheduledStartTimeSearchAttribute]; ok && payload != nil {
				var parsed time.Time
				if err := dc.FromPayload(payload, &parsed); err == nil && !parsed.IsZero() {
					scheduledAt = parsed.UTC()
					hasScheduledAttr = true
				}
			}
			if payload, ok := fields["TemporalScheduledById"]; ok && payload != nil {
				_ = dc.FromPayload(payload, &runScheduleID)
			}

			snapshot.Executions = append(snapshot.Executions, scheduleExecutionRow{
				WorkflowID:  execution.GetExecution().GetWorkflowId(),
				ScheduleID:  runScheduleID,
				Status:      strings.TrimPrefix(execution.GetStatus().String(), "WORKFLOW_EXECUTION_STATUS_"),
				ScheduledAt: scheduledAt,
				ActualAt:    actualAt,
				Backfilled:  hasScheduledAttr && actualAt.Sub(scheduledAt) > workshop.BackfillThreshold,
			})
		}
	}

	return snapshot, nil
}

func (s *server) replyScheduleSnapshot(w http.ResponseWriter, r *http.Request, snapshot scheduleSnapshot, message string, updateMessage bool) {
	if !isDatastar(r) {
		writeJSON(w, http.StatusOK, snapshot)
		return
	}

	sse := datastar.NewSSE(w, r)
	_ = sse.PatchElements(renderSchedulePanel(snapshot))
	signals := map[string]any{
		"exists": snapshot.Exists,
		"paused": snapshot.Paused,
		"state":  snapshot.State,
		"error":  "",
	}
	if updateMessage {
		signals["message"] = message
	}
	_ = sse.MarshalAndPatchSignals(signals)
}

func (s *server) replyScheduleError(w http.ResponseWriter, r *http.Request, statusCode int, err error) {
	if !isDatastar(r) {
		writeJSON(w, statusCode, map[string]any{"error": err.Error()})
		return
	}
	sse := datastar.NewSSE(w, r)
	_ = sse.MarshalAndPatchSignals(map[string]any{
		"error":   err.Error(),
		"message": "",
	})
}

func renderSchedulePanel(snapshot scheduleSnapshot) string {
	stateClass := strings.ReplaceAll(snapshot.State, " ", "_")
	var b strings.Builder
	b.WriteString(`<div id="schedule-panel" class="panel" style="margin-top:1rem">`)
	b.WriteString(`<div class="row">`)
	b.WriteString(`<div><div class="k">Schedule</div><code>` + html.EscapeString(snapshot.ScheduleID) + `</code></div>`)
	b.WriteString(`<div><div class="k">State</div><span class="pill ` + html.EscapeString(stateClass) + `">` + html.EscapeString(snapshot.State) + `</span></div>`)
	b.WriteString(`<div><div class="k">Actions taken</div><span>` + fmt.Sprintf("%d", snapshot.ActionCount) + `</span></div>`)
	if snapshot.Interval != "" {
		b.WriteString(`<div><div class="k">Interval</div><code>` + html.EscapeString(snapshot.Interval) + `</code></div>`)
	}
	if snapshot.Note != "" {
		b.WriteString(`<div><div class="k">Note</div><span>` + html.EscapeString(snapshot.Note) + `</span></div>`)
	}
	b.WriteString(`</div>`)

	b.WriteString(`<h3 style="margin-top:1rem">Next scheduled times</h3>`)
	if len(snapshot.NextTimes) == 0 {
		b.WriteString(`<p class="muted">None scheduled (create or unpause the schedule).</p>`)
	} else {
		b.WriteString(`<ul>`)
		for _, t := range snapshot.NextTimes {
			b.WriteString(`<li><code>` + html.EscapeString(t.Format("15:04:05 UTC")) + `</code></li>`)
		}
		b.WriteString(`</ul>`)
	}

	b.WriteString(`<h3>Recent schedule actions</h3>`)
	if len(snapshot.RecentActions) == 0 {
		b.WriteString(`<p class="muted">No actions taken yet.</p>`)
	} else {
		b.WriteString(`<table><thead><tr><th>Scheduled</th><th>Actual</th><th>Workflow ID</th></tr></thead><tbody>`)
		for _, action := range snapshot.RecentActions {
			b.WriteString(`<tr><td>` + html.EscapeString(action.ScheduleTime.Format("15:04:05 UTC")) + `</td><td>` + html.EscapeString(action.ActualTime.Format("15:04:05 UTC")) + `</td><td><code>` + html.EscapeString(action.WorkflowID) + `</code></td></tr>`)
		}
		b.WriteString(`</tbody></table>`)
	}

	b.WriteString(`<h3 style="margin-top:1rem">Recent ScheduledReportWorkflow executions</h3>`)
	if len(snapshot.Executions) == 0 {
		b.WriteString(`<p class="muted">No ScheduledReportWorkflow runs recorded yet.</p>`)
	} else {
		b.WriteString(`<table><thead><tr><th>Workflow ID</th><th>Status</th><th>Scheduled</th><th>Actual</th><th>Kind</th></tr></thead><tbody>`)
		for _, exec := range snapshot.Executions {
			kind := `regular`
			if exec.Backfilled {
				kind = `<span class="pill BACKFILLED">backfilled</span>`
			}
			b.WriteString(`<tr><td><code>` + html.EscapeString(exec.WorkflowID) + `</code></td><td>` + html.EscapeString(exec.Status) + `</td><td>` + html.EscapeString(exec.ScheduledAt.Format("15:04:05 UTC")) + `</td><td>` + html.EscapeString(exec.ActualAt.Format("15:04:05 UTC")) + `</td><td>` + kind + `</td></tr>`)
		}
		b.WriteString(`</tbody></table>`)
	}

	b.WriteString(`</div>`)
	return b.String()
}

func readScheduleRequest(r *http.Request) (scheduleRequest, error) {
	var req scheduleRequest
	ct := r.Header.Get("Content-Type")
	if isDatastar(r) || strings.Contains(ct, "application/json") {
		if r.Body != nil && r.ContentLength != 0 {
			if err := datastar.ReadSignals(r, &req); err != nil {
				return req, err
			}
		}
	} else if strings.Contains(ct, "application/x-www-form-urlencoded") || strings.Contains(ct, "multipart/form-data") {
		req.ScheduleID = r.FormValue("scheduleId")
		req.Label = r.FormValue("label")
		req.Interval = r.FormValue("interval")
	} else if r.Body != nil && r.ContentLength != 0 {
		if err := datastar.ReadSignals(r, &req); err != nil {
			return req, err
		}
	}

	if req.ScheduleID == "" {
		req.ScheduleID = r.URL.Query().Get("scheduleId")
	}
	if req.Label == "" {
		req.Label = r.URL.Query().Get("label")
	}
	if req.Interval == "" {
		req.Interval = r.URL.Query().Get("interval")
	}

	req.ScheduleID = strings.TrimSpace(req.ScheduleID)
	req.Label = strings.TrimSpace(req.Label)
	req.Interval = strings.TrimSpace(req.Interval)

	if req.ScheduleID == "" {
		req.ScheduleID = defaultScheduleID
	}
	if req.Label == "" {
		req.Label = defaultScheduleLabel
	}
	if req.Interval == "" {
		req.Interval = defaultScheduleInterval
	}
	return req, nil
}

func parseScheduleInterval(raw string) (time.Duration, error) {
	if raw == "" {
		return 15 * time.Second, nil
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("invalid interval %q", raw)
	}
	return d, nil
}

func isScheduleNotFound(err error) bool {
	var notFound *serviceerror.NotFound
	return errors.As(err, &notFound) || status.Code(err) == codes.NotFound
}

func isScheduleAlreadyExists(err error) bool {
	var alreadyExists *serviceerror.AlreadyExists
	return errors.As(err, &alreadyExists) || status.Code(err) == codes.AlreadyExists
}
