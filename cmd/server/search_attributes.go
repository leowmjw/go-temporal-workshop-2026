package main

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/leowmjw/go-temporal-workshop-2026/internal/workshop"
	"github.com/starfederation/datastar-go/datastar"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
)

type searchAttributesSignals struct {
	Title             string `json:"title"`
	Team              string `json:"team"`
	Env               string `json:"env"`
	Priority          any    `json:"priority"`
	WorkflowID        string `json:"workflowId"`
	FilterTeam        string `json:"filterTeam"`
	FilterEnv         string `json:"filterEnv"`
	FilterMinPriority any    `json:"filterMinPriority"`
	OnlyRunning       bool   `json:"onlyRunning"`
}

type searchAttributeRow struct {
	WorkflowID string `json:"workflowId"`
	RunID      string `json:"runId"`
	Team       string `json:"team"`
	Env        string `json:"env"`
	Priority   int64  `json:"priority"`
	Status     string `json:"status"`
	Started    string `json:"started"`
}

// searchAttributesPage renders the Typed Search Attributes scenario UI.
func (s *server) searchAttributesPage(w http.ResponseWriter, r *http.Request) {
	seed := `{"title":"deploy-ledger-fix","team":"payments","env":"prod","priority":20,"workflowId":"","filterTeam":"","filterEnv":"","filterMinPriority":"0","onlyRunning":false}`

	writeHTML(w, `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Typed Search Attributes</title><script type="module" src="/static/datastar.js"></script>
<style>
 body{font:16px system-ui;max-width:960px;margin:auto;padding:2rem;color:#111}
 .panel{border:1px solid #ddd;border-radius:.5rem;padding:1rem;margin:1rem 0}
 .row{display:flex;gap:1rem;flex-wrap:wrap;align-items:flex-end;font-variant-numeric:tabular-nums}
 .k{color:#666;font-size:.8rem;text-transform:uppercase;letter-spacing:.04em}
 button{font:inherit;padding:.45rem .9rem;border-radius:.4rem;border:1px solid #bbb;background:#fff;cursor:pointer}
 button:hover:not(:disabled){background:#f3f3f3}
 select,input{font:inherit;padding:.4rem;border:1px solid #bbb;border-radius:.25rem}
 code{background:#f3f3f3;padding:.15rem .35rem;border-radius:.25rem}
 table{width:100%;border-collapse:collapse;margin-top:.75rem;font-size:.92rem}
 th,td{text-align:left;padding:.5rem .4rem;border-bottom:1px solid #eee;vertical-align:middle}
 th{color:#555;font-size:.8rem;text-transform:uppercase;letter-spacing:.04em}
 .pill{display:inline-block;padding:.15rem .5rem;border-radius:1rem;font-size:.75rem;font-weight:600}
 .RUNNING{background:#e3f0ff;color:#1a56b8}
 .COMPLETED{background:#e2f7e5;color:#1c6b2b}
 .CANCELED,.TERMINATED,.FAILED,.TIMED_OUT{background:#fde8e8;color:#a11}
 .muted{color:#666;font-size:.85rem}
 .actions{display:flex;gap:.4rem;flex-wrap:wrap}
</style></head><body>
<p><a href="/">← Overview</a></p>
<h1>Typed Search Attributes</h1>
<p><strong>Go SDK v1.28 · July 2024</strong> — replaces stringly-typed search attribute maps and error-prone raw query strings.</p>
<div data-signals="`+html.EscapeString(seed)+`">
 <div class="panel">
  <h2>1. Start a tagged workflow</h2>
  <div class="row">
   <div>
    <label class="k" for="sa-title">Title</label><br>
    <input id="sa-title" data-bind="title" size="24" value="deploy-ledger-fix">
   </div>
   <div>
    <label class="k" for="sa-team">Team</label><br>
    <select id="sa-team" data-bind="team">
     <option value="payments">payments</option>
     <option value="platform">platform</option>
     <option value="ml">ml</option>
    </select>
   </div>
   <div>
    <label class="k" for="sa-env">Env</label><br>
    <select id="sa-env" data-bind="env">
     <option value="prod">prod</option>
     <option value="staging">staging</option>
     <option value="dev">dev</option>
    </select>
   </div>
   <div>
    <label class="k" for="sa-priority">Priority (1–100)</label><br>
    <input id="sa-priority" data-bind="priority" type="number" min="1" max="100" value="20" style="width:6rem">
   </div>
   <div>
    <button data-on:click="@post('/api/search-attributes/create')">Start tagged workflow</button>
   </div>
  </div>
  <div id="sa-status" class="muted" style="margin-top:.75rem"></div>
 </div>

 <div class="panel">
  <h2>2. Typed Visibility filter</h2>
  <div class="row">
   <div>
    <label class="k" for="filter-team">Team</label><br>
    <select id="filter-team" data-bind="filterTeam" data-on:change="@get('/api/search-attributes/list')">
     <option value="">Any</option>
     <option value="payments">payments</option>
     <option value="platform">platform</option>
     <option value="ml">ml</option>
    </select>
   </div>
   <div>
    <label class="k" for="filter-env">Env</label><br>
    <select id="filter-env" data-bind="filterEnv" data-on:change="@get('/api/search-attributes/list')">
     <option value="">Any</option>
     <option value="prod">prod</option>
     <option value="staging">staging</option>
     <option value="dev">dev</option>
    </select>
   </div>
   <div>
    <label class="k" for="filter-priority">Min priority</label><br>
    <select id="filter-priority" data-bind="filterMinPriority" data-on:change="@get('/api/search-attributes/list')">
     <option value="0">0 (any)</option>
     <option value="10">10+</option>
     <option value="50">50+</option>
     <option value="80">80+</option>
    </select>
   </div>
   <div>
    <label><input type="checkbox" data-bind="onlyRunning" data-on:change="@get('/api/search-attributes/list')"> Only running</label>
   </div>
   <div>
    <button data-on:click="@get('/api/search-attributes/list')">Refresh</button>
   </div>
  </div>
 </div>

 <div class="panel" data-init="@get('/api/search-attributes/list')">
  <h2>3. Matching executions</h2>
  <div id="sa-results"><p class="muted">Loading Visibility executions…</p></div>
 </div>
</div>
</body></html>`)
}

// searchAttributesCreate ensures Search Attributes are registered, starts a
// TaggedWorkWorkflow with TypedSearchAttributes, and refreshes the results.
func (s *server) searchAttributesCreate(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	signals := parseSearchAttributeSignals(r)
	title := strings.TrimSpace(signals.Title)
	if title == "" {
		title = "deploy-ledger-fix"
	}
	team := strings.TrimSpace(signals.Team)
	if team == "" {
		team = "payments"
	}
	env := strings.TrimSpace(signals.Env)
	if env == "" {
		env = "prod"
	}
	priority := clampPriority(coerceInt64(signals.Priority, 20))

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	if err := workshop.EnsureSearchAttributes(ctx, s.client, s.namespace); err != nil {
		s.replySearchAttributeError(w, r, http.StatusBadGateway, err)
		return
	}

	wfID := fmt.Sprintf("tagged-%s-%d", sanitiseWorkflowID(title), time.Now().UnixNano())
	run, err := s.client.ExecuteWorkflow(ctx, client.StartWorkflowOptions{
		ID:        wfID,
		TaskQueue: s.taskQueue,
		TypedSearchAttributes: temporal.NewSearchAttributes(
			workshop.AttrTeam.ValueSet(team),
			workshop.AttrEnv.ValueSet(env),
			workshop.AttrPriority.ValueSet(priority),
		),
	}, workshop.TaggedWorkWorkflow, workshop.TaggedWorkInput{
		Title:    title,
		Team:     team,
		Env:      env,
		Priority: priority,
	})
	if err != nil {
		s.replySearchAttributeError(w, r, http.StatusBadGateway, err)
		return
	}

	if isDatastar(r) {
		sse := datastar.NewSSE(w, r)
		_ = sse.PatchElements(`<div id="sa-status" class="muted">Started workflow <code>` + html.EscapeString(run.GetID()) + `</code> (team=<code>` + html.EscapeString(team) + `</code>, env=<code>` + html.EscapeString(env) + `</code>, priority=<code>` + strconv.FormatInt(priority, 10) + `</code>). Visibility indexes new runs within a moment — click Refresh if it does not appear immediately.</div>`)
		query, rows, listErr := s.querySearchAttributeRows(ctx, filterFromSignals(signals))
		if listErr == nil {
			_ = sse.PatchElements(renderSearchAttributesResults(query, rows))
		}
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"workflowId": run.GetID(),
		"runId":      run.GetRunID(),
		"team":       team,
		"env":        env,
		"priority":   priority,
	})
}

// searchAttributesEscalate sends the Escalate workflow update so
// workflow.UpsertTypedSearchAttributes updates Visibility live.
func (s *server) searchAttributesEscalate(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	signals := parseSearchAttributeSignals(r)
	wfID := strings.TrimSpace(signals.WorkflowID)
	if wfID == "" {
		wfID = strings.TrimSpace(r.URL.Query().Get("workflowId"))
	}
	if wfID == "" {
		wfID = strings.TrimSpace(r.FormValue("workflowId"))
	}
	if wfID == "" {
		s.replySearchAttributeError(w, r, http.StatusBadRequest, fmt.Errorf("workflowId is required"))
		return
	}

	priority := clampPriority(coerceInt64(signals.Priority, 90))
	env := strings.TrimSpace(signals.Env)
	if rawPriority := r.URL.Query().Get("priority"); rawPriority != "" {
		priority = clampPriority(coerceInt64(rawPriority, priority))
		env = strings.TrimSpace(r.URL.Query().Get("env"))
	} else if qEnv := strings.TrimSpace(r.URL.Query().Get("env")); qEnv != "" {
		env = qEnv
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	handle, err := s.client.UpdateWorkflow(ctx, client.UpdateWorkflowOptions{
		WorkflowID:   wfID,
		UpdateName:   workshop.TaggedWorkEscalateUpdate,
		Args:         []any{workshop.EscalateRequest{Priority: priority, Env: env}},
		WaitForStage: client.WorkflowUpdateStageCompleted,
	})
	if err != nil {
		s.replySearchAttributeError(w, r, http.StatusBadGateway, err)
		return
	}

	var state workshop.TaggedWorkState
	if err := handle.Get(ctx, &state); err != nil {
		s.replySearchAttributeError(w, r, http.StatusBadGateway, err)
		return
	}

	if isDatastar(r) {
		sse := datastar.NewSSE(w, r)
		_ = sse.PatchElements(`<div id="sa-status" class="muted">Escalated <code>` + html.EscapeString(wfID) + `</code> to priority <code>` + strconv.FormatInt(state.Priority, 10) + `</code> (updates: ` + strconv.Itoa(state.Updates) + `).</div>`)
		query, rows, listErr := s.querySearchAttributeRows(ctx, filterFromSignals(signals))
		if listErr == nil {
			_ = sse.PatchElements(renderSearchAttributesResults(query, rows))
		}
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"workflowId": wfID, "state": state})
}

// searchAttributesFinish sends the Finish signal to close a running TaggedWorkWorkflow.
func (s *server) searchAttributesFinish(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	signals := parseSearchAttributeSignals(r)
	wfID := strings.TrimSpace(signals.WorkflowID)
	if wfID == "" {
		wfID = strings.TrimSpace(r.URL.Query().Get("workflowId"))
	}
	if wfID == "" {
		wfID = strings.TrimSpace(r.FormValue("workflowId"))
	}
	if wfID == "" {
		s.replySearchAttributeError(w, r, http.StatusBadRequest, fmt.Errorf("workflowId is required"))
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	if err := s.client.SignalWorkflow(ctx, wfID, "", workshop.TaggedWorkFinishSignal, nil); err != nil {
		s.replySearchAttributeError(w, r, http.StatusBadGateway, err)
		return
	}

	if isDatastar(r) {
		sse := datastar.NewSSE(w, r)
		_ = sse.PatchElements(`<div id="sa-status" class="muted">Signaled <code>` + html.EscapeString(wfID) + `</code> to finish.</div>`)
		query, rows, listErr := s.querySearchAttributeRows(ctx, filterFromSignals(signals))
		if listErr == nil {
			_ = sse.PatchElements(renderSearchAttributesResults(query, rows))
		}
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"workflowId": wfID, "signaled": workshop.TaggedWorkFinishSignal})
}

// searchAttributesList queries Temporal Visibility using BuildSearchAttributeQuery
// and decodes each execution's typed Search Attributes.
func (s *server) searchAttributesList(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	signals := parseSearchAttributeSignals(r)
	filter := filterFromSignals(signals)

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	query, rows, err := s.querySearchAttributeRows(ctx, filter)
	if err != nil {
		s.replySearchAttributeError(w, r, http.StatusBadGateway, err)
		return
	}

	if isDatastar(r) {
		sse := datastar.NewSSE(w, r)
		_ = sse.PatchElements(renderSearchAttributesResults(query, rows))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{"query": query, "executions": rows})
}

func (s *server) querySearchAttributeRows(ctx context.Context, filter workshop.SearchFilter) (string, []searchAttributeRow, error) {
	if err := workshop.EnsureSearchAttributes(ctx, s.client, s.namespace); err != nil {
		return "", nil, err
	}

	query := workshop.BuildSearchAttributeQuery(filter)
	resp, err := s.client.ListWorkflow(ctx, &workflowservice.ListWorkflowExecutionsRequest{
		Namespace: s.namespace,
		PageSize:  25,
		Query:     query,
	})
	if err != nil {
		return query, nil, err
	}

	dc := converter.GetDefaultDataConverter()
	rows := make([]searchAttributeRow, 0, len(resp.GetExecutions()))
	for _, exec := range resp.GetExecutions() {
		attrs := workshop.DecodeSearchAttributes(dc, exec.GetSearchAttributes())
		team, _ := attrs.GetKeyword(workshop.AttrTeam)
		env, _ := attrs.GetKeyword(workshop.AttrEnv)
		priority, _ := attrs.GetInt64(workshop.AttrPriority)

		rows = append(rows, searchAttributeRow{
			WorkflowID: exec.GetExecution().GetWorkflowId(),
			RunID:      exec.GetExecution().GetRunId(),
			Team:       team,
			Env:        env,
			Priority:   priority,
			Status:     strings.TrimPrefix(exec.GetStatus().String(), "WORKFLOW_EXECUTION_STATUS_"),
			Started:    exec.GetStartTime().AsTime().Format("15:04:05"),
		})
	}
	return query, rows, nil
}

func renderSearchAttributesResults(query string, rows []searchAttributeRow) string {
	var out strings.Builder
	out.WriteString(`<div id="sa-results">`)
	out.WriteString(`<p><span class="k">Visibility query</span> <code>` + html.EscapeString(query) + `</code></p>`)
	if len(rows) == 0 {
		out.WriteString(`<p class="muted">No matching executions found.</p></div>`)
		return out.String()
	}

	out.WriteString(`<table><thead><tr><th>Workflow ID</th><th>Team</th><th>Env</th><th>Priority</th><th>Status</th><th>Actions</th></tr></thead><tbody>`)
	for _, row := range rows {
		out.WriteString(`<tr>`)
		out.WriteString(`<td><code>` + html.EscapeString(row.WorkflowID) + `</code></td>`)
		out.WriteString(`<td><code>` + html.EscapeString(row.Team) + `</code></td>`)
		out.WriteString(`<td><code>` + html.EscapeString(row.Env) + `</code></td>`)
		out.WriteString(`<td>` + strconv.FormatInt(row.Priority, 10) + `</td>`)
		out.WriteString(`<td><span class="pill ` + html.EscapeString(row.Status) + `">` + html.EscapeString(row.Status) + `</span></td>`)
		out.WriteString(`<td>`)
		if row.Status == "RUNNING" {
			wfQuery := url.QueryEscape(row.WorkflowID)
			out.WriteString(`<div class="actions">`)
			out.WriteString(`<button data-on:click="@post('/api/search-attributes/escalate?workflowId=` + wfQuery + `&amp;priority=90')">Escalate to P90</button>`)
			out.WriteString(`<button data-on:click="@post('/api/search-attributes/finish?workflowId=` + wfQuery + `')">Finish</button>`)
			out.WriteString(`</div>`)
		} else {
			out.WriteString(`<span class="muted">—</span>`)
		}
		out.WriteString(`</td></tr>`)
	}
	out.WriteString(`</tbody></table></div>`)
	return out.String()
}

func (s *server) replySearchAttributeError(w http.ResponseWriter, r *http.Request, statusCode int, err error) {
	if isDatastar(r) {
		sse := datastar.NewSSE(w, r)
		_ = sse.PatchElements(`<div id="sa-status" style="color:#a11">` + html.EscapeString(err.Error()) + `</div>`)
		return
	}
	writeJSON(w, statusCode, map[string]any{"error": err.Error()})
}

func parseSearchAttributeSignals(r *http.Request) searchAttributesSignals {
	var signals searchAttributesSignals
	if err := datastar.ReadSignals(r, &signals); err != nil && r.Body != nil && r.Method != http.MethodGet {
		_ = json.NewDecoder(r.Body).Decode(&signals)
	}
	q := r.URL.Query()
	if signals.FilterTeam == "" {
		signals.FilterTeam = q.Get("filterTeam")
	}
	if signals.FilterEnv == "" {
		signals.FilterEnv = q.Get("filterEnv")
	}
	if signals.FilterMinPriority == nil && q.Get("filterMinPriority") != "" {
		signals.FilterMinPriority = q.Get("filterMinPriority")
	}
	if !signals.OnlyRunning && q.Get("onlyRunning") == "true" {
		signals.OnlyRunning = true
	}
	return signals
}

func filterFromSignals(signals searchAttributesSignals) workshop.SearchFilter {
	return workshop.SearchFilter{
		Team:        strings.TrimSpace(signals.FilterTeam),
		Env:         strings.TrimSpace(signals.FilterEnv),
		MinPriority: coerceInt64(signals.FilterMinPriority, 0),
		OnlyRunning: signals.OnlyRunning,
	}
}

func coerceInt64(value any, fallback int64) int64 {
	switch typed := value.(type) {
	case float64:
		return int64(typed)
	case int64:
		return typed
	case int:
		return int64(typed)
	case string:
		if parsed, err := strconv.ParseInt(strings.TrimSpace(typed), 10, 64); err == nil {
			return parsed
		}
	}
	return fallback
}

func clampPriority(priority int64) int64 {
	if priority < 1 {
		return 1
	}
	if priority > 100 {
		return 100
	}
	return priority
}
