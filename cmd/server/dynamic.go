package main

import (
	"context"
	"fmt"
	"html"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/leowmjw/go-temporal-workshop-2026/internal/workshop"
	"github.com/starfederation/datastar-go/datastar"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/sdk/client"
)

// dynamicPage is the name-router playground. Every operation button starts a
// workflow type that is not registered anywhere, so the call falls through to
// DynamicWorkflow on the worker.
func (s *server) dynamicPage(w http.ResponseWriter, r *http.Request) {
	var options strings.Builder
	for _, quote := range workshop.Quotes {
		options.WriteString(
			`<option value="` + strconv.Itoa(quote.ID) + `">` +
				html.EscapeString(quote.Text) + ` — ` + html.EscapeString(quote.Author) +
				`</option>`,
		)
	}

	var operations strings.Builder
	for _, name := range workshop.DynamicOperationNames() {
		operations.WriteString(
			`<button data-on:click="$operation='` + html.EscapeString(name) + `'; @post('/api/dynamic/run')">` +
				html.EscapeString(name) + `</button>`,
		)
	}

	seed := `{"operation":"reverse-quote","quoteId":1,"registered":false,"running":false,"error":"","result":null}`

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width">
<title>Dynamic Workflows and Activities</title><script type="module" src="/static/datastar.js"></script>
<style>
 body{font:16px system-ui;max-width:900px;margin:auto;padding:2rem;color:#111}
 .panel{border:1px solid #ddd;border-radius:.5rem;padding:1rem;margin:1rem 0}
 .row{display:flex;gap:1.5rem;flex-wrap:wrap;font-variant-numeric:tabular-nums}
 .k{color:#666;font-size:.8rem;text-transform:uppercase;letter-spacing:.04em}
 button{font:inherit;padding:.45rem .9rem;border-radius:.4rem;border:1px solid #bbb;background:#fff;cursor:pointer}
 button:hover:not(:disabled){background:#f3f3f3}
 button:disabled{opacity:.4;cursor:not-allowed}
 select,input{font:inherit;padding:.4rem;border:1px solid #bbb;border-radius:.25rem}
 code{background:#f3f3f3;padding:.1rem .3rem;border-radius:.25rem}
 blockquote{margin:1rem 0;padding-left:1rem;border-left:3px solid #2f6feb;font-size:1.05rem}
 .pill{display:inline-block;padding:.15rem .5rem;border-radius:1rem;font-size:.75rem;font-weight:600}
 .dynamic{background:#e3f0ff;color:#1a56b8}.static{background:#e2f7e5;color:#1c6b2b}
 ol.trace li{margin:.3rem 0}
 .muted{color:#666;font-size:.85rem}
</style></head><body>
<p><a href="/">← Overview</a></p>
<h1>Dynamic Workflows and Activities</h1>
<p><strong>Go SDK · July 2025</strong></p>
<p>A worker can accept named fallback handlers instead of a generated switch of wrapper functions. Every operation below starts a Workflow whose type name is registered <em>nowhere</em> — the worker hands it to <code>DynamicWorkflow</code>. Some operations then call an Activity that is not registered either, so it falls through to <code>DynamicActivity</code>.</p>
<div class="panel" data-signals="` + html.EscapeString(seed) + `">
 <div class="row">
  <div>
   <label class="k" for="quote">Quote</label><br>
   <select id="quote" data-bind="quoteId">` + options.String() + `</select>
  </div>
  <div>
   <label class="k" for="custom">Or any name you like</label><br>
   <input id="custom" data-bind="operation" size="24" placeholder="reverse-quote">
  </div>
 </div>
 <p class="row" style="margin-top:1rem">` + operations.String() + `</p>
 <p><label><input type="checkbox" data-bind="registered"> Run as a registered workflow (<code>StateWorkflow</code>) to see the contrast — it reports <code>static</code> instead of <code>dynamic</code></label></p>
 <p class="muted">Pressing a button sets the operation and runs it. A name that is not a known operation still succeeds — it is echoed by the dynamic handler.</p>
</div>
<div class="panel">
 <div class="row">
  <div><div class="k">Workflow type requested</div><code data-text="$result ? $result.requestedWorkflowType : '—'"></code></div>
  <div><div class="k">Handled by</div><span class="pill" data-class="{'dynamic':$result && $result.handledBy==='dynamic','static':$result && $result.handledBy==='static'}" data-text="$result ? $result.handledBy : '—'"></span></div>
 </div>
 <blockquote data-show="$result && $result.quote">
  <span data-text="$result && $result.quote ? $result.quote.text : ''"></span> — <em data-text="$result && $result.quote ? $result.quote.author : ''"></em>
 </blockquote>
 <p><span class="k">Result</span> <code data-text="$result ? $result.result : '—'"></code></p>
 <p data-show="$result && $result.activity">
  <span class="k">Activity requested</span> <code data-text="$result && $result.activity ? $result.activity.requestedName : ''"></code>
  · <span class="k">handled by</span> <span data-text="$result && $result.activity ? $result.activity.handledBy : ''"></span>
  · <span class="k">attempt</span> <span data-text="$result && $result.activity ? $result.activity.attempt : ''"></span>
 </p>
 <p class="muted" data-show="$result" data-text="$result ? $result.explanation : ''"></p>
 <p data-show="$error" style="color:#a11" data-text="$error"></p>
 <p data-show="$running" class="muted">running…</p>
</div>
</body></html>`))
}

// dynamicRun starts a workflow by the requested type name and waits for it. When
// the name is unregistered the worker routes it to DynamicWorkflow.
func (s *server) dynamicRun(w http.ResponseWriter, r *http.Request) {
	if s.client == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{"error": "Temporal server is not running"})
		return
	}

	var request struct {
		Operation  string `json:"operation"`
		QuoteID    any    `json:"quoteId"`
		Registered bool   `json:"registered"`
	}
	if err := datastar.ReadSignals(r, &request); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error()})
		return
	}

	operation := strings.TrimSpace(request.Operation)
	if operation == "" {
		operation = workshop.DynamicOperationReverse
	}
	quoteID := coerceQuoteID(request.QuoteID)
	if _, ok := workshop.QuoteByID(quoteID); !ok {
		quoteID = workshop.Quotes[0].ID
	}

	// The registered workflow proves the contrast: same endpoint, a name the
	// worker does know, reported as "static".
	if request.Registered {
		operation = "StateWorkflow"
	}

	call := workshop.DynamicCall{Operation: operation, QuoteID: quoteID}
	options := client.StartWorkflowOptions{
		ID:        fmt.Sprintf("%s-%d-%d", sanitiseWorkflowID(operation), quoteID, time.Now().UnixNano()),
		TaskQueue: s.taskQueue,
	}

	ctx, cancel := context.WithTimeout(r.Context(), 15*time.Second)
	defer cancel()

	// The registered branch exists only to show the contrast. StateWorkflow holds
	// an open execution on purpose, so start it and report without waiting.
	if request.Registered {
		run, err := s.client.ExecuteWorkflow(ctx, options, operation, 0)
		if err != nil {
			s.dynamicReply(w, r, nil, err)
			return
		}
		s.dynamicReply(w, r, map[string]any{
			"requestedWorkflowType":    operation,
			"handledBy":                "static",
			"workflowTypeSeenByWorker": operation,
			"call":                     call,
			"workflowId":               run.GetID(),
			"result":                   "started — StateWorkflow stays open to accept updates",
			"explanation":              fmt.Sprintf("%q is registered, so the worker ran the concrete implementation; the dynamic handler never ran.", operation),
		}, nil)
		return
	}

	run, err := s.client.ExecuteWorkflow(ctx, options, operation, call)
	if err != nil {
		s.dynamicReply(w, r, nil, err)
		return
	}

	var result workshop.DynamicResult
	if err := run.Get(ctx, &result); err != nil {
		s.dynamicReply(w, r, nil, err)
		return
	}
	if history, err := s.dynamicActivityNames(ctx, run.GetID(), run.GetRunID()); err == nil {
		result.HistoryActivityNames = history
	}

	s.dynamicReply(w, r, result, nil)
}

// dynamicReply answers either with JSON or with a signal patch for DataStar.
func (s *server) dynamicReply(w http.ResponseWriter, r *http.Request, payload any, failure error) {
	if !isDatastar(r) {
		if failure != nil {
			writeJSON(w, http.StatusBadGateway, map[string]any{"error": failure.Error()})
			return
		}
		writeJSON(w, http.StatusOK, payload)
		return
	}

	sse := datastar.NewSSE(w, r)
	signals := map[string]any{"running": false}
	if failure != nil {
		signals["error"] = failure.Error()
		signals["result"] = nil
	} else {
		signals["error"] = ""
		signals["result"] = payload
	}
	_ = sse.MarshalAndPatchSignals(signals)
}

// dynamicActivityNames lists the activity types actually written to history, so
// the page can show the unregistered names the server recorded.
func (s *server) dynamicActivityNames(ctx context.Context, workflowID, runID string) ([]string, error) {
	iterator := s.client.GetWorkflowHistory(ctx, workflowID, runID, false, enumspb.HISTORY_EVENT_FILTER_TYPE_ALL_EVENT)
	names := make([]string, 0, 2)
	for iterator.HasNext() {
		event, err := iterator.Next()
		if err != nil {
			return nil, err
		}
		attributes := event.GetActivityTaskScheduledEventAttributes()
		if attributes == nil {
			continue
		}
		names = append(names, attributes.GetActivityType().GetName())
	}
	return names, nil
}

func coerceQuoteID(value any) int {
	switch typed := value.(type) {
	case float64:
		return int(typed)
	case int:
		return typed
	case string:
		if parsed, err := strconv.Atoi(typed); err == nil {
			return parsed
		}
	}
	return workshop.Quotes[0].ID
}

func sanitiseWorkflowID(name string) string {
	var cleaned strings.Builder
	for _, char := range name {
		switch {
		case char >= 'a' && char <= 'z', char >= 'A' && char <= 'Z', char >= '0' && char <= '9', char == '-', char == '_':
			cleaned.WriteRune(char)
		default:
			cleaned.WriteRune('-')
		}
	}
	return cleaned.String()
}
