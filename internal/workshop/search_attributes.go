package workshop

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/operatorservice/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/workflow"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	TaggedWorkWorkflowName   = "TaggedWorkWorkflow"
	TaggedWorkEscalateUpdate = "Escalate"
	TaggedWorkFinishSignal   = "Finish"
	TaggedWorkStateQuery     = "State"
)

// Typed Search Attribute keys shared across workflow starts, live upserts,
// Visibility queries, and execution decoding.
var (
	AttrTeam     = temporal.NewSearchAttributeKeyKeyword("WorkshopTeam")
	AttrEnv      = temporal.NewSearchAttributeKeyKeyword("WorkshopEnv")
	AttrPriority = temporal.NewSearchAttributeKeyInt64("WorkshopPriority")
)

// SearchFilter narrows Visibility queries for TaggedWorkWorkflow executions.
type SearchFilter struct {
	Team        string `json:"team"`
	Env         string `json:"env"`
	MinPriority int64  `json:"minPriority"`
	OnlyRunning bool   `json:"onlyRunning"`
}

// TaggedWorkInput configures a TaggedWorkWorkflow execution.
type TaggedWorkInput struct {
	Title    string `json:"title"`
	Team     string `json:"team"`
	Env      string `json:"env"`
	Priority int64  `json:"priority"`
}

// EscalateRequest updates the workflow's priority (and optionally env) live.
type EscalateRequest struct {
	Priority int64  `json:"priority"`
	Env      string `json:"env,omitempty"`
}

// TaggedWorkState is the queryable and final state of TaggedWorkWorkflow.
type TaggedWorkState struct {
	Title    string `json:"title"`
	Team     string `json:"team"`
	Env      string `json:"env"`
	Priority int64  `json:"priority"`
	Updates  int    `json:"updates"`
}

// EnsureSearchAttributes registers the workshop's typed Search Attributes on
// the target namespace and treats AlreadyExists as a no-op so callers can invoke
// it idempotently.
func EnsureSearchAttributes(ctx context.Context, c client.Client, namespace string) error {
	if c == nil {
		return fmt.Errorf("temporal client is nil")
	}
	_, err := c.OperatorService().AddSearchAttributes(ctx, &operatorservice.AddSearchAttributesRequest{
		Namespace: namespace,
		SearchAttributes: map[string]enumspb.IndexedValueType{
			AttrTeam.GetName():     AttrTeam.GetValueType(),
			AttrEnv.GetName():      AttrEnv.GetValueType(),
			AttrPriority.GetName(): AttrPriority.GetValueType(),
		},
	})
	if err == nil {
		return nil
	}
	var alreadyExists *serviceerror.AlreadyExists
	if errors.As(err, &alreadyExists) || status.Code(err) == codes.AlreadyExists {
		return nil
	}
	return err
}

// BuildSearchAttributeQuery builds a Temporal Visibility SQL query scoped to
// TaggedWorkWorkflow using the typed Search Attribute keys.
func BuildSearchAttributeQuery(filter SearchFilter) string {
	clauses := []string{
		fmt.Sprintf(`WorkflowType = %q`, TaggedWorkWorkflowName),
	}
	if filter.Team != "" {
		clauses = append(clauses, fmt.Sprintf("%s = %s", AttrTeam.GetName(), quoteVisibilityKeyword(filter.Team)))
	}
	if filter.Env != "" {
		clauses = append(clauses, fmt.Sprintf("%s = %s", AttrEnv.GetName(), quoteVisibilityKeyword(filter.Env)))
	}
	if filter.MinPriority > 0 {
		clauses = append(clauses, fmt.Sprintf("%s >= %d", AttrPriority.GetName(), filter.MinPriority))
	}
	if filter.OnlyRunning {
		clauses = append(clauses, `ExecutionStatus = "Running"`)
	}
	return strings.Join(clauses, " AND ")
}

func quoteVisibilityKeyword(value string) string {
	// Escape backslashes and single quotes so untrusted values cannot break out
	// of a Visibility SQL string literal.
	escaped := strings.ReplaceAll(value, `\`, `\\`)
	escaped = strings.ReplaceAll(escaped, `'`, `''`)
	return "'" + escaped + "'"
}

// DecodeSearchAttributes converts raw protobuf SearchAttributes returned by
// ListWorkflow into a typed temporal.SearchAttributes collection.
func DecodeSearchAttributes(dc converter.DataConverter, raw *commonpb.SearchAttributes) temporal.SearchAttributes {
	if raw == nil || len(raw.GetIndexedFields()) == 0 {
		return temporal.NewSearchAttributes()
	}
	if dc == nil {
		dc = converter.GetDefaultDataConverter()
	}

	fields := raw.GetIndexedFields()
	updates := make([]temporal.SearchAttributeUpdate, 0, len(fields))
	for _, key := range []temporal.SearchAttributeKeyKeyword{AttrTeam, AttrEnv} {
		payload := fields[key.GetName()]
		if payload == nil || len(payload.GetData()) == 0 {
			continue
		}
		var value string
		if err := dc.FromPayload(payload, &value); err == nil {
			updates = append(updates, key.ValueSet(value))
		}
	}
	if payload := fields[AttrPriority.GetName()]; payload != nil && len(payload.GetData()) > 0 {
		var value int64
		if err := dc.FromPayload(payload, &value); err == nil {
			updates = append(updates, AttrPriority.ValueSet(value))
		}
	}
	return temporal.NewSearchAttributes(updates...)
}

// TaggedWorkWorkflow demonstrates reading, initializing, and live-updating
// typed Search Attributes via workflow.GetTypedSearchAttributes and
// workflow.UpsertTypedSearchAttributes.
func TaggedWorkWorkflow(ctx workflow.Context, input TaggedWorkInput) (TaggedWorkState, error) {
	state := TaggedWorkState{
		Title:    input.Title,
		Team:     input.Team,
		Env:      input.Env,
		Priority: input.Priority,
	}

	existing := workflow.GetTypedSearchAttributes(ctx)
	var initUpdates []temporal.SearchAttributeUpdate
	if team, ok := existing.GetKeyword(AttrTeam); ok && team != "" {
		state.Team = team
	} else if state.Team != "" {
		initUpdates = append(initUpdates, AttrTeam.ValueSet(state.Team))
	}
	if env, ok := existing.GetKeyword(AttrEnv); ok && env != "" {
		state.Env = env
	} else if state.Env != "" {
		initUpdates = append(initUpdates, AttrEnv.ValueSet(state.Env))
	}
	if priority, ok := existing.GetInt64(AttrPriority); ok {
		state.Priority = priority
	} else if state.Priority > 0 {
		initUpdates = append(initUpdates, AttrPriority.ValueSet(state.Priority))
	}
	if len(initUpdates) > 0 {
		if err := workflow.UpsertTypedSearchAttributes(ctx, initUpdates...); err != nil {
			return TaggedWorkState{}, err
		}
	}

	if err := workflow.SetUpdateHandler(ctx, TaggedWorkEscalateUpdate, func(ctx workflow.Context, req EscalateRequest) (TaggedWorkState, error) {
		if req.Priority < 1 || req.Priority > 100 {
			return state, fmt.Errorf("priority %d must be between 1 and 100", req.Priority)
		}
		updates := []temporal.SearchAttributeUpdate{
			AttrPriority.ValueSet(req.Priority),
		}
		state.Priority = req.Priority
		if req.Env != "" {
			updates = append(updates, AttrEnv.ValueSet(req.Env))
			state.Env = req.Env
		}
		if err := workflow.UpsertTypedSearchAttributes(ctx, updates...); err != nil {
			return state, err
		}
		state.Updates++
		return state, nil
	}); err != nil {
		return TaggedWorkState{}, err
	}

	if err := workflow.SetQueryHandler(ctx, TaggedWorkStateQuery, func() (TaggedWorkState, error) {
		return state, nil
	}); err != nil {
		return TaggedWorkState{}, err
	}

	finishCh := workflow.GetSignalChannel(ctx, TaggedWorkFinishSignal)
	timerCtx, cancelTimer := workflow.WithCancel(ctx)
	timerFuture := workflow.NewTimer(timerCtx, 10*time.Minute)

	selector := workflow.NewSelector(ctx)
	selector.AddReceive(finishCh, func(c workflow.ReceiveChannel, _ bool) {
		var signal any
		c.Receive(ctx, &signal)
		cancelTimer()
	})
	selector.AddFuture(timerFuture, func(f workflow.Future) {
		_ = f.Get(ctx, nil)
	})
	selector.Select(ctx)

	return state, nil
}
