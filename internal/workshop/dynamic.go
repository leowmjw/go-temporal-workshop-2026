package workshop

import (
	"context"
	"fmt"
	"hash/fnv"
	"strings"
	"time"

	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/workflow"
)

// Dynamic operations are requested by name. None of them is registered as a
// concrete Workflow, so every call falls through to DynamicWorkflow. That is the
// whole feature: the name is only known at runtime.
const (
	DynamicOperationReverse  = "reverse-quote"
	DynamicOperationShout    = "shout-quote"
	DynamicOperationCount    = "count-quote"
	DynamicOperationChecksum = "checksum-quote"
	DynamicOperationInitials = "author-initials"
	DynamicOperationEcho     = "echo"
)

// These activity names are deliberately never registered either, so the calls
// fall through to DynamicActivity.
const (
	DynamicActivityReverse = "dyn-reverse"
	DynamicActivityUpper   = "dyn-upper"
	DynamicActivityEcho    = "dyn-echo"
)

const (
	handledByDynamic = "dynamic"
	handledByStatic  = "static"
)

func DynamicOperationNames() []string {
	return []string{
		DynamicOperationReverse,
		DynamicOperationShout,
		DynamicOperationCount,
		DynamicOperationChecksum,
		DynamicOperationInitials,
		DynamicOperationEcho,
	}
}

func IsKnownDynamicOperation(name string) bool {
	for _, operation := range DynamicOperationNames() {
		if operation == name {
			return true
		}
	}
	return false
}

// DynamicCall is the single struct the demo passes to both the static and the
// dynamic workflow, so the only variable is which handler receives it.
type DynamicCall struct {
	Operation string `json:"operation"`
	QuoteID   int    `json:"quoteId"`
}

// DynamicActivityResult reports what the activity actually saw, which is how the
// page proves the name was never registered.
type DynamicActivityResult struct {
	RequestedName            string `json:"requestedName"`
	HandledBy                string `json:"handledBy"`
	ActivityTypeSeenByWorker string `json:"activityTypeSeenByWorker"`
	Attempt                  int32  `json:"attempt"`
	Result                   string `json:"result"`
}

type DynamicResult struct {
	RequestedWorkflowType    string                 `json:"requestedWorkflowType"`
	HandledBy                string                 `json:"handledBy"`
	WorkflowTypeSeenByWorker string                 `json:"workflowTypeSeenByWorker"`
	Call                     DynamicCall            `json:"call"`
	Quote                    Quote                  `json:"quote"`
	Activity                 *DynamicActivityResult `json:"activity,omitempty"`
	HistoryActivityNames     []string               `json:"historyActivityNames,omitempty"`
	Result                   string                 `json:"result"`
	Explanation              string                 `json:"explanation"`
}

// DynamicWorkflow handles any workflow type name the worker has no concrete
// registration for. It decodes the requested name from the workflow info, then
// dispatches on it.
func DynamicWorkflow(ctx workflow.Context, args converter.EncodedValues) (DynamicResult, error) {
	info := workflow.GetInfo(ctx)
	name := info.WorkflowType.Name

	call, err := decodeDynamicCall(args)
	if err != nil {
		return DynamicResult{}, err
	}

	quote, ok := QuoteByID(call.QuoteID)
	if !ok {
		return DynamicResult{}, fmt.Errorf("no quote with id %d", call.QuoteID)
	}

	result := DynamicResult{
		RequestedWorkflowType:    name,
		HandledBy:                handledByDynamic,
		WorkflowTypeSeenByWorker: name,
		Call:                     call,
		Quote:                    quote,
		Explanation:              fmt.Sprintf("No Workflow named %q is registered, so DynamicWorkflow handled it.", name),
	}

	ctx = workflow.WithActivityOptions(ctx, workflow.ActivityOptions{
		StartToCloseTimeout: 10 * time.Second,
	})

	switch name {
	case DynamicOperationReverse:
		activityResult, err := callDynamicActivity(ctx, DynamicActivityReverse, quote.Text)
		if err != nil {
			return DynamicResult{}, err
		}
		result.Activity = activityResult
		result.Result = activityResult.Result
		result.Explanation = explainActivityCall(name, DynamicActivityReverse)
	case DynamicOperationShout:
		activityResult, err := callDynamicActivity(ctx, DynamicActivityUpper, quote.Text)
		if err != nil {
			return DynamicResult{}, err
		}
		result.Activity = activityResult
		result.Result = activityResult.Result
		result.Explanation = explainActivityCall(name, DynamicActivityUpper)
	case DynamicOperationEcho:
		activityResult, err := callDynamicActivity(ctx, DynamicActivityEcho, quote.Text)
		if err != nil {
			return DynamicResult{}, err
		}
		result.Activity = activityResult
		result.Result = activityResult.Result
		result.Explanation = explainActivityCall(name, DynamicActivityEcho)
	case DynamicOperationCount:
		result.Result = fmt.Sprintf("%d words, %d characters", len(strings.Fields(quote.Text)), len(quote.Text))
	case DynamicOperationChecksum:
		result.Result = checksum(quote.Text)
	case DynamicOperationInitials:
		result.Result = initials(quote.Author)
	default:
		result.Result = fmt.Sprintf("unrecognised operation %q — DynamicWorkflow still handled it; args decoded as %+v", name, call)
		result.Explanation = fmt.Sprintf("No Workflow named %q is registered and it is not a known operation, so DynamicWorkflow echoed the call.", name)
	}

	return result, nil
}

// DynamicActivity handles any activity type name the worker has no concrete
// registration for. The operation is decoded from the requested activity name,
// mirroring the official sample's two-argument shape.
func DynamicActivity(ctx context.Context, args converter.EncodedValues) (DynamicActivityResult, error) {
	info := activity.GetInfo(ctx)
	name := info.ActivityType.Name

	var text string
	if err := args.Get(&text); err != nil {
		return DynamicActivityResult{}, fmt.Errorf("decode activity arguments: %w", err)
	}

	result := DynamicActivityResult{
		RequestedName:            name,
		HandledBy:                handledByDynamic,
		ActivityTypeSeenByWorker: name,
		Attempt:                  info.Attempt,
	}

	switch name {
	case DynamicActivityReverse:
		result.Result = reverse(text)
	case DynamicActivityUpper:
		result.Result = strings.ToUpper(text)
	case DynamicActivityEcho:
		result.Result = text
	default:
		result.Result = fmt.Sprintf("unrecognised activity %q — DynamicActivity still handled it with %q", name, text)
	}

	return result, nil
}

func decodeDynamicCall(args converter.EncodedValues) (DynamicCall, error) {
	var call DynamicCall
	if err := args.Get(&call); err == nil {
		return call, nil
	}

	// Tolerate a bare string so a workflow started as ExecuteWorkflow(ctx, opts, name, "reverse-quote")
	// still routes correctly instead of failing to decode.
	var name string
	if err := args.Get(&name); err != nil {
		return DynamicCall{}, fmt.Errorf("decode workflow arguments: %w", err)
	}
	return DynamicCall{Operation: name, QuoteID: Quotes[0].ID}, nil
}

func callDynamicActivity(ctx workflow.Context, name, text string) (*DynamicActivityResult, error) {
	var result DynamicActivityResult
	if err := workflow.ExecuteActivity(ctx, name, text).Get(ctx, &result); err != nil {
		return nil, err
	}
	return &result, nil
}

func explainActivityCall(workflowName, activityName string) string {
	return fmt.Sprintf(
		"No Workflow named %q and no Activity named %q are registered, so DynamicWorkflow handled the workflow and DynamicActivity handled the activity.",
		workflowName, activityName,
	)
}

func reverse(text string) string {
	runes := []rune(text)
	for i, j := 0, len(runes)-1; i < j; i, j = i+1, j-1 {
		runes[i], runes[j] = runes[j], runes[i]
	}
	return string(runes)
}

func checksum(text string) string {
	digest := fnv.New64a()
	_, _ = digest.Write([]byte(text))
	return fmt.Sprintf("%016x", digest.Sum64())
}

func initials(author string) string {
	parts := strings.Fields(author)
	letters := make([]string, 0, len(parts))
	for _, part := range parts {
		letters = append(letters, string([]rune(part)[0])+".")
	}
	return strings.Join(letters, "")
}
