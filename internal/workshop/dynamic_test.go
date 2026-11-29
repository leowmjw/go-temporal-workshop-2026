package workshop

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.temporal.io/sdk/activity"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/workflow"
)

// newDynamicWorkflowEnv registers both dynamic handlers exactly as
// cmd/worker does at startup.
func newDynamicWorkflowEnv() *testsuite.TestWorkflowEnvironment {
	env := (&testsuite.WorkflowTestSuite{}).NewTestWorkflowEnvironment()
	env.RegisterDynamicActivity(DynamicActivity, activity.DynamicRegisterOptions{})
	env.RegisterDynamicWorkflow(DynamicWorkflow, workflow.DynamicRegisterOptions{})
	return env
}

func TestDynamicWorkflowRoutesUnregisteredName(t *testing.T) {
	t.Parallel()
	env := newDynamicWorkflowEnv()
	env.ExecuteWorkflow(DynamicOperationReverse, DynamicCall{Operation: DynamicOperationReverse, QuoteID: 10})

	require.NoError(t, env.GetWorkflowError())
	var result DynamicResult
	require.NoError(t, env.GetWorkflowResult(&result))

	// The requested name was never registered, so the dynamic handler served it.
	require.Equal(t, DynamicOperationReverse, result.RequestedWorkflowType)
	require.Equal(t, "dynamic", result.HandledBy)
	require.Equal(t, "Linus Torvalds", result.Quote.Author)
	require.Equal(t, ".edoc eht em wohS .paehc si klaT", result.Result)
}

func TestDynamicWorkflowCallsUnregisteredActivity(t *testing.T) {
	t.Parallel()
	env := newDynamicWorkflowEnv()
	env.ExecuteWorkflow(DynamicOperationShout, DynamicCall{Operation: DynamicOperationShout, QuoteID: 1})

	require.NoError(t, env.GetWorkflowError())
	var result DynamicResult
	require.NoError(t, env.GetWorkflowResult(&result))

	require.NotNil(t, result.Activity, "shout-quote must call an activity")
	require.Equal(t, DynamicActivityUpper, result.Activity.RequestedName)
	require.Equal(t, "dynamic", result.Activity.HandledBy)
	require.Equal(t, "SIMPLICITY IS PREREQUISITE FOR RELIABILITY.", result.Result)
}

func TestDynamicWorkflowOperationsWithoutActivities(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		DynamicOperationCount:    "5 words, 43 characters",
		DynamicOperationInitials: "E.W.D.",
	}
	for operation, expected := range cases {
		env := newDynamicWorkflowEnv()
		env.ExecuteWorkflow(operation, DynamicCall{Operation: operation, QuoteID: 1})

		require.NoError(t, env.GetWorkflowError())
		var result DynamicResult
		require.NoError(t, env.GetWorkflowResult(&result))

		require.Nil(t, result.Activity, "%s must not call an activity", operation)
		require.Equal(t, expected, result.Result)
	}
}

func TestDynamicWorkflowUnknownOperationStillRuns(t *testing.T) {
	t.Parallel()
	env := newDynamicWorkflowEnv()
	env.ExecuteWorkflow("something-nobody-registered", DynamicCall{Operation: "something-nobody-registered", QuoteID: 2})

	require.NoError(t, env.GetWorkflowError())
	var result DynamicResult
	require.NoError(t, env.GetWorkflowResult(&result))

	require.Equal(t, "dynamic", result.HandledBy)
	require.Contains(t, result.Result, "something-nobody-registered")
}

func TestDynamicWorkflowRejectsUnknownQuote(t *testing.T) {
	t.Parallel()
	env := newDynamicWorkflowEnv()
	env.ExecuteWorkflow(DynamicOperationReverse, DynamicCall{Operation: DynamicOperationReverse, QuoteID: 999})

	require.Error(t, env.GetWorkflowError())
	require.ErrorContains(t, env.GetWorkflowError(), "no quote with id 999")
}

func TestDynamicActivityHandlesUnregisteredName(t *testing.T) {
	t.Parallel()
	env := (&testsuite.WorkflowTestSuite{}).NewTestActivityEnvironment()
	env.RegisterDynamicActivity(DynamicActivity, activity.DynamicRegisterOptions{})

	encoded, err := env.ExecuteActivity(DynamicActivityReverse, "abc")
	require.NoError(t, err)
	var result DynamicActivityResult
	require.NoError(t, encoded.Get(&result))

	require.Equal(t, DynamicActivityReverse, result.RequestedName)
	require.Equal(t, "dynamic", result.HandledBy)
	require.Equal(t, "cba", result.Result)
	require.Equal(t, int32(1), result.Attempt)
}

func TestDynamicOperationNamesAreKnown(t *testing.T) {
	t.Parallel()
	names := DynamicOperationNames()
	require.Len(t, names, 6)
	for _, name := range names {
		require.True(t, IsKnownDynamicOperation(name), "%s should be known", name)
	}
	require.False(t, IsKnownDynamicOperation("not-an-operation"))
}

// The dynamic workflow must be the only registration for these names; a
// concrete registration would shadow it and the demo would silently stop
// demonstrating anything.
func TestDynamicOperationsAreNotRegisteredConcretely(t *testing.T) {
	t.Parallel()
	for _, name := range DynamicOperationNames() {
		// A test environment executes a single workflow, so each name gets its own.
		env := newDynamicWorkflowEnv()
		env.ExecuteWorkflow(name, DynamicCall{Operation: name, QuoteID: 1})
		require.NoError(t, env.GetWorkflowError(), "%s must be handled dynamically", name)
		var result DynamicResult
		require.NoError(t, env.GetWorkflowResult(&result))
		require.Equal(t, "dynamic", result.HandledBy, "%s was handled statically", name)
	}
}
