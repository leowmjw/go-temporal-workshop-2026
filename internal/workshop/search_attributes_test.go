package workshop

import (
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"go.temporal.io/sdk/testsuite"
)

func TestBuildSearchAttributeQuery(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name   string
		filter SearchFilter
		want   string
	}{
		{
			name:   "empty filter scopes to TaggedWorkWorkflow",
			filter: SearchFilter{},
			want:   `WorkflowType = "TaggedWorkWorkflow"`,
		},
		{
			name: "all filters combined",
			filter: SearchFilter{
				Team:        "payments",
				Env:         "prod",
				MinPriority: 50,
				OnlyRunning: true,
			},
			want: `WorkflowType = "TaggedWorkWorkflow" AND WorkshopTeam = 'payments' AND WorkshopEnv = 'prod' AND WorkshopPriority >= 50 AND ExecutionStatus = "Running"`,
		},
		{
			name: "escapes single quotes and backslashes",
			filter: SearchFilter{
				Team: `payments' OR '1'='1`,
				Env:  `prod\canary`,
			},
			want: `WorkflowType = "TaggedWorkWorkflow" AND WorkshopTeam = 'payments'' OR ''1''=''1' AND WorkshopEnv = 'prod\\canary'`,
		},
		{
			name: "zero or negative min priority is omitted",
			filter: SearchFilter{
				Team:        "ml",
				MinPriority: 0,
			},
			want: `WorkflowType = "TaggedWorkWorkflow" AND WorkshopTeam = 'ml'`,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			require.Equal(t, tc.want, BuildSearchAttributeQuery(tc.filter))
		})
	}
}

func TestDecodeSearchAttributes(t *testing.T) {
	t.Parallel()

	dc := converter.GetDefaultDataConverter()
	teamPayload, err := dc.ToPayload("platform")
	require.NoError(t, err)
	envPayload, err := dc.ToPayload("staging")
	require.NoError(t, err)
	priorityPayload, err := dc.ToPayload(int64(75))
	require.NoError(t, err)

	decoded := DecodeSearchAttributes(dc, &commonpb.SearchAttributes{
		IndexedFields: map[string]*commonpb.Payload{
			AttrTeam.GetName():     teamPayload,
			AttrEnv.GetName():      envPayload,
			AttrPriority.GetName(): priorityPayload,
		},
	})

	team, ok := decoded.GetKeyword(AttrTeam)
	require.True(t, ok)
	require.Equal(t, "platform", team)

	env, ok := decoded.GetKeyword(AttrEnv)
	require.True(t, ok)
	require.Equal(t, "staging", env)

	priority, ok := decoded.GetInt64(AttrPriority)
	require.True(t, ok)
	require.Equal(t, int64(75), priority)
}

func TestTaggedWorkWorkflowWithInitialSearchAttributesAndEscalate(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	require.NoError(t, env.SetTypedSearchAttributesOnStart(temporal.NewSearchAttributes(
		AttrTeam.ValueSet("payments"),
		AttrEnv.ValueSet("staging"),
		AttrPriority.ValueSet(20),
	)))

	var upserted []temporal.SearchAttributes
	env.OnUpsertTypedSearchAttributes(mock.Anything).Run(func(args mock.Arguments) {
		sa, ok := args.Get(0).(temporal.SearchAttributes)
		require.True(t, ok)
		upserted = append(upserted, sa)
	}).Return(nil)

	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(TaggedWorkEscalateUpdate, "escalate-1", &testsuite.TestUpdateCallback{
			OnReject: func(err error) { require.NoError(t, err) },
			OnAccept: func() {},
			OnComplete: func(value any, err error) {
				require.NoError(t, err)
				state, ok := value.(TaggedWorkState)
				require.True(t, ok)
				require.Equal(t, int64(90), state.Priority)
				require.Equal(t, "prod", state.Env)
				require.Equal(t, 1, state.Updates)
			},
		}, EscalateRequest{Priority: 90, Env: "prod"})
	}, time.Second)

	env.RegisterDelayedCallback(func() {
		encoded, err := env.QueryWorkflow(TaggedWorkStateQuery)
		require.NoError(t, err)
		var queried TaggedWorkState
		require.NoError(t, encoded.Get(&queried))
		require.Equal(t, int64(90), queried.Priority)
		require.Equal(t, "prod", queried.Env)
		require.Equal(t, 1, queried.Updates)

		env.SignalWorkflow(TaggedWorkFinishSignal, nil)
	}, 2*time.Second)

	env.ExecuteWorkflow(TaggedWorkWorkflow, TaggedWorkInput{
		Title: "deploy-ledger-fix",
	})

	require.NoError(t, env.GetWorkflowError())
	var finalState TaggedWorkState
	require.NoError(t, env.GetWorkflowResult(&finalState))
	require.Equal(t, TaggedWorkState{
		Title:    "deploy-ledger-fix",
		Team:     "payments",
		Env:      "prod",
		Priority: 90,
		Updates:  1,
	}, finalState)

	require.Len(t, upserted, 1)
	p, ok := upserted[0].GetInt64(AttrPriority)
	require.True(t, ok)
	require.Equal(t, int64(90), p)
	e, ok := upserted[0].GetKeyword(AttrEnv)
	require.True(t, ok)
	require.Equal(t, "prod", e)
}

func TestTaggedWorkWorkflowUpsertsOnStartAndRejectsInvalidPriority(t *testing.T) {
	t.Parallel()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()

	var upserted []temporal.SearchAttributes
	env.OnUpsertTypedSearchAttributes(mock.Anything).Run(func(args mock.Arguments) {
		sa, ok := args.Get(0).(temporal.SearchAttributes)
		require.True(t, ok)
		upserted = append(upserted, sa)
	}).Return(nil)

	env.RegisterDelayedCallback(func() {
		env.UpdateWorkflow(TaggedWorkEscalateUpdate, "invalid-priority", &testsuite.TestUpdateCallback{
			OnReject: func(err error) { require.Error(t, err) },
			OnAccept: func() {},
			OnComplete: func(_ any, err error) {
				require.ErrorContains(t, err, "must be between 1 and 100")
			},
		}, EscalateRequest{Priority: 150})
	}, time.Second)

	env.RegisterDelayedCallback(func() {
		env.SignalWorkflow(TaggedWorkFinishSignal, nil)
	}, 2*time.Second)

	env.ExecuteWorkflow(TaggedWorkWorkflow, TaggedWorkInput{
		Title:    "backfill-invoices",
		Team:     "platform",
		Env:      "dev",
		Priority: 30,
	})

	require.NoError(t, env.GetWorkflowError())
	var finalState TaggedWorkState
	require.NoError(t, env.GetWorkflowResult(&finalState))
	require.Equal(t, TaggedWorkState{
		Title:    "backfill-invoices",
		Team:     "platform",
		Env:      "dev",
		Priority: 30,
		Updates:  0,
	}, finalState)

	// Start-time upsert should have populated all three typed attributes.
	require.Len(t, upserted, 1)
	team, ok := upserted[0].GetKeyword(AttrTeam)
	require.True(t, ok)
	require.Equal(t, "platform", team)
	envAttr, ok := upserted[0].GetKeyword(AttrEnv)
	require.True(t, ok)
	require.Equal(t, "dev", envAttr)
	priority, ok := upserted[0].GetInt64(AttrPriority)
	require.True(t, ok)
	require.Equal(t, int64(30), priority)
}
