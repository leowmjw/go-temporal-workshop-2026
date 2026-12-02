package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSearchAttributesPageRendersControlsAndEndpoints(t *testing.T) {
	t.Parallel()

	s := &server{}
	request := httptest.NewRequest(http.MethodGet, "/scenario/search-attributes", nil)
	response := httptest.NewRecorder()
	s.searchAttributesPage(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Header().Get("Content-Type"), "text/html")

	body := response.Body.String()
	require.Contains(t, body, "Typed Search Attributes")
	require.Contains(t, body, "Go SDK v1.28 · July 2024")
	require.Contains(t, body, "Start tagged workflow")
	require.Contains(t, body, "/api/search-attributes/create")
	require.Contains(t, body, "/api/search-attributes/list")
	require.Contains(t, body, `id="sa-results"`)
	require.Contains(t, body, `data-bind="title"`)
	require.Contains(t, body, `data-bind="team"`)
	require.Contains(t, body, `data-bind="env"`)
	require.Contains(t, body, `data-bind="priority"`)
	require.Contains(t, body, `data-bind="filterTeam"`)
	require.Contains(t, body, `data-bind="filterEnv"`)
	require.Contains(t, body, `data-bind="filterMinPriority"`)
	require.Contains(t, body, `data-bind="onlyRunning"`)
}

func TestSearchAttributesAPIHandlersRequireTemporal(t *testing.T) {
	t.Parallel()

	s := &server{}
	cases := []struct {
		name    string
		method  string
		target  string
		body    string
		handler http.HandlerFunc
	}{
		{
			name:    "create",
			method:  http.MethodPost,
			target:  "/api/search-attributes/create",
			body:    `{"title":"deploy-ledger-fix","team":"payments","env":"prod","priority":20}`,
			handler: s.searchAttributesCreate,
		},
		{
			name:    "escalate",
			method:  http.MethodPost,
			target:  "/api/search-attributes/escalate",
			body:    `{"workflowId":"wf-1","priority":90}`,
			handler: s.searchAttributesEscalate,
		},
		{
			name:    "finish",
			method:  http.MethodPost,
			target:  "/api/search-attributes/finish",
			body:    `{"workflowId":"wf-1"}`,
			handler: s.searchAttributesFinish,
		},
		{
			name:    "list",
			method:  http.MethodGet,
			target:  "/api/search-attributes/list",
			body:    "",
			handler: s.searchAttributesList,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			request := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			response := httptest.NewRecorder()
			tc.handler(response, request)
			require.Equal(t, http.StatusServiceUnavailable, response.Code)
			require.Contains(t, response.Header().Get("Content-Type"), "application/json")
			require.Contains(t, response.Body.String(), "Temporal server is not running")
		})
	}
}
