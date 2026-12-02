package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStartDelayPageRendersControlsAndEndpoints(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodGet, "/scenario/start-delay", nil)
	response := httptest.NewRecorder()
	s.startDelayPage(response, request)
	require.Equal(t, http.StatusOK, response.Code)

	body := response.Body.String()
	require.Contains(t, body, "Workflow Start Delay")
	require.Contains(t, body, "All SDKs · June 2024")
	require.Contains(t, body, "quarterly-summary")
	for _, delay := range []string{`value="10"`, `value="20"`, `value="30"`, `value="60"`} {
		require.Contains(t, body, delay)
	}
	for _, endpoint := range []string{
		"/api/start-delay/schedule",
		"/api/start-delay/signal-with-start",
		"/api/start-delay/signal",
		"/api/start-delay/status",
	} {
		require.Contains(t, body, endpoint)
	}
	require.Contains(t, body, "data-on-interval__duration.1s")
	require.Contains(t, body, "WAITING_IN_START_DELAY")
	require.Contains(t, body, "COMPLETED")
}

func TestStartDelayHandlersRequireTemporal(t *testing.T) {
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
			name:    "schedule",
			method:  http.MethodPost,
			target:  "/api/start-delay/schedule",
			body:    `{"reportName":"quarterly-summary","delaySeconds":30}`,
			handler: s.startDelaySchedule,
		},
		{
			name:    "signal-with-start",
			method:  http.MethodPost,
			target:  "/api/start-delay/signal-with-start",
			body:    `{"workflowId":"delayed-report-1"}`,
			handler: s.startDelaySignalWithStart,
		},
		{
			name:    "signal",
			method:  http.MethodPost,
			target:  "/api/start-delay/signal",
			body:    `{"workflowId":"delayed-report-1"}`,
			handler: s.startDelaySignal,
		},
		{
			name:    "status",
			method:  http.MethodGet,
			target:  "/api/start-delay/status?workflowId=delayed-report-1",
			handler: s.startDelayStatus,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var bodyReader *strings.Reader
			if tc.body != "" {
				bodyReader = strings.NewReader(tc.body)
			} else {
				bodyReader = strings.NewReader("")
			}
			request := httptest.NewRequest(tc.method, tc.target, bodyReader)
			response := httptest.NewRecorder()
			tc.handler(response, request)
			require.Equal(t, http.StatusServiceUnavailable, response.Code)
			require.Contains(t, response.Body.String(), "Temporal server is not running")
		})
	}
}
