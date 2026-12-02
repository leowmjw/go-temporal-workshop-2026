package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/mocks"
)

func TestSchedulesPageRendersControlsAndEndpoints(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodGet, "/scenario/schedules", nil)
	response := httptest.NewRecorder()
	s.schedulesPage(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Header().Get("Content-Type"), "text/html")

	body := response.Body.String()
	require.Contains(t, body, "Temporal Schedules")
	require.Contains(t, body, "GA · Nov 2023 (2024 flagship)")
	require.Contains(t, body, `data-bind="scheduleId"`)
	require.Contains(t, body, `data-bind="label"`)
	require.Contains(t, body, `data-bind="interval"`)
	require.Contains(t, body, `data-attr:disabled`)
	require.Contains(t, body, `data-on-interval__duration.3s`)

	for _, interval := range []string{`"15s"`, `"30s"`, `"1m"`} {
		require.Contains(t, body, interval)
	}
	for _, endpoint := range []string{
		"/api/schedules/create",
		"/api/schedules/pause",
		"/api/schedules/unpause",
		"/api/schedules/trigger",
		"/api/schedules/backfill",
		"/api/schedules/delete",
		"/api/schedules/status",
	} {
		require.Contains(t, body, endpoint)
	}
}

func TestSchedulesEndpointsRequireTemporal(t *testing.T) {
	t.Parallel()
	s := &server{}

	t.Run("create returns 503", func(t *testing.T) {
		t.Parallel()
		request := httptest.NewRequest(http.MethodPost, "/api/schedules/create", strings.NewReader(`{"scheduleId":"demo-report-schedule"}`))
		response := httptest.NewRecorder()
		s.schedulesCreate(response, request)
		require.Equal(t, http.StatusServiceUnavailable, response.Code)
		require.Contains(t, response.Body.String(), "Temporal server is not running")
	})

	t.Run("control pause returns 503", func(t *testing.T) {
		t.Parallel()
		request := httptest.NewRequest(http.MethodPost, "/api/schedules/pause", strings.NewReader(`{"scheduleId":"demo-report-schedule"}`))
		request.SetPathValue("action", "pause")
		response := httptest.NewRecorder()
		s.schedulesControl(response, request)
		require.Equal(t, http.StatusServiceUnavailable, response.Code)
	})

	t.Run("control unknown action without Temporal returns 503", func(t *testing.T) {
		t.Parallel()
		request := httptest.NewRequest(http.MethodPost, "/api/schedules/bogus", strings.NewReader(`{"scheduleId":"demo-report-schedule"}`))
		request.SetPathValue("action", "bogus")
		response := httptest.NewRecorder()
		s.schedulesControl(response, request)
		require.Equal(t, http.StatusServiceUnavailable, response.Code)
	})

	t.Run("status returns 503", func(t *testing.T) {
		t.Parallel()
		request := httptest.NewRequest(http.MethodGet, "/api/schedules/status?scheduleId=demo-report-schedule", nil)
		response := httptest.NewRecorder()
		s.schedulesStatus(response, request)
		require.Equal(t, http.StatusServiceUnavailable, response.Code)
	})
}

func TestSchedulesControlRejectsUnknownAction(t *testing.T) {
	t.Parallel()
	mockClient := mocks.NewClient(t)
	s := &server{client: mockClient, namespace: "default", taskQueue: "workshop-main"}

	request := httptest.NewRequest(http.MethodPost, "/api/schedules/bogus", strings.NewReader(`{"scheduleId":"demo-report-schedule"}`))
	request.SetPathValue("action", "bogus")
	response := httptest.NewRecorder()
	s.schedulesControl(response, request)

	require.Equal(t, http.StatusNotFound, response.Code)
	require.Contains(t, response.Body.String(), "unknown action: bogus")
}

func TestSchedulesStatusHandlesNotFoundGracefully(t *testing.T) {
	t.Parallel()
	mockClient := mocks.NewClient(t)
	mockScheduleClient := mocks.NewScheduleClient(t)
	mockHandle := mocks.NewScheduleHandle(t)

	mockClient.On("ScheduleClient").Return(mockScheduleClient)
	mockScheduleClient.On("GetHandle", mock.Anything, "demo-report-schedule").Return(mockHandle)
	mockHandle.On("Describe", mock.Anything).Return(nil, serviceerror.NewNotFound("schedule not found"))
	mockClient.On("ListWorkflow", mock.Anything, mock.Anything).Return(&workflowservice.ListWorkflowExecutionsResponse{}, nil)

	s := &server{client: mockClient, namespace: "default", taskQueue: "workshop-main"}
	request := httptest.NewRequest(http.MethodGet, "/api/schedules/status?scheduleId=demo-report-schedule", nil)
	response := httptest.NewRecorder()
	s.schedulesStatus(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	var snapshot scheduleSnapshot
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &snapshot))
	require.False(t, snapshot.Exists)
	require.Equal(t, "NOT CREATED", snapshot.State)
	require.Equal(t, "demo-report-schedule", snapshot.ScheduleID)
}

func TestSchedulesCreateHandlesAlreadyExistsCleanly(t *testing.T) {
	t.Parallel()
	mockClient := mocks.NewClient(t)
	mockScheduleClient := mocks.NewScheduleClient(t)
	mockHandle := mocks.NewScheduleHandle(t)

	mockClient.On("ScheduleClient").Return(mockScheduleClient)
	mockScheduleClient.On("Create", mock.Anything, mock.Anything).Return(nil, serviceerror.NewAlreadyExists("schedule already exists"))
	mockScheduleClient.On("GetHandle", mock.Anything, "demo-report-schedule").Return(mockHandle)
	mockHandle.On("Describe", mock.Anything).Return(&client.ScheduleDescription{
		Schedule: client.Schedule{
			Spec:  &client.ScheduleSpec{Intervals: []client.ScheduleIntervalSpec{{Every: 15 * time.Second}}},
			State: &client.ScheduleState{Paused: false, Note: "running"},
		},
		Info: client.ScheduleInfo{NumActions: 2},
	}, nil)
	mockClient.On("ListWorkflow", mock.Anything, mock.Anything).Return(&workflowservice.ListWorkflowExecutionsResponse{}, nil)

	s := &server{client: mockClient, namespace: "default", taskQueue: "workshop-main"}
	request := httptest.NewRequest(http.MethodPost, "/api/schedules/create", strings.NewReader(`{"scheduleId":"demo-report-schedule","label":"daily-ops-report","interval":"15s"}`))
	request.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	s.schedulesCreate(response, request)

	require.Equal(t, http.StatusOK, response.Code)
	var snapshot scheduleSnapshot
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &snapshot))
	require.True(t, snapshot.Exists)
	require.Equal(t, "ACTIVE", snapshot.State)
	require.Equal(t, 2, snapshot.ActionCount)
	require.Contains(t, snapshot.Message, "already exists")
}
