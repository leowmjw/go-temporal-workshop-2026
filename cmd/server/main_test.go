package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/leowmjw/go-temporal-workshop-2026/internal/workshop"
	"github.com/stretchr/testify/require"
)

func TestHomeAndHealth(t *testing.T) {
	t.Parallel()
	s := &server{namespace: "default", taskQueue: "workshop-main"}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", s.home)
	mux.HandleFunc("GET /health", s.health)

	request := httptest.NewRequest(http.MethodGet, "/", nil)
	response := httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Header().Get("Content-Type"), "text/html")
	for _, href := range []string{"/scenario/schedules", "/scenario/start-delay", "/scenario/search-attributes"} {
		require.Contains(t, response.Body.String(), href)
	}

	request = httptest.NewRequest(http.MethodGet, "/health", nil)
	response = httptest.NewRecorder()
	mux.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Body.String(), `"temporal":false`)
}

func TestScenarioNavigation(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodGet, "/scenario/update-with-start", nil)
	request.SetPathValue("name", "update-with-start")
	response := httptest.NewRecorder()
	s.scenario(response, request)
	require.Equal(t, http.StatusOK, response.Code)
	require.Contains(t, response.Body.String(), "Update-With-Start")
	require.Contains(t, response.Body.String(), "Apply +1 update")
}

func TestStandalonePageRendersQuotePickerAndControls(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodGet, "/scenario/standalone", nil)
	request.SetPathValue("name", "standalone")
	response := httptest.NewRecorder()
	s.scenario(response, request)
	require.Equal(t, http.StatusOK, response.Code)

	body := response.Body.String()
	require.Contains(t, body, "Standalone Activities")
	require.Equal(t, 10, strings.Count(body, "<option value="), "every quote should be selectable")
	require.Contains(t, body, `data-bind="quoteId"`)
	for _, action := range []string{"pause", "unpause", "cancel", "terminate"} {
		require.Contains(t, body, "/api/forge/"+action)
	}
	require.Contains(t, body, "Talk is cheap. Show me the code.")
}

func TestDynamicPageRendersOperationsAndContrast(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodGet, "/scenario/dynamic", nil)
	response := httptest.NewRecorder()
	s.dynamicPage(response, request)
	require.Equal(t, http.StatusOK, response.Code)

	body := response.Body.String()
	require.Contains(t, body, "Dynamic Workflows and Activities")
	for _, operation := range workshop.DynamicOperationNames() {
		require.Contains(t, body, operation, "operation %s should be offered", operation)
	}
	require.Contains(t, body, `data-bind="registered"`)
	require.Equal(t, 10, strings.Count(body, "<option value="), "every quote should be selectable")
}

func TestDynamicRunRequiresTemporal(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodPost, "/api/dynamic/run", strings.NewReader(`{"operation":"echo","quoteId":1}`))
	response := httptest.NewRecorder()
	s.dynamicRun(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
}

func TestForgeControlRejectsUnknownActionWithoutTemporal(t *testing.T) {
	t.Parallel()
	s := &server{}
	request := httptest.NewRequest(http.MethodPost, "/api/forge/bogus", strings.NewReader(`{"activityId":"x"}`))
	request.SetPathValue("action", "bogus")
	response := httptest.NewRecorder()
	s.forgeControl(response, request)
	require.Equal(t, http.StatusServiceUnavailable, response.Code)
}
