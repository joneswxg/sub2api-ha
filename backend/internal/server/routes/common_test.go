package routes

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/health"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestRegisterCommonRoutesPreservesCompatibilityHealthEndpoint(t *testing.T) {
	gin.SetMode(gin.TestMode)
	manager := health.NewManager(func(context.Context) error { return nil }, func(context.Context) error { return errors.New("postgres unavailable") }, func(context.Context) error { return errors.New("redis unavailable") })
	manager.MarkStarted()

	router := gin.New()
	RegisterCommonRoutes(router, manager)

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/health", nil))

	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"status":"ok"}`, response.Body.String())
}

func TestRegisterCommonRoutesReportsLivenessWithoutDependencies(t *testing.T) {
	gin.SetMode(gin.TestMode)
	manager := health.NewManager(func(context.Context) error { return nil }, func(context.Context) error { return errors.New("postgres unavailable") }, func(context.Context) error { return errors.New("redis unavailable") })

	router := gin.New()
	RegisterCommonRoutes(router, manager)

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/livez", nil))

	require.Equal(t, http.StatusOK, response.Code)
	require.JSONEq(t, `{"status":"live"}`, response.Body.String())
}

func TestRegisterCommonRoutesRejectsUnbootstrappedDatabase(t *testing.T) {
	gin.SetMode(gin.TestMode)
	manager := health.NewManager(func(context.Context) error { return errors.New("bootstrap incomplete") }, func(context.Context) error { return nil }, func(context.Context) error { return nil })
	manager.MarkStarted()

	router := gin.New()
	RegisterCommonRoutes(router, manager)

	assertReadyResponse(t, router, http.StatusServiceUnavailable, "bootstrap")
}

func TestRegisterCommonRoutesReportsReadinessFromRuntimeAndDependencies(t *testing.T) {
	gin.SetMode(gin.TestMode)
	postgresAvailable := false
	redisAvailable := true
	manager := health.NewManager(func(context.Context) error { return nil }, func(context.Context) error {
		if !postgresAvailable {
			return errors.New("postgres unavailable")
		}
		return nil
	}, func(context.Context) error {
		if !redisAvailable {
			return errors.New("redis unavailable")
		}
		return nil
	})

	router := gin.New()
	RegisterCommonRoutes(router, manager)

	assertReadyResponse(t, router, http.StatusServiceUnavailable, "starting")

	manager.MarkStarted()
	assertReadyResponse(t, router, http.StatusServiceUnavailable, "postgres")

	postgresAvailable = true
	assertReadyResponse(t, router, http.StatusOK, "ready")

	redisAvailable = false
	assertReadyResponse(t, router, http.StatusServiceUnavailable, "redis")

	redisAvailable = true
	assertReadyResponse(t, router, http.StatusOK, "ready")

	manager.BeginDrain()
	assertReadyResponse(t, router, http.StatusServiceUnavailable, "draining")
}

func assertReadyResponse(t *testing.T, router http.Handler, status int, wantStatus string) {
	t.Helper()
	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	require.Equal(t, status, response.Code)

	var body map[string]string
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &body))
	require.Equal(t, wantStatus, body["status"])
}
