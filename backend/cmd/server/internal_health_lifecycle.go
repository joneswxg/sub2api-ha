package main

import (
	"fmt"
	"net/http"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/health"
	"github.com/Wei-Shaw/sub2api/internal/runtime"
	"github.com/gin-gonic/gin"
)

func provideWorkerInternalHealthComponent(cfg *config.Config, healthManager *health.Manager) runtime.Component {
	return newInternalHealthComponent(cfg, healthManager, runtime.RoleWorker)
}

func provideSchedulerInternalHealthComponent(cfg *config.Config, healthManager *health.Manager) runtime.Component {
	return newInternalHealthComponent(cfg, healthManager, runtime.RoleScheduler)
}

func newInternalHealthComponent(cfg *config.Config, healthManager *health.Manager, role runtime.Role) runtime.Component {
	engine := gin.New()
	health.RegisterRoutes(engine, healthManager, false)

	server := &http.Server{Addr: fmt.Sprintf("%s:%d", cfg.Server.InternalHealthHost, cfg.Server.InternalHealthPort), Handler: engine}
	lifecycle := newHTTPServerLifecycle(server)
	return runtime.Component{
		Name:  "internal-health-server",
		Roles: []runtime.Role{role},
		Start: lifecycle.Start,
		Stop:  lifecycle.Stop,
	}
}
