package health

import (
	"context"
	"database/sql"
	"net/http"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
)

type Check func(context.Context) error

type Manager struct {
	bootstrap Check
	postgres  Check
	redis     Check
	started   atomic.Bool
	draining  atomic.Bool
}

func NewManager(bootstrap, postgres, redis Check) *Manager {
	return &Manager{bootstrap: bootstrap, postgres: postgres, redis: redis}
}

func ProvideManager(db *sql.DB, redisClient *redis.Client) *Manager {
	return NewManager(func(ctx context.Context) error {
		return repository.RequireBootstrapComplete(ctx, db)
	}, db.PingContext, func(ctx context.Context) error {
		return redisClient.Ping(ctx).Err()
	})
}

func (m *Manager) MarkStarted() {
	m.started.Store(true)
}

func (m *Manager) BeginDrain() {
	m.draining.Store(true)
}

func (m *Manager) Live() string {
	return "live"
}

func (m *Manager) Ready(ctx context.Context) string {
	if !m.started.Load() {
		return "starting"
	}
	if m.draining.Load() {
		return "draining"
	}
	if err := m.postgres(ctx); err != nil {
		return "postgres"
	}
	if err := m.bootstrap(ctx); err != nil {
		return "bootstrap"
	}
	if err := m.redis(ctx); err != nil {
		return "redis"
	}
	return "ready"
}

func RegisterRoutes(r gin.IRoutes, manager *Manager, compatibility bool) {
	if compatibility {
		r.GET("/health", func(c *gin.Context) {
			c.JSON(http.StatusOK, gin.H{"status": "ok"})
		})
	}
	r.GET("/livez", func(c *gin.Context) {
		c.JSON(http.StatusOK, gin.H{"status": manager.Live()})
	})
	r.GET("/readyz", func(c *gin.Context) {
		status := manager.Ready(c.Request.Context())
		if status != "ready" {
			c.JSON(http.StatusServiceUnavailable, gin.H{"status": status})
			return
		}
		c.JSON(http.StatusOK, gin.H{"status": status})
	})
}
