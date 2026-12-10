// Package app собирает инфраструктуру и управляет жизненным циклом сервиса.
package app

import (
	"context"
	"log/slog"
	"net/http"
	"sync"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/overmindv/parker/internal/config"
	"github.com/overmindv/parker/internal/health"
	"github.com/overmindv/parker/internal/lifecycle"
	"github.com/overmindv/parker/internal/observability"
	"github.com/overmindv/parker/internal/requestid"
)

// App хранит общую инфраструктуру сервиса.
type App struct {
	opts      config.Options
	log       *slog.Logger
	health    *health.Registry
	mux       *http.ServeMux
	metrics   *observability.Metrics
	tracing   *observability.Runtime
	server    *http.Server
	runnables []lifecycle.NamedRunnable

	pgOnce sync.Once
	pgPool *pgxpool.Pool
	pgErr  error

	closers []func() // ресурсы, созданные через App (pg/kafka), закрываются в Close
}

// New создаёт контекст приложения и HTTP-сервер с настроенными middleware.
func New(opts config.Options, logger *slog.Logger) (*App, error) {
	tracing, err := observability.NewRuntime(opts.Tracing.Endpoint, opts.Tracing.SampleRatio, opts.ServiceName, opts.Environment, logger)
	if err != nil {
		return nil, err
	}
	a := &App{
		opts:    opts,
		log:     logger,
		health:  health.NewRegistry(),
		tracing: tracing,
	}
	a.initServer()

	return a, nil
}

// trackCloser регистрирует функцию очистки ресурса на завершение приложения.
func (a *App) trackCloser(closeFn func()) {
	a.closers = append(a.closers, closeFn)
}

// Close закрывает все ресурсы, созданные через App.
func (a *App) Close() {
	for _, fn := range a.closers {
		fn()
	}
}

// Config возвращает конфигурацию parker.
func (a *App) Config() config.Options { return a.opts }

// Logger возвращает структурный логгер сервиса.
func (a *App) Logger() *slog.Logger { return a.log }

// LoggerFor добавляет к журналу идентификаторы запроса и трассировки.
func (a *App) LoggerFor(ctx context.Context) *slog.Logger {
	var attrs []any
	if id := requestid.From(ctx); id != "" {
		attrs = append(attrs, "request_id", id)
	}
	if id := observability.TraceIDFrom(ctx); id != "" {
		attrs = append(attrs, "trace_id", id)
	}
	if id := observability.SpanIDFrom(ctx); id != "" {
		attrs = append(attrs, "span_id", id)
	}

	return a.log.With(attrs...)
}

// AddHealthCheck регистрирует проверку готовности (агрегируется в /ready).
func (a *App) AddHealthCheck(name string, check health.Check) {
	a.health.Add(name, check)
}

// AddRunnable регистрирует фоновый воркер с graceful shutdown.
func (a *App) AddRunnable(name string, fn lifecycle.Runnable) {
	if fn != nil {
		a.runnables = append(a.runnables, lifecycle.NamedRunnable{
			Name: name,
			Fn:   fn,
		})
	}
}
