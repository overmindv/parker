package app

import (
	"net/http"
	_ "net/http/pprof" //nolint:gosec // Профилирование включается явно.
	"time"

	"github.com/overmindv/parker/internal/httpkit"
	"github.com/overmindv/parker/internal/observability"
)

// HTTP возвращает роутер со встроенными проверками состояния.
func (a *App) HTTP() *httpkit.Server { return httpkit.NewServer(a.mux) }

// initServer настраивает маршруты, защиту и наблюдение за запросами.
func (a *App) initServer() {
	a.mux = http.NewServeMux()
	a.mux.HandleFunc("GET /health", a.handleHealth)
	a.mux.HandleFunc("GET /ready", a.handleReady)
	if a.opts.MetricsEnabled {
		a.metrics = observability.NewMetrics(true)
		a.mux.Handle("GET /metrics", a.metrics.Handler())
	}
	if a.opts.PprofEnabled {
		a.registerPprof()
	}

	// Порядок снаружи внутрь: recover → request-id → trace → access-log → metrics.
	handler := http.Handler(a.mux)
	if a.metrics != nil {
		handler = observability.HTTPMiddleware(a.metrics, a.opts.ServiceName)(handler)
	}
	handler = httpkit.AccessLogMiddleware(a.log)(handler)
	handler = a.tracing.ServerMiddleware(handler)
	handler = httpkit.RequestIDMiddleware(handler)
	handler = httpkit.RecoverMiddleware(a.log)(handler)

	a.server = &http.Server{
		Addr:              a.opts.HTTPAddress,
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       a.opts.ReadTimeout,
		WriteTimeout:      a.opts.WriteTimeout,
		IdleTimeout:       60 * time.Second,
	}
}

// registerPprof подключает стандартные маршруты профилирования.
func (a *App) registerPprof() {
	for _, p := range []string{
		"/debug/pprof/",
		"/debug/pprof/cmdline",
		"/debug/pprof/profile",
		"/debug/pprof/symbol",
		"/debug/pprof/trace",
	} {
		a.mux.Handle(p, http.DefaultServeMux)
	}
}

func (a *App) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

func (a *App) handleReady(w http.ResponseWriter, r *http.Request) {
	if err := a.health.Ready(r.Context()); err != nil {
		if a.metrics != nil {
			a.metrics.SetReady(a.opts.ServiceName, false)
		}
		http.Error(w, err.Error(), http.StatusServiceUnavailable)

		return
	}
	if a.metrics != nil {
		a.metrics.SetReady(a.opts.ServiceName, true)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// Metrics возвращает метрики приложения, если они включены.
func (a *App) Metrics() *observability.Metrics { return a.metrics }

func (a *App) Handler() http.Handler           { return a.server.Handler }
func (a *App) Tracing() *observability.Runtime { return a.tracing }
