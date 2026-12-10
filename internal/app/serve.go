package app

import (
	"context"
	"fmt"
	"os"

	"github.com/overmindv/parker/internal/cli"
	"github.com/overmindv/parker/internal/config"
	"github.com/overmindv/parker/internal/lifecycle"
	"github.com/overmindv/parker/internal/logging"
)

const serveCommand = "serve"

// MainArgs запускает приложение с заданным списком аргументов.
// Подкоманды: serve (по умолчанию), migrate, init, version.
func MainArgs(args []string, version string, run func(*App) error, configure func(config.Options) config.Options) int {
	cmd := serveCommand
	if len(args) > 0 && args[0] != "" && args[0][0] != '-' {
		cmd = args[0]
	}

	switch cmd {
	case serveCommand:
		return runServe(run, configure)
	case "version":
		_, _ = fmt.Fprintln(os.Stdout, "parker", version)

		return 0
	case "migrate":
		return cli.Migrate(args[1:])
	case "init":
		return cli.Init(args[1:])
	default:
		fmt.Fprintf(os.Stderr, "parker: неизвестная команда %q\n", cmd)
		fmt.Fprintln(os.Stderr, "доступные команды: serve, migrate, init, version")

		return 2
	}
}

// runServe загружает конфиг, собирает App, вызывает run(app) и запускает Runner.
func runServe(run func(*App) error, configure func(config.Options) config.Options) int {
	options, err := config.Load()
	if err != nil {
		logFatal(err)

		return 1
	}
	options = configure(options)

	logger, err := logging.New(options.LogLevel)
	if err != nil {
		logFatal(err)

		return 1
	}

	app, err := New(options, logger)
	if err != nil {
		logFatal(err)

		return 1
	}
	defer app.Close()
	tracing := app.tracing

	if run != nil {
		if err := run(app); err != nil {
			if tracing != nil {
				tracing.Shutdown(context.Background())
			}
			logger.Error("не удалось инициализировать сервис", "error", err)

			return 1
		}
	}

	ctx, stop := lifecycle.SignalContext(context.Background())
	defer stop()

	runner := lifecycle.NewRunner(logger, options.ShutdownTimeout)
	if tracing != nil {
		runner.SetAfterShutdown(tracing.Shutdown)
	}
	for _, rn := range app.runnables {
		runner.AddRunnable(rn.Name, rn.Fn)
	}

	logger.Info(options.ServiceName+" запущен",
		"address", options.HTTPAddress, "environment", options.Environment)

	if err := runner.Run(ctx, app.server); err != nil {
		logger.Error(options.ServiceName+" завершился с ошибкой", "error", err)

		return 1
	}

	return 0
}

// AdaptRun связывает пользовательский callback с публичным типом приложения.
func AdaptRun[T any](run func(*T) error, wrap func(*App) *T) func(*App) error {
	if run == nil {
		return nil
	}

	return func(a *App) error { return run(wrap(a)) }
}

// logFatal печатает ошибку в stderr.
func logFatal(err error) {
	fmt.Fprintf(os.Stderr, "parker: %v\n", err)
}
