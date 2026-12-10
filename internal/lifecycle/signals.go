package lifecycle

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// SignalContext отменяет контекст при прерывании или остановке процесса.
func SignalContext(parent context.Context) (context.Context, context.CancelFunc) {
	return signal.NotifyContext(parent, os.Interrupt, syscall.SIGTERM)
}
