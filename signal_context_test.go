package parker

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSignalContext(t *testing.T) {
	t.Parallel()

	type contextKey string
	const key contextKey = "request"
	tests := []struct {
		name         string
		cancelParent bool
		want         error
	}{
		{
			name: "отмена команды",
			want: context.Canceled,
		},
		{
			name:         "отмена родителя",
			cancelParent: true,
			want:         context.Canceled,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parent, cancel := context.WithCancel(context.WithValue(context.Background(), key, "value"))
			defer cancel()
			ctx, stop := SignalContext(parent)
			defer stop()
			if ctx.Value(key) != "value" {
				t.Fatal("потеряно значение родительского контекста")
			}
			if tt.cancelParent {
				cancel()
			} else {
				stop()
			}
			select {
			case <-ctx.Done():
				if !errors.Is(ctx.Err(), tt.want) {
					t.Fatalf("ошибка = %v, ожидалась %v", ctx.Err(), tt.want)
				}
			case <-time.After(time.Second):
				t.Fatal("контекст команды не остановился")
			}
		})
	}
}
