package outbox

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"
)

type fakeOutbox struct {
	pending []Record
	sent    []string
	limit   int
}

func (f *fakeOutbox) FetchPending(_ context.Context, limit int) ([]Record, error) {
	f.limit = limit

	return f.pending, nil
}

func (f *fakeOutbox) MarkSent(_ context.Context, ids []string) error {
	f.sent = append(f.sent, ids...)

	return nil
}

type fakePublisher struct {
	published []string // keys
	failTopic string
}

func (f *fakePublisher) Publish(_ context.Context, topic, key string, _ []byte) error {
	if f.failTopic != "" && topic == f.failTopic {
		return errors.New("publish failed")
	}
	f.published = append(f.published, key)

	return nil
}

func TestOutboxDispatcher_FlushPublishesAndMarks(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{
		pending: []Record{
			{
				ID:    "1",
				Topic: "t",
				Key:   "k1",
			},
			{
				ID:    "2",
				Topic: "t",
				Key:   "k2",
			},
		},
	}
	pub := &fakePublisher{}

	d := NewDispatcherWithPublisher(outbox, pub, 0, 100, discardLog())
	d.flushOnce(context.Background())

	if len(pub.published) != 2 {
		t.Fatalf("ожидалась публикация 2 записей, опубликовано %d", len(pub.published))
	}
	if len(outbox.sent) != 2 || outbox.sent[0] != "1" || outbox.sent[1] != "2" {
		t.Fatalf("ожидались sent=[1 2], получили %v", outbox.sent)
	}
}

func TestOutboxDispatcher_PublishFailureNotMarked(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{
		pending: []Record{
			{
				ID:    "1",
				Topic: "bad",
				Key:   "k1",
			},
			{
				ID:    "2",
				Topic: "good",
				Key:   "k2",
			},
		},
	}
	pub := &fakePublisher{
		failTopic: "bad",
	}

	d := NewDispatcherWithPublisher(outbox, pub, 0, 100, discardLog())
	d.flushOnce(context.Background())

	// Только успешная запись отправлена и помечена.
	if len(pub.published) != 1 || pub.published[0] != "k2" {
		t.Fatalf("ожидалась публикация только k2, получили %v", pub.published)
	}
	if len(outbox.sent) != 1 || outbox.sent[0] != "2" {
		t.Fatalf("ожидались sent=[2], получили %v", outbox.sent)
	}
}

func TestOutboxDispatcher_EmptyNoOp(t *testing.T) {
	t.Parallel()

	outbox := &fakeOutbox{}
	pub := &fakePublisher{}
	d := NewDispatcherWithPublisher(outbox, pub, 0, 100, discardLog())
	d.flushOnce(context.Background())
	if len(pub.published) != 0 || len(outbox.sent) != 0 {
		t.Fatal("при пустой очереди не должно быть публикаций")
	}
}

type budgetPublisher struct {
	healthy bool
}

func (p *budgetPublisher) Publish(ctx context.Context, topic, key string, value []byte) error {
	if topic == "slow" {
		<-ctx.Done()

		return ctx.Err()
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	p.healthy = true

	return nil
}
func TestOutboxSlowRecordDoesNotConsumeBatchLease(t *testing.T) {
	t.Parallel()

	deadline := time.Now().Add(200 * time.Millisecond)
	outbox := &fakeOutbox{
		pending: []Record{{
			ID:         "1",
			Topic:      "slow",
			LeaseUntil: deadline,
		}, {
			ID:         "2",
			Topic:      "healthy",
			LeaseUntil: deadline,
		}},
	}
	pub := &budgetPublisher{}
	NewDispatcherWithPublisher(outbox, pub, 0, 100, discardLog()).flushOnce(context.Background())
	if !pub.healthy {
		t.Fatal("slow record starved healthy event")
	}
}

func discardLog() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}
