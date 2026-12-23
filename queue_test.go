package notifications

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

// fakeKafka answers each write with answer(call, msgs); nil keeps the messages.
type fakeKafka struct {
	mu     sync.Mutex
	calls  int
	got    []kafka.Message
	answer func(ctx context.Context, call int, msgs []kafka.Message) error
}

func (f *fakeKafka) write(ctx context.Context, msgs ...kafka.Message) error {
	f.mu.Lock()
	f.calls++
	call, answer := f.calls, f.answer
	f.mu.Unlock()
	var err error
	if answer != nil {
		err = answer(ctx, call, msgs)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	each, isEach := err.(kafka.WriteErrors)
	for i, m := range msgs {
		if err == nil || isEach && each[i] == nil {
			f.got = append(f.got, m)
		}
	}
	return err
}

func (f *fakeKafka) values(topic string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, m := range f.got {
		if m.Topic == topic {
			out = append(out, string(m.Key))
		}
	}
	return strings.Join(out, " ")
}

type logged struct {
	mu    sync.Mutex
	lines []string
}

func (l *logged) logf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

func (l *logged) all() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(l.lines, "\n")
}

func testQueue(f *fakeKafka, cfg Config) (*sendQueue, *logged) {
	l := &logged{}
	cfg.Logf = l.logf
	if cfg.BatchSize == 0 {
		cfg.BatchSize = 100
	}
	q := newSendQueue(cfg.withQueueDefaults(), f.write)
	q.retryPause = time.Millisecond
	return q, l
}

func message(topic, id string) kafka.Message {
	return kafka.Message{Topic: topic, Key: []byte(id),
		Value:   []byte(`{"event_id":"ev-` + id + `","title":"SECRET TITLE","devices":["SECRET TOKEN"]}`),
		Headers: []kafka.Header{{Key: "trace-id", Value: []byte("tr-" + id)}}}
}

func add(t *testing.T, q *sendQueue, topic string, ids ...string) {
	t.Helper()
	for _, id := range ids {
		if err := q.add(message(topic, id)); err != nil {
			t.Fatal(err)
		}
	}
}

// What kafka.Writer's Async loses: a broker that dies in the middle of a write.
func TestAFailedWriteIsRetriedUnchangedAndInOrder(t *testing.T) {
	f := &fakeKafka{answer: func(_ context.Context, call int, _ []kafka.Message) error {
		if call <= 3 {
			return io.ErrUnexpectedEOF
		}
		return nil
	}}
	q, l := testQueue(f, Config{BatchSize: 2})
	add(t, q, "push", "1", "2", "3", "4", "5")
	if err := q.close(); err != nil {
		t.Fatal(err)
	}
	if got := f.values("push"); got != "1 2 3 4 5" {
		t.Errorf("Kafka got %q", got)
	}
	want := message("push", "1")
	if string(f.got[0].Value) != string(want.Value) || string(f.got[0].Headers[0].Value) != "tr-1" {
		t.Errorf("the retried message changed: %s", f.got[0].Value)
	}
	if q.pending != 0 || l.all() != "" {
		t.Errorf("pending %d, log %q", q.pending, l.all())
	}
}

// Only what failed goes again: the rest of the batch is already in Kafka.
func TestOnlyTheFailedPartIsRetried(t *testing.T) {
	f := &fakeKafka{answer: func(_ context.Context, call int, msgs []kafka.Message) error {
		if call == 1 && len(msgs) == 3 {
			return kafka.WriteErrors{nil, kafka.NotLeaderForPartition, nil}
		}
		return nil
	}}
	q, _ := testQueue(f, Config{})
	q.send([]kafka.Message{message("push", "1"), message("push", "2"), message("push", "3")})
	if got := f.values("push"); got != "1 3 2" {
		t.Errorf("Kafka got %q, want 1 3 2", got)
	}
}

func TestWhatCannotWorkIsDroppedAtOnceAndLoggedWithoutItsContent(t *testing.T) {
	one, two, three := message("push", "1"), message("push", "2"), message("push", "3")
	for name, answer := range map[string]func(call int) error{
		"refused by Kafka": func(call int) error {
			if call == 1 {
				return kafka.WriteErrors{nil, kafka.TopicAuthorizationFailed, nil}
			}
			return nil
		},
		"too large": func(call int) error {
			if call == 1 {
				return kafka.MessageTooLargeError{Message: two, Remaining: []kafka.Message{one, three}}
			}
			return nil
		},
	} {
		f := &fakeKafka{answer: func(_ context.Context, call int, _ []kafka.Message) error { return answer(call) }}
		q, l := testQueue(f, Config{})
		q.send([]kafka.Message{one, two, three})
		if got := f.values("push"); got != "1 3" {
			t.Errorf("%s: Kafka got %q, want 1 3", name, got)
		}
		log := l.all()
		if len(l.lines) != 1 || !strings.Contains(log, "topic=push event_id=ev-2 trace_id=tr-2") {
			t.Errorf("%s: log %q", name, log)
		}
		if strings.Contains(log, "SECRET") {
			t.Errorf("%s: the log has the message's content: %q", name, log)
		}
	}
}

// Kafka down: adding never waits, memory stops growing, and what does not fit
// is logged. When it comes back, what was kept goes out.
func TestTheQueueIsCappedAndNeverWaits(t *testing.T) {
	back := make(chan struct{})
	f := &fakeKafka{answer: func(ctx context.Context, _ int, _ []kafka.Message) error {
		select {
		case <-back:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}}
	size := messageSize(message("push", "0"))
	q, l := testQueue(f, Config{MaxPendingBytes: 10 * size})
	start, full := time.Now(), 0
	for i := 0; i < 1000; i++ {
		if err := q.add(message("push", fmt.Sprint(i%10))); errors.Is(err, ErrQueueFull) {
			full++
		} else if err != nil {
			t.Fatal(err)
		}
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("adding waited %s", took)
	}
	if full != 990 || len(l.lines) != 990 {
		t.Errorf("%d refused, %d logged; want 990", full, len(l.lines))
	}
	close(back)
	if err := q.close(); err != nil {
		t.Fatal(err)
	}
	if len(f.got) != 10 || q.pending != 0 {
		t.Errorf("Kafka got %d, pending %d; want 10 and 0", len(f.got), q.pending)
	}
}

func TestItGivesUpAfterRetryFor(t *testing.T) {
	f := &fakeKafka{answer: func(context.Context, int, []kafka.Message) error { return io.EOF }}
	q, l := testQueue(f, Config{RetryFor: 30 * time.Millisecond})
	q.send([]kafka.Message{message("push", "1")})
	if f.calls < 2 || !strings.Contains(l.all(), "event_id=ev-1") {
		t.Errorf("%d tries, log %q", f.calls, l.all())
	}
}

// A topic that does not work does not hold up the others.
func TestTopicsDoNotWaitForEachOther(t *testing.T) {
	f := &fakeKafka{answer: func(ctx context.Context, _ int, msgs []kafka.Message) error {
		if msgs[0].Topic == "missing" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	}}
	q, l := testQueue(f, Config{CloseTimeout: 300 * time.Millisecond})
	add(t, q, "missing", "1")
	add(t, q, "push", "2")
	for i := 0; f.values("push") == ""; i++ {
		if i > 200 {
			t.Fatal("push waited for the other topic")
		}
		time.Sleep(time.Millisecond)
	}
	// Close stops waiting, says so, and logs what is left.
	start := time.Now()
	if err := q.close(); err == nil {
		t.Error("close said everything was sent")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("close took %s", took)
	}
	if !strings.Contains(l.all(), "topic=missing event_id=ev-1") {
		t.Errorf("log %q", l.all())
	}
	if err := q.add(message("push", "3")); !errors.Is(err, ErrClosed) {
		t.Errorf("after close: %v, want ErrClosed", err)
	}
	if err := q.close(); err != nil {
		t.Errorf("a second close: %v", err)
	}
}

func TestManyPublishersAtOnce(t *testing.T) {
	f := &fakeKafka{answer: func(_ context.Context, call int, _ []kafka.Message) error {
		if call%3 == 0 {
			return io.EOF
		}
		return nil
	}}
	q, _ := testQueue(f, Config{BatchSize: 7})
	var wg sync.WaitGroup
	for g := 0; g < 20; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				_ = q.add(message(fmt.Sprintf("t%d", g%3), fmt.Sprint(i)))
			}
		}()
	}
	wg.Wait()
	if err := q.close(); err != nil {
		t.Fatal(err)
	}
	if len(f.got) != 2000 || q.pending != 0 {
		t.Errorf("Kafka got %d, pending %d; want 2000 and 0", len(f.got), q.pending)
	}
}

// The client uses the queue when Async, and gives each publish its own ids once.
func TestAsyncClientUsesTheQueue(t *testing.T) {
	for _, async := range []bool{true, false} {
		p, err := newKafkaProducer(Config{Brokers: "127.0.0.1:1", Async: async, Enabled: true})
		if err != nil {
			t.Fatal(err)
		}
		if (p.queue != nil) != async || p.writer.Async {
			t.Errorf("async %v: queue %v, kafka's own async %v", async, p.queue != nil, p.writer.Async)
		}
	}
	f := &fakeKafka{answer: func(_ context.Context, call int, _ []kafka.Message) error {
		if call == 1 {
			return io.EOF
		}
		return nil
	}}
	q, _ := testQueue(f, Config{})
	c := NewClientWithProducer(&kafkaProducer{writer: &kafka.Writer{}, queue: q, enabled: true}, Topics{})
	ctx, cancel := context.WithCancel(context.Background())
	cancel() // a request that has ended does not take its messages with it
	if err := c.PublishPush(ctx, PushMessage{UserID: 1, Title: "x", Devices: []string{"d"}}); err != nil {
		t.Fatal(err)
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if len(f.got) != 1 || !strings.Contains(string(f.got[0].Value), `"event_id":"`) {
		t.Errorf("Kafka got %d messages", len(f.got))
	}
}

// With a real Kafka: NOTIFICATIONS_TEST_BROKERS=host:port,... go test ./...
func TestARealKafkaGetsEverythingBeforeCloseReturns(t *testing.T) {
	brokers := os.Getenv("NOTIFICATIONS_TEST_BROKERS")
	if brokers == "" {
		t.Skip("NOTIFICATIONS_TEST_BROKERS not set")
	}
	topic := fmt.Sprintf("queue-test-%d", time.Now().UnixNano())
	kc := &kafka.Client{Addr: kafka.TCP(splitBrokers(brokers)...)}
	if _, err := kc.CreateTopics(context.Background(), &kafka.CreateTopicsRequest{Topics: []kafka.TopicConfig{{Topic: topic, NumPartitions: 1, ReplicationFactor: 1}}}); err != nil {
		t.Fatal(err)
	}
	cfg := ConfigFromEnv()
	cfg.Brokers, cfg.Enabled, cfg.Topics.PushBatch = brokers, true, topic
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 500; i++ {
		if err := c.PublishPush(context.Background(), PushMessage{UserID: i, Title: "x", Devices: []string{"d"}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: splitBrokers(brokers), Topic: topic})
	defer r.Close()
	for i := 0; i < 500; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		m, err := r.ReadMessage(ctx)
		cancel()
		if err != nil {
			t.Fatalf("after %d messages: %v", i, err)
		}
		if string(m.Key) != fmt.Sprint(i) {
			t.Fatalf("message %d has key %s: out of order", i, m.Key)
		}
	}
}

// Close does not sit out a pause between tries.
func TestCloseInterruptsThePauseBetweenTries(t *testing.T) {
	f := &fakeKafka{answer: func(context.Context, int, []kafka.Message) error { return io.EOF }}
	q, l := testQueue(f, Config{CloseTimeout: 50 * time.Millisecond})
	q.retryPause = time.Minute
	add(t, q, "push", "1")
	done := make(chan error, 1)
	go func() { done <- q.close() }()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(l.all(), "event_id=ev-1") {
			t.Errorf("err %v, log %q", err, l.all())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("close waited for the pause")
	}
}
