package notifications

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	kafka "github.com/segmentio/kafka-go"
)

// ErrQueueFull is returned, and the message dropped, when Kafka has been
// unreachable long enough for the pending messages to reach
// Config.MaxPendingBytes.
var ErrQueueFull = errors.New("notifications: too many pending messages")

// ErrClosed is returned by a publish after Close.
var ErrClosed = errors.New("notifications: client is closed")

// messageOverhead approximates what a pending message costs besides its bytes.
const messageOverhead = 256

type writeFunc func(ctx context.Context, msgs ...kafka.Message) error

// sendQueue holds the messages of an Async client until Kafka confirms them.
//
// Adding never waits. Each topic has its own goroutine, which sends in order and
// tries again what failed before going on: messages of a topic never overtake
// each other, and a topic in trouble does not hold up the rest. A message that
// cannot be sent is dropped and logged, never silently lost.
type sendQueue struct {
	write      writeFunc
	batchSize  int
	maxPending int
	retryFor   time.Duration
	retryPause time.Duration
	closeWait  time.Duration
	logf       func(format string, args ...any)

	ctx    context.Context // cancelled when Close stops waiting
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu      sync.Mutex
	closed  bool
	pending int // bytes, being sent included
	topics  map[string]*topicQueue
}

type topicQueue struct {
	msgs []kafka.Message
	wake chan struct{} // holds one token: "look at msgs again"
}

func newSendQueue(cfg Config, write writeFunc) *sendQueue {
	ctx, cancel := context.WithCancel(context.Background())
	return &sendQueue{
		write: write, batchSize: max(cfg.BatchSize, 1), maxPending: cfg.MaxPendingBytes,
		retryFor: cfg.RetryFor, retryPause: time.Second, closeWait: cfg.CloseTimeout, logf: cfg.Logf,
		ctx: ctx, cancel: cancel, topics: map[string]*topicQueue{},
	}
}

func messageSize(m kafka.Message) int {
	n := messageOverhead + len(m.Key) + len(m.Value)
	for _, h := range m.Headers {
		n += len(h.Key) + len(h.Value)
	}
	return n
}

func (q *sendQueue) add(m kafka.Message) error {
	size := messageSize(m)
	q.mu.Lock()
	err := error(nil)
	switch {
	case q.closed:
		err = ErrClosed
	case q.pending+size > q.maxPending:
		err = ErrQueueFull
	default:
		q.pending += size
		t := q.topics[m.Topic]
		if t == nil {
			t = &topicQueue{wake: make(chan struct{}, 1)}
			q.topics[m.Topic] = t
			q.wg.Add(1)
			go q.run(t)
		}
		t.msgs = append(t.msgs, m)
		t.signal()
	}
	q.mu.Unlock()
	if err != nil {
		q.logDropped(m, err)
	}
	return err
}

func (t *topicQueue) signal() {
	select {
	case t.wake <- struct{}{}:
	default:
	}
}

// run sends a topic's messages until the queue is closed and empty.
func (q *sendQueue) run(t *topicQueue) {
	defer q.wg.Done()
	for range t.wake {
		for {
			q.mu.Lock()
			n := min(len(t.msgs), q.batchSize)
			batch := t.msgs[:n:n]
			t.msgs = t.msgs[n:]
			if len(t.msgs) == 0 {
				t.msgs = nil // frees what was sent
			}
			closed := q.closed
			q.mu.Unlock()
			if n == 0 {
				if closed {
					return
				}
				break
			}
			q.send(batch)
			q.release(batch)
		}
	}
}

func (q *sendQueue) release(msgs []kafka.Message) {
	n := 0
	for _, m := range msgs {
		n += messageSize(m)
	}
	q.mu.Lock()
	q.pending -= n
	q.mu.Unlock()
}

// send delivers msgs, trying again for up to retryFor. The bytes of a message
// never change between tries, so a copy keeps its event_id and trace_id.
func (q *sendQueue) send(msgs []kafka.Message) {
	start := time.Now()
	for {
		err := q.write(q.ctx, msgs...)
		if err == nil {
			return
		}
		failed, cause := q.dropHopeless(msgs, err)
		if len(failed) == 0 {
			return
		}
		if q.ctx.Err() != nil || time.Since(start) >= q.retryFor {
			for i, m := range failed {
				q.logDropped(m, cause[i])
			}
			return
		}
		msgs = failed
		select {
		case <-time.After(q.retryPause):
		case <-q.ctx.Done():
		}
	}
}

// dropHopeless logs the messages that would fail the same way every time and
// returns the others, with why each one failed.
func (q *sendQueue) dropHopeless(msgs []kafka.Message, err error) (retry []kafka.Message, cause []error) {
	// Nothing was sent: one message is over the limit, the rest can go.
	var tooLarge kafka.MessageTooLargeError
	if errors.As(err, &tooLarge) {
		q.logDropped(tooLarge.Message, err)
		for range tooLarge.Remaining {
			cause = append(cause, err)
		}
		return tooLarge.Remaining, cause
	}
	each, isEach := err.(kafka.WriteErrors)
	for i, m := range msgs {
		e := err
		if isEach && len(each) == len(msgs) {
			e = each[i]
		}
		switch {
		case e == nil:
		case hopeless(e):
			q.logDropped(m, e)
		default:
			retry, cause = append(retry, m), append(cause, e)
		}
	}
	return retry, cause
}

// hopeless is an answer from Kafka that will not change by asking again: a
// message too large, no permission, an invalid topic. Network errors are not.
func hopeless(err error) bool {
	var k kafka.Error
	return errors.As(err, &k) && !k.Temporary()
}

// close sends what is pending, for up to closeWait, and logs what is left.
func (q *sendQueue) close() error {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return nil
	}
	q.closed = true
	for _, t := range q.topics {
		t.signal()
	}
	q.mu.Unlock()

	done := make(chan struct{})
	go func() { q.wg.Wait(); close(done) }()
	timer := time.NewTimer(q.closeWait)
	defer timer.Stop()
	select {
	case <-done:
		q.cancel()
		return nil
	case <-timer.C:
	}
	q.cancel() // the goroutines log what they still have
	<-done
	return fmt.Errorf("notifications: closed with messages not sent after %s", q.closeWait)
}

// logDropped identifies the message without its content: what a person wrote,
// their name, address or device never reaches the log.
func (q *sendQueue) logDropped(m kafka.Message, why error) {
	var id struct {
		EventID string `json:"event_id"`
	}
	_ = json.Unmarshal(m.Value, &id)
	trace := ""
	for _, h := range m.Headers {
		if h.Key == "trace-id" {
			trace = string(h.Value)
		}
	}
	q.logf("notifications: message NOT sent topic=%s event_id=%s trace_id=%s: %v", m.Topic, id.EventID, trace, why)
}
