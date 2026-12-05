//go:build integration

package dispatch_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/dispatch"
	"notification-service/internal/kafka"
	"notification-service/internal/testenv"
)

var discard = slog.New(slog.NewTextHandler(io.Discard, nil))

func produce(t *testing.T, brokers []string, topic string, n int) {
	t.Helper()
	cl, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.EnsureTopics(context.Background(), cl, []kafka.TopicSpec{{Name: topic, Partitions: 3}}); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		rec := &kgo.Record{Topic: topic, Key: []byte("k" + strconv.Itoa(i%3)), Value: []byte(strconv.Itoa(i))}
		if err := cl.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

// collector records handled values per key and fails each record's first
// attempt when failFirst is set.
type collector struct {
	mu        sync.Mutex
	byKey     map[string][]string
	attempts  map[string]int
	failFirst bool
}

func (c *collector) handle(_ context.Context, rec *kgo.Record) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	v := string(rec.Value)
	c.attempts[v]++
	if c.failFirst && c.attempts[v] == 1 {
		return errors.New("transient failure")
	}
	c.byKey[string(rec.Key)] = append(c.byKey[string(rec.Key)], v)
	return nil
}

func (c *collector) total() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, vs := range c.byKey {
		n += len(vs)
	}
	return n
}

func runConsumer(t *testing.T, brokers []string, topic string, c *collector) (stop func()) {
	t.Helper()
	cons, err := dispatch.NewConsumer(dispatch.ConsumerConfig{
		Brokers: brokers, Group: "test-group", Topics: []string{topic},
		RetryBackoff: 50 * time.Millisecond,
	}, c.handle, discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = cons.Run(ctx) }()
	return func() { cancel(); <-done }
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met before deadline")
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func TestConsumer_RetriesFailedRecordInOrder(t *testing.T) {
	brokers := testenv.Redpanda(t)
	produce(t, brokers, "t-order", 30)
	c := &collector{byKey: map[string][]string{}, attempts: map[string]int{}, failFirst: true}

	stop := runConsumer(t, brokers, "t-order", c)
	defer stop()
	waitFor(t, 30*time.Second, func() bool { return c.total() == 30 })

	// Every record was retried rather than skipped, and per key (= per
	// partition) the original order holds.
	for key, vals := range c.byKey {
		for i := 1; i < len(vals); i++ {
			prev, _ := strconv.Atoi(vals[i-1])
			cur, _ := strconv.Atoi(vals[i])
			if cur < prev {
				t.Fatalf("key %s out of order: %v", key, vals)
			}
		}
	}
}

func TestConsumer_CommitsSoRestartResumes(t *testing.T) {
	brokers := testenv.Redpanda(t)
	produce(t, brokers, "t-commit", 10)

	first := &collector{byKey: map[string][]string{}, attempts: map[string]int{}}
	stop := runConsumer(t, brokers, "t-commit", first)
	waitFor(t, 30*time.Second, func() bool { return first.total() == 10 })
	stop() // graceful stop commits marked offsets

	produce(t, brokers, "t-commit", 5) // values 0..4 again, but new offsets
	second := &collector{byKey: map[string][]string{}, attempts: map[string]int{}}
	stop = runConsumer(t, brokers, "t-commit", second)
	defer stop()
	waitFor(t, 30*time.Second, func() bool { return second.total() >= 5 })
	time.Sleep(time.Second) // give any wrongly re-delivered records time to show up

	if got := second.total(); got != 5 {
		t.Fatalf("after restart handled %d records, want only the 5 new ones", got)
	}
}

// Regression: stopping the consumer (SIGTERM on deploy) cancelled the context
// of the delivery in flight, so it was cut off, never committed, and sent
// again after the restart.
func TestConsumer_ShutdownLetsInFlightRecordFinish(t *testing.T) {
	brokers := testenv.Redpanda(t)
	produce(t, brokers, "t-shutdown", 1)

	started := make(chan struct{})
	var (
		mu         sync.Mutex
		finished   bool
		ctxErrSeen error
	)
	slow := func(ctx context.Context, _ *kgo.Record) error {
		close(started)
		time.Sleep(time.Second) // a delivery in progress
		mu.Lock()
		finished, ctxErrSeen = true, ctx.Err()
		mu.Unlock()
		return nil
	}
	cons, err := dispatch.NewConsumer(dispatch.ConsumerConfig{
		Brokers: brokers, Group: "shutdown-group", Topics: []string{"t-shutdown"},
	}, slow, discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = cons.Run(ctx) }()

	select {
	case <-started:
	case <-time.After(30 * time.Second):
		t.Fatal("record never reached the handler")
	}
	cancel() // shutdown while the record is in flight
	<-done

	mu.Lock()
	defer mu.Unlock()
	if !finished || ctxErrSeen != nil {
		t.Fatalf("in-flight handler finished=%v, ctx.Err()=%v; want it to finish with a live context", finished, ctxErrSeen)
	}

	// The record was committed on shutdown, so a new consumer in the same
	// group must not get it again.
	again := &collector{byKey: map[string][]string{}, attempts: map[string]int{}}
	stop := runConsumerGroup(t, brokers, "shutdown-group", "t-shutdown", again)
	defer stop()
	time.Sleep(3 * time.Second)
	if n := again.total(); n != 0 {
		t.Fatalf("record redelivered after a graceful shutdown (%d times)", n)
	}
}

func runConsumerGroup(t *testing.T, brokers []string, group, topic string, c *collector) (stop func()) {
	t.Helper()
	cons, err := dispatch.NewConsumer(dispatch.ConsumerConfig{
		Brokers: brokers, Group: group, Topics: []string{topic}, RetryBackoff: 50 * time.Millisecond,
	}, c.handle, discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = cons.Run(ctx) }()
	return func() { cancel(); <-done }
}

// produceOne writes records with the given values, each under its own key, to
// a single-partition topic, so every record shares one partition.
func produceOne(t *testing.T, brokers []string, topic string, values ...string) {
	t.Helper()
	cl, err := kafka.NewClient(brokers)
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := kafka.EnsureTopics(context.Background(), cl, []kafka.TopicSpec{{Name: topic, Partitions: 1}}); err != nil {
		t.Fatal(err)
	}
	for _, v := range values {
		rec := &kgo.Record{Topic: topic, Key: []byte("key-" + v), Value: []byte(v)}
		if err := cl.ProduceSync(context.Background(), rec).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}
}

func startConsumer(t *testing.T, cfg dispatch.ConsumerConfig, handle dispatch.HandleFunc) (stop func()) {
	t.Helper()
	cons, err := dispatch.NewConsumer(cfg, handle, discard)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = cons.Run(ctx) }()
	var once sync.Once
	stop = func() { once.Do(func() { cancel(); <-done }) }
	t.Cleanup(stop)
	return stop
}

// A receiver that hangs must not hold up unrelated records that happen to
// share its partition: the fast record behind the slow one is handled while
// the slow one is still in flight.
func TestConsumer_SlowRecordDoesNotDelayFastRecordOnSamePartition(t *testing.T) {
	brokers := testenv.Redpanda(t)
	produceOne(t, brokers, "t-hol", "slow", "fast")

	release := make(chan struct{})
	fastDone := make(chan struct{})
	handle := func(ctx context.Context, rec *kgo.Record) error {
		switch string(rec.Value) {
		case "slow":
			select {
			case <-release:
			case <-ctx.Done():
			}
		case "fast":
			close(fastDone)
		}
		return nil
	}
	startConsumer(t, dispatch.ConsumerConfig{
		Brokers: brokers, Group: "hol-group", Topics: []string{"t-hol"},
		PartitionConcurrency: 4, ShutdownGrace: time.Second,
	}, handle)

	select {
	case <-fastDone:
	case <-time.After(20 * time.Second):
		t.Fatal("fast record was not handled while a slow record on the same partition was in flight")
	}
	close(release)
}

// Records finish out of order inside a partition, but the committed offset
// only ever covers a contiguous prefix of finished records. Here offset 1
// never finishes, so after a restart the group must resume at offset 1, not
// after the records 2..4 that did finish.
func TestConsumer_WatermarkNeverCommitsPastUnfinishedOffset(t *testing.T) {
	brokers := testenv.Redpanda(t)
	produceOne(t, brokers, "t-watermark", "0", "1", "2", "3", "4")

	var (
		mu      sync.Mutex
		handled = map[string]int{}
	)
	count := func(v string) int { mu.Lock(); defer mu.Unlock(); return handled[v] }
	first := func(ctx context.Context, rec *kgo.Record) error {
		if string(rec.Value) == "1" {
			<-ctx.Done() // hangs until the shutdown grace runs out
			return ctx.Err()
		}
		mu.Lock()
		handled[string(rec.Value)]++
		mu.Unlock()
		return nil
	}
	stop := startConsumer(t, dispatch.ConsumerConfig{
		Brokers: brokers, Group: "watermark-group", Topics: []string{"t-watermark"},
		PartitionConcurrency: 8, ShutdownGrace: 500 * time.Millisecond, RetryBackoff: 50 * time.Millisecond,
	}, first)
	waitFor(t, 30*time.Second, func() bool {
		return count("0") == 1 && count("2") == 1 && count("3") == 1 && count("4") == 1
	})
	time.Sleep(1500 * time.Millisecond) // let the autocommit tick run with 2..4 finished
	stop()

	second := &collector{byKey: map[string][]string{}, attempts: map[string]int{}}
	startConsumer(t, dispatch.ConsumerConfig{
		Brokers: brokers, Group: "watermark-group", Topics: []string{"t-watermark"},
		RetryBackoff: 50 * time.Millisecond,
	}, second.handle)
	waitFor(t, 30*time.Second, func() bool { return second.total() >= 4 })
	time.Sleep(time.Second) // give a wrongly redelivered offset 0 time to show up

	var got []string
	second.mu.Lock()
	for _, vs := range second.byKey {
		got = append(got, vs...)
	}
	second.mu.Unlock()
	sort.Strings(got)
	if want := []string{"1", "2", "3", "4"}; !slices.Equal(got, want) {
		t.Fatalf("after restart handled %v, want %v (resume at the unfinished offset 1)", got, want)
	}
}
