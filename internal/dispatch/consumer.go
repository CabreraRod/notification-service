package dispatch

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"notification-service/internal/kafka"
)

// HandleFunc processes one record. A nil return means the record is done and
// its offset may be committed. An error means "try this record again": the
// consumer never skips past a record that failed.
type HandleFunc func(ctx context.Context, rec *kgo.Record) error

// BeforeHandleFunc runs before each record. Retry-tier consumers use it to
// wait until a record's not-before time; pause and resume stop and restart
// fetching for that record's partition while it waits.
type BeforeHandleFunc func(ctx context.Context, rec *kgo.Record, pause, resume func()) error

// ConsumerConfig configures a Consumer.
type ConsumerConfig struct {
	Brokers       []string
	Group         string
	Topics        []string
	RetryBackoff  time.Duration    // wait between attempts on a failing record (default 1s)
	ShutdownGrace time.Duration    // how long in-flight records may finish on shutdown (default 10s)
	BeforeHandle  BeforeHandleFunc // optional
}

// Consumer reads a consumer group with one goroutine per assigned partition.
//
// Within a partition, records are handled strictly in order, one at a time.
// Partitions are handled in parallel. A record's offset is marked only after
// its handler succeeded; marked offsets are committed every second and when
// partitions are revoked, so offsets are committed after processing
// (at-least-once) and a restart resumes where processing stopped.
type Consumer struct {
	cfg    ConsumerConfig
	cl     *kgo.Client
	handle HandleFunc
	logger *slog.Logger

	// ctx is the handlers' context. It is created here, not in Run, because
	// partition workers can start (from group callbacks) before Run is called.
	// It is cancelled only at the end of shutdown, after in-flight records had
	// ShutdownGrace to finish.
	ctx    context.Context
	cancel context.CancelFunc

	mu         sync.Mutex
	partitions map[topicPartition]*partitionWorker
}

type topicPartition struct {
	topic     string
	partition int32
}

type partitionWorker struct {
	recs chan []*kgo.Record
	quit chan struct{}
	done chan struct{}
}

// NewConsumer creates the group client. Call Run to start consuming.
func NewConsumer(cfg ConsumerConfig, handle HandleFunc, logger *slog.Logger) (*Consumer, error) {
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = time.Second
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 10 * time.Second
	}
	c := &Consumer{
		cfg:        cfg,
		handle:     handle,
		logger:     logger.With("group", cfg.Group),
		partitions: map[topicPartition]*partitionWorker{},
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	cl, err := kafka.NewClient(cfg.Brokers,
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.AutoCommitMarks(), // commit only offsets we marked after processing
		kgo.AutoCommitInterval(time.Second),
		kgo.OnPartitionsAssigned(c.assigned),
		kgo.OnPartitionsRevoked(c.revoked),
		kgo.OnPartitionsLost(c.lost),
	)
	if err != nil {
		return nil, fmt.Errorf("consumer %s: %w", cfg.Group, err)
	}
	c.cl = cl
	return c, nil
}

// Run polls until ctx is cancelled, then stops the partition workers,
// commits what they finished and leaves the group.
func (c *Consumer) Run(ctx context.Context) error {
	defer c.shutdown(ctx)

	for {
		fetches := c.cl.PollFetches(ctx)
		if fetches.IsClientClosed() || ctx.Err() != nil {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			c.logger.ErrorContext(ctx, "fetch error", "topic", topic, "partition", partition, "error", err)
		})
		fetches.EachPartition(func(p kgo.FetchTopicPartition) {
			if len(p.Records) == 0 {
				return
			}
			c.mu.Lock()
			w := c.partitions[topicPartition{p.Topic, p.Partition}]
			c.mu.Unlock()
			if w == nil {
				return // revoked since the fetch; the new owner will read these records
			}
			select {
			case w.recs <- p.Records:
			case <-w.quit:
			case <-ctx.Done():
			}
		})
	}
}

func (c *Consumer) shutdown(runCtx context.Context) {
	// Stop taking new records but let the ones in flight finish: they run on
	// c.ctx, which is still live. Cutting a delivery off here would leave it
	// uncommitted and send it again after the restart. Only a handler that
	// outlasts the grace period is cancelled.
	stopped := make(chan struct{})
	go func() { c.stopWorkers(c.allPartitions()); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(c.cfg.ShutdownGrace):
		c.logger.Warn("shutdown grace period expired; cancelling in-flight records")
		c.cancel()
		<-stopped
	}
	c.cancel()

	// Commit what the workers finished before leaving the group. runCtx is
	// already cancelled, so keep its values but not its cancellation.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(runCtx), 5*time.Second)
	defer cancel()
	if err := c.cl.CommitMarkedOffsets(ctx); err != nil {
		c.logger.Warn("commit on shutdown failed", "error", err)
	}
	c.cl.Close()
}

func (c *Consumer) assigned(_ context.Context, _ *kgo.Client, assigned map[string][]int32) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for topic, parts := range assigned {
		for _, p := range parts {
			w := &partitionWorker{
				recs: make(chan []*kgo.Record, 2),
				quit: make(chan struct{}),
				done: make(chan struct{}),
			}
			c.partitions[topicPartition{topic, p}] = w
			go c.work(topicPartition{topic, p}, w) //nolint:contextcheck // workers live on the consumer's run context, not the rebalance callback's
		}
	}
	c.logger.Info("partitions assigned", "assigned", assigned)
}

// revoked runs during a rebalance: let the workers finish their current
// record, then commit, so the next owner starts right after our last one.
func (c *Consumer) revoked(ctx context.Context, cl *kgo.Client, revoked map[string][]int32) {
	c.stopWorkers(revoked)
	if err := cl.CommitMarkedOffsets(ctx); err != nil {
		c.logger.Warn("commit on revoke failed", "error", err)
	}
	c.logger.Info("partitions revoked", "revoked", revoked)
}

// lost means we were kicked from the group: committing is no longer allowed,
// so just stop. The new owner redoes the uncommitted records.
func (c *Consumer) lost(_ context.Context, _ *kgo.Client, lost map[string][]int32) {
	c.stopWorkers(lost)
	c.logger.Warn("partitions lost", "lost", lost)
}

func (c *Consumer) allPartitions() map[string][]int32 {
	c.mu.Lock()
	defer c.mu.Unlock()
	all := map[string][]int32{}
	for tp := range c.partitions {
		all[tp.topic] = append(all[tp.topic], tp.partition)
	}
	return all
}

func (c *Consumer) stopWorkers(parts map[string][]int32) {
	var stopped []*partitionWorker
	c.mu.Lock()
	for topic, ps := range parts {
		for _, p := range ps {
			tp := topicPartition{topic, p}
			if w, ok := c.partitions[tp]; ok {
				close(w.quit)
				stopped = append(stopped, w)
				delete(c.partitions, tp)
			}
		}
	}
	c.mu.Unlock()
	for _, w := range stopped {
		<-w.done
	}
}

// work handles one partition's records in order until told to quit.
func (c *Consumer) work(tp topicPartition, w *partitionWorker) {
	defer close(w.done)
	// quitCtx is cancelled when this partition is revoked, so waits (retry
	// backoff, not-before) end promptly. The handler itself gets the run
	// context: a record in flight finishes instead of being cut off mid-delivery.
	quitCtx, cancel := context.WithCancel(c.runContext())
	defer cancel()
	go func() {
		select {
		case <-w.quit:
			cancel()
		case <-quitCtx.Done():
		}
	}()

	pause := func() { c.cl.PauseFetchPartitions(map[string][]int32{tp.topic: {tp.partition}}) }
	resume := func() { c.cl.ResumeFetchPartitions(map[string][]int32{tp.topic: {tp.partition}}) }

	for {
		select {
		case <-quitCtx.Done():
			return
		case recs := <-w.recs:
			for _, rec := range recs {
				if !c.process(quitCtx, rec, pause, resume) {
					return
				}
			}
		}
	}
}

// process handles rec until it succeeds and marks it for commit. It returns
// false if the partition was revoked or the consumer is stopping.
func (c *Consumer) process(quitCtx context.Context, rec *kgo.Record, pause, resume func()) bool {
	if quitCtx.Err() != nil {
		return false // revoked or stopping: leave the rest of the batch to the next owner
	}
	if c.cfg.BeforeHandle != nil {
		if err := c.cfg.BeforeHandle(quitCtx, rec, pause, resume); err != nil {
			return false
		}
	}
	for {
		// Deliberately not quitCtx: on revoke or shutdown the in-flight record
		// finishes rather than being cut off half-way (see shutdown).
		err := c.handle(c.runContext(), rec) //nolint:contextcheck // see above
		if err == nil {
			c.cl.MarkCommitRecords(rec)
			return true
		}
		c.logger.Error("handle failed; retrying the same record",
			"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "error", err)
		select {
		case <-quitCtx.Done():
			return false
		case <-time.After(c.cfg.RetryBackoff):
		}
	}
}

func (c *Consumer) runContext() context.Context { return c.ctx }
