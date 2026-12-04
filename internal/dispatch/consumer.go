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

	// PartitionConcurrency is how many records of one partition are handled
	// at once (default 8). Records with the same key never run at the same
	// time; they run one after another, in offset order.
	PartitionConcurrency int
}

// DefaultPartitionConcurrency is the default ConsumerConfig.PartitionConcurrency.
const DefaultPartitionConcurrency = 8

// maxBufferedRecords is how many fetched records a partition may hold before
// fetching for it is paused. One slow partition then stops its own fetching
// instead of stalling the poll loop that feeds every other partition.
const maxBufferedRecords = 512

// Consumer reads a consumer group with one worker per assigned partition.
//
// A partition worker handles up to PartitionConcurrency of its records at
// once, so one slow record (a receiver that hangs until the webhook timeout)
// does not hold up the unrelated records behind it. Records with the same key
// (the notification id) still run one at a time, in offset order.
//
// Records finish out of order, so a record's offset is not committed when it
// finishes: a watermark marks the end of the contiguous run of finished
// records (see watermark). Marked offsets are committed every second and when
// partitions are revoked, so offsets are committed after processing
// (at-least-once) and a restart resumes at the first unfinished record.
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

// partitionWorker holds one partition's fetched records until its worker
// takes them. The poll loop appends without ever blocking; when too many
// records wait, fetching for the partition is paused until the worker has
// drained half of them.
type partitionWorker struct {
	quit   chan struct{}
	done   chan struct{}
	ready  chan struct{} // signalled when records are appended
	pauser *pauser

	mu         sync.Mutex
	buf        []*kgo.Record
	bufferFull bool // holds one pauser count
	closed     bool // the worker exited: drop further records
}

// push appends records fetched for the partition. It never blocks.
func (w *partitionWorker) push(recs []*kgo.Record) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return // revoked since the fetch; the new owner will read these records
	}
	w.buf = append(w.buf, recs...)
	if len(w.buf) >= maxBufferedRecords && !w.bufferFull {
		w.bufferFull = true
		w.pauser.acquire()
	}
	select {
	case w.ready <- struct{}{}:
	default:
	}
}

// next returns the oldest buffered record, waiting for one if needed. It
// returns nil when ctx is done.
func (w *partitionWorker) next(ctx context.Context) *kgo.Record {
	for {
		w.mu.Lock()
		if len(w.buf) > 0 {
			rec := w.buf[0]
			w.buf[0] = nil
			w.buf = w.buf[1:]
			if w.bufferFull && len(w.buf) <= maxBufferedRecords/2 {
				w.bufferFull = false
				w.pauser.release()
			}
			w.mu.Unlock()
			return rec
		}
		w.mu.Unlock()
		select {
		case <-w.ready:
		case <-ctx.Done():
			return nil
		}
	}
}

// close drops the buffered records and lifts the full-buffer pause: paused
// partitions stay paused across rebalances, so a pause must never outlive
// the worker.
func (w *partitionWorker) close() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	w.buf = nil
	if w.bufferFull {
		w.bufferFull = false
		w.pauser.release()
	}
}

// NewConsumer creates the group client. Call Run to start consuming.
func NewConsumer(cfg ConsumerConfig, handle HandleFunc, logger *slog.Logger) (*Consumer, error) {
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = time.Second
	}
	if cfg.ShutdownGrace <= 0 {
		cfg.ShutdownGrace = 10 * time.Second
	}
	if cfg.PartitionConcurrency <= 0 {
		cfg.PartitionConcurrency = DefaultPartitionConcurrency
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
			w.push(p.Records)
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
			tp := map[string][]int32{topic: {p}}
			w := &partitionWorker{
				quit:  make(chan struct{}),
				done:  make(chan struct{}),
				ready: make(chan struct{}, 1),
				pauser: &pauser{
					pause:  func() { c.cl.PauseFetchPartitions(tp) },
					resume: func() { c.cl.ResumeFetchPartitions(tp) },
				},
			}
			c.partitions[topicPartition{topic, p}] = w
			go c.work(w) //nolint:contextcheck // workers live on the consumer's run context, not the rebalance callback's
		}
	}
	c.logger.Info("partitions assigned", "assigned", assigned)
}

// revoked runs during a rebalance: let the workers finish their in-flight
// records, then commit, so the next owner starts right after our last one.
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

// work handles one partition's records until told to quit.
//
// It takes records in offset order and starts each one as soon as a slot is
// free (PartitionConcurrency slots), unless a record with the same key is
// still running: then it queues behind that record and runs after it. A
// queued record holds its slot too, so a partition never has more than
// PartitionConcurrency records in flight.
func (c *Consumer) work(w *partitionWorker) {
	defer close(w.done)
	// quitCtx is cancelled when this partition is revoked, so waits (retry
	// backoff, not-before, a free slot) end promptly. Handlers themselves get
	// the run context: a record in flight finishes instead of being cut off
	// mid-delivery.
	quitCtx, cancel := context.WithCancel(c.runContext())
	defer cancel()
	go func() {
		select {
		case <-w.quit:
			cancel()
		case <-quitCtx.Done():
		}
	}()

	p := &partitionRun{
		c:       c,
		quitCtx: quitCtx,
		pauser:  w.pauser,
		slots:   make(chan struct{}, c.cfg.PartitionConcurrency),
		keys:    map[string][]*kgo.Record{},
	}
	for {
		select {
		case p.slots <- struct{}{}:
		case <-quitCtx.Done():
		}
		if quitCtx.Err() != nil {
			break
		}
		rec := w.next(quitCtx)
		if rec == nil {
			break
		}
		p.marks.admit(rec.Offset)
		if p.enqueue(rec) {
			p.wg.Add(1)
			go p.runKey(rec)
		}
	}
	// Revoked or stopping: wait for the records in flight, then drop the
	// rest. The commit that follows (revoked, shutdown) covers what finished.
	p.wg.Wait()
	w.close()
}

// partitionRun is the state of one partition worker's records in flight.
type partitionRun struct {
	c       *Consumer
	quitCtx context.Context
	pauser  *pauser
	slots   chan struct{} // one entry per admitted record not yet finished
	marks   watermark
	wg      sync.WaitGroup

	mu   sync.Mutex
	keys map[string][]*kgo.Record // running key → records queued behind it
}

// enqueue reports whether rec can start now. If a record with the same key is
// running, rec is queued behind it and enqueue returns false.
func (p *partitionRun) enqueue(rec *kgo.Record) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	key := string(rec.Key)
	if queued, running := p.keys[key]; running {
		p.keys[key] = append(queued, rec)
		return false
	}
	p.keys[key] = nil
	return true
}

// nextForKey returns the record queued behind key, or nil (and key stops
// running) if there is none.
func (p *partitionRun) nextForKey(key string) *kgo.Record {
	p.mu.Lock()
	defer p.mu.Unlock()
	queued := p.keys[key]
	if len(queued) == 0 {
		delete(p.keys, key)
		return nil
	}
	p.keys[key] = queued[1:]
	return queued[0]
}

// dropKey stops key and returns how many records were queued behind it.
func (p *partitionRun) dropKey(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.keys[key])
	delete(p.keys, key)
	return n
}

// runKey handles rec, then every record queued behind its key, in order.
func (p *partitionRun) runKey(rec *kgo.Record) {
	defer p.wg.Done()
	key := string(rec.Key)
	for rec != nil {
		if !p.c.process(p.quitCtx, rec, p.pauser.acquire, p.pauser.release) {
			// Revoked or stopping: rec and the records queued behind it stay
			// unfinished, so the watermark stops below them and the next
			// owner handles them.
			for range p.dropKey(key) + 1 {
				<-p.slots
			}
			return
		}
		p.marks.finish(rec, func(r *kgo.Record) { p.c.cl.MarkCommitRecords(r) })
		<-p.slots
		rec = p.nextForKey(key)
	}
}

// process handles rec until it succeeds. It returns false, leaving rec
// unfinished, if the partition was revoked or the consumer is stopping.
func (c *Consumer) process(quitCtx context.Context, rec *kgo.Record, pause, resume func()) bool {
	if quitCtx.Err() != nil {
		return false // revoked or stopping: leave the record to the next owner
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
