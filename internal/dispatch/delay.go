package dispatch

import (
	"context"
	"log/slog"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// WaitUntilDue blocks until rec's not-before time has passed.
//
// While it waits, fetching for rec's partition is paused (pause and resume are
// reference-counted by the consumer, so several waiting records and a full
// buffer can hold the pause at once), so the client does not keep buffering
// records that will wait anyway. Records in one retry tier all carry the same
// delay, so they become due roughly in offset order: the records waiting in a
// partition's slots are the earliest ones.
//
// A record without the header (first attempts) proceeds at once. A malformed
// header is logged and the record proceeds too: delivering a retry early is
// better than wedging the partition on it.
func WaitUntilDue(ctx context.Context, rec *kgo.Record, now func() time.Time,
	pause, resume func(), sleep func(context.Context, time.Duration) error,
) error {
	notBefore, ok := notBeforeOf(rec)
	if !ok {
		return nil
	}
	wait := notBefore.Sub(now())
	if wait <= 0 {
		return nil
	}
	pause()
	defer resume()
	return sleep(ctx, wait)
}

func notBeforeOf(rec *kgo.Record) (time.Time, bool) {
	for _, h := range rec.Headers {
		if h.Key != HeaderNotBefore {
			continue
		}
		ms, err := strconv.ParseInt(string(h.Value), 10, 64)
		if err != nil {
			slog.Default().Warn("ignoring malformed not-before header",
				"topic", rec.Topic, "partition", rec.Partition, "offset", rec.Offset, "value", string(h.Value))
			return time.Time{}, false
		}
		return time.UnixMilli(ms), true
	}
	return time.Time{}, false
}

// SleepContext sleeps for d or until ctx is done, whichever comes first.
func SleepContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
