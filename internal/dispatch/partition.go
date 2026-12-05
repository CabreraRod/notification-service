package dispatch

import (
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// watermark decides which offset of one partition may be committed while
// several of its records are handled at once.
//
// Records are admitted in offset order and may finish in any order. The
// committed offset must never pass a record that has not finished, or a
// restart would skip it. So a finished record only moves the mark once every
// record admitted before it has finished too: the mark is the end of the
// contiguous finished prefix.
type watermark struct {
	mu       sync.Mutex
	pending  []int64               // admitted offsets not yet below the mark, in order
	finished map[int64]*kgo.Record // finished records among pending
}

// admit registers rec's offset. Offsets must be admitted in increasing order.
func (w *watermark) admit(offset int64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.pending = append(w.pending, offset)
}

// finish records that rec is done. If that extends the contiguous finished
// prefix, mark is called with the last record of the prefix. mark runs under
// the lock, so marks reach the client in increasing offset order.
func (w *watermark) finish(rec *kgo.Record, mark func(*kgo.Record)) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.finished == nil {
		w.finished = map[int64]*kgo.Record{}
	}
	w.finished[rec.Offset] = rec

	var last *kgo.Record
	for len(w.pending) > 0 {
		done, ok := w.finished[w.pending[0]]
		if !ok {
			break
		}
		delete(w.finished, w.pending[0])
		w.pending = w.pending[1:]
		last = done
	}
	if last != nil {
		mark(last)
	}
}

// pauser pauses fetching for one partition while at least one reason to
// pause holds. Two things pause a partition independently: a retry record
// waiting for its not-before time, and a full buffer. Counting them means
// one ending (say, the wait) does not resume fetching while the other (the
// full buffer) still holds.
type pauser struct {
	mu     sync.Mutex
	n      int
	pause  func()
	resume func()
}

func (p *pauser) acquire() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n++
	if p.n == 1 {
		p.pause()
	}
}

func (p *pauser) release() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n--
	if p.n == 0 {
		p.resume()
	}
}
