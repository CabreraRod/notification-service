package dispatch

import (
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

func TestWatermark_MarksOnlyContiguousPrefix(t *testing.T) {
	var marked []int64
	mark := func(rec *kgo.Record) { marked = append(marked, rec.Offset) }
	rec := func(off int64) *kgo.Record { return &kgo.Record{Offset: off} }

	var w watermark
	for _, off := range []int64{10, 11, 12, 14} { // 13 is a gap (compacted away)
		w.admit(off)
	}

	w.finish(rec(12), mark)
	w.finish(rec(14), mark)
	if len(marked) != 0 {
		t.Fatalf("marked %v while offset 10 is unfinished", marked)
	}
	w.finish(rec(10), mark)
	if len(marked) != 1 || marked[0] != 10 {
		t.Fatalf("marked %v, want [10] (11 is still unfinished)", marked)
	}
	w.finish(rec(11), mark)
	if len(marked) != 2 || marked[1] != 14 {
		t.Fatalf("marked %v, want the watermark to jump to 14", marked)
	}
}

func TestPauser_CountsOverlappingPauses(t *testing.T) {
	var pauses, resumes int
	p := pauser{pause: func() { pauses++ }, resume: func() { resumes++ }}

	p.acquire() // a not-before wait
	p.acquire() // the buffer filled up
	p.release() // the wait ended: the buffer is still full, stay paused
	if pauses != 1 || resumes != 0 {
		t.Fatalf("pauses=%d resumes=%d, want 1 and 0", pauses, resumes)
	}
	p.release()
	if resumes != 1 {
		t.Fatalf("resumes=%d after the last release, want 1", resumes)
	}
	p.acquire()
	if pauses != 2 {
		t.Fatalf("pauses=%d after pausing again, want 2", pauses)
	}
}

func TestPartitionWorker_PausesWhenBufferFillsAndResumesWhenDrained(t *testing.T) {
	var pauses, resumes int
	w := &partitionWorker{
		ready:  make(chan struct{}, 1),
		pauser: &pauser{pause: func() { pauses++ }, resume: func() { resumes++ }},
	}
	batch := func(n int) []*kgo.Record {
		recs := make([]*kgo.Record, n)
		for i := range recs {
			recs[i] = &kgo.Record{}
		}
		return recs
	}

	w.push(batch(maxBufferedRecords - 1))
	if pauses != 0 {
		t.Fatal("paused before the buffer was full")
	}
	w.push(batch(10)) // never blocks, even past the limit
	if pauses != 1 {
		t.Fatalf("pauses=%d once the buffer is full, want 1", pauses)
	}
	for range maxBufferedRecords + 9 - maxBufferedRecords/2 {
		w.next(t.Context())
	}
	if resumes != 1 {
		t.Fatalf("resumes=%d after draining to half, want 1", resumes)
	}

	w.push(batch(maxBufferedRecords))
	w.close() // revoked while paused: the pause must not outlive the worker
	if pauses != 2 || resumes != 2 {
		t.Fatalf("pauses=%d resumes=%d after close, want 2 and 2", pauses, resumes)
	}
	w.push(batch(maxBufferedRecords)) // a fetch that raced the revoke
	if pauses != 2 {
		t.Fatal("a closed worker paused its partition again")
	}
}
