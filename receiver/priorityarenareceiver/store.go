// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package priorityarenareceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/priorityarenareceiver"

// The store queues admitted requests in the arena, one entry per request, in
// two FIFOs: checkpoints (HP) and the rest (LP). Each class packs its requests back to back into
// its own chain of blocks taken from the shared pool: a request continues in the class's open
// block and spills into new blocks as needed, so the only unused space is the end of each
// class's open block. Requests of one class are placed one at a time, in arrival order (intake).
// Admission is decided per request on exact block counts:
//
//   - LP is admitted while the blocks in use, of either class, plus the blocks it adds stay
//     within the LP limit. It is fixed (lp_percentage), or moved with the checkpoint/LP span
//     size ratio (adapt.go).
//   - HP is admitted if there are enough free blocks; otherwise the newest queued LP is evicted
//     until there are. HP is refused only when no LP is left to evict.
//
// A block is shared by the requests that touch it and goes back to the pool when the last of
// them is gone, so evicting a request frees the blocks only it touches. When queued LP is not
// enough, LP being sent is evicted too: its send is cancelled, its requests are dropped instead
// of requeued, and the checkpoint waits (up to roomWait) for gRPC to hand back the blocks.
// Blocks gRPC still holds after a send are freed when gRPC returns the last view of that send.

import (
	"context"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
)

const noEntry = -1

// The two classes, as indices.
const (
	hpClass = 0
	lpClass = 1
)

func classOf(hp bool) int {
	if hp {
		return hpClass
	}
	return lpClass
}

type entryState uint8

const (
	entryFree entryState = iota
	entryFilling
	entryQueued
	entryInflight
	entryDead // dropped while gRPC still holds views of it
)

type entry struct {
	head    int32 // first block
	off     int32 // where the request starts in it
	last    int32 // last block
	nblocks int32 // blocks the request touches
	size    int32
	spans   int32
	hp      bool
	state   entryState
	prev    int32
	next    int32
	queued  int64 // nanoseconds since the store started, when first queued
}

type fifo struct {
	head, tail int32
	entries    int32
	blocks     int32 // blocks the entries touch; a block shared by two entries counts twice
	spans      int64
}

// stream is where a class appends: its open block and how much of it is used. tail is noBlock
// when the class has no open block.
type stream struct {
	tail, off int32
}

// entryChunkBits sizes the chunks the entry table grows by. Chunks never move once allocated, so
// an entry's address is stable for the code that reads it without the lock.
const entryChunkBits = 12

type entryChunk struct {
	e    [1 << entryChunkBits]entry
	lent [1 << entryChunkBits]atomic.Int32 // per entry: sends whose views gRPC still holds
}

type store struct {
	mu         sync.Mutex
	intake     [2]sync.Mutex // per class: held while a request is placed, copied and queued
	a          *arena
	chunks     []*entryChunk // the entry table; nil until a chunk's first entry is needed
	maxEntries int32
	nextID     int32   // entries handed out so far, including freed ones
	slots      []int32 // freed entry slots
	hp, lp     fifo
	streams    [2]stream
	classBlk   [2]int32     // blocks each class holds (filling, queued, in flight, dead, open)
	lpLimit    atomic.Int32 // blocks in use, of either class, up to which LP is admitted
	dead       int32        // entries waiting for gRPC to hand back their views
	start      time.Time

	flights     []*flight  // sends holding LP, oldest first
	lpFlightBlk int32      // LP blocks in flights not yet evicted
	room        *sync.Cond // broadcast when blocks are freed or a flight settles
	roomWait    time.Duration

	wake chan struct{}

	// read without the lock by the pre-decode check and the metrics line
	used        atomic.Int32
	lpUsedA     atomic.Int32 // classBlk[lpClass]
	lpQueuedBlk atomic.Int32
	lpFlightA   atomic.Int32 // lpFlightBlk
	usedMax     atomic.Int32
	hpPause     atomic.Int64 // forward mode: no sends until this time (ns since start)
	lpPause     atomic.Int64 // forward mode: no LP sends until this time

	c counters
}

type counters struct {
	hpAdmitted, lpAdmitted         atomic.Int64 // spans
	hpRefused, lpRefused           atomic.Int64 // spans refused after reading the request
	hpRefusedReq, lpRefusedReq     atomic.Int64 // requests refused before reading them
	hpByEviction                   atomic.Int64 // spans admitted by evicting LP
	lpEvicted, lpEvictedReq        atomic.Int64
	hpSent, lpSent                 atomic.Int64
	hpRequeued, lpRequeued         atomic.Int64
	hpFailed, lpFailed             atomic.Int64 // dropped after a permanent downstream error
	malformed                      atomic.Int64 // requests
	sends, sendErrors              atomic.Int64 // forward RPCs / pipeline batches
	hpQueuedSpans, lpQueuedSpans   atomic.Int64
	hpQueuedBlocks, lpQueuedBlocks atomic.Int64
	hpAdmittedBlk, lpAdmittedBlk   atomic.Int64 // blocks admitted requests added to the arena
	hpAdmittedB, lpAdmittedB       atomic.Int64 // bytes of admitted requests
}

// newStore makes a store whose LP limit is lpLimitPct percent of the arena.
func newStore(a *arena, lpLimitPct float64) *store {
	n := a.nblocks
	// Packed requests share blocks, so the table allows one request per KiB of arena: smaller
	// requests than that, on average, run out of entries before the arena runs out of blocks.
	maxEntries := int32(min(int64(n)*int64(max(1, a.blockSize>>10)), math.MaxInt32>>1))
	s := &store{
		a: a, maxEntries: maxEntries, chunks: make([]*entryChunk, (maxEntries>>entryChunkBits)+1),
		start: time.Now(), wake: make(chan struct{}, 1),
	}
	s.lpLimit.Store(int32(float64(n) * lpLimitPct / 100))
	s.hp = fifo{head: noEntry, tail: noEntry}
	s.lp = fifo{head: noEntry, tail: noEntry}
	s.streams = [2]stream{{tail: noBlock}, {tail: noBlock}}
	s.room = sync.NewCond(&s.mu)
	s.roomWait = 500 * time.Millisecond
	return s
}

// flight is a send that holds LP. A checkpoint short of room can evict it: the send is
// cancelled and its LP dropped when it returns, unless it was delivered meanwhile.
type flight struct {
	lpBlocks int32 // blocks its LP touches: about what dropping it frees
	cancel   context.CancelFunc
	evicted  bool
}

func (s *store) now() int64 { return int64(time.Since(s.start)) }

func (s *store) ent(id int32) *entry {
	return &s.chunks[id>>entryChunkBits].e[id&(1<<entryChunkBits-1)]
}

func (s *store) lentOf(id int32) *atomic.Int32 {
	return &s.chunks[id>>entryChunkBits].lent[id&(1<<entryChunkBits-1)]
}

// newSlot hands out a free entry, or reports that the table is full. Caller holds the lock.
func (s *store) newSlot() (int32, bool) {
	if n := len(s.slots); n > 0 {
		id := s.slots[n-1]
		s.slots = s.slots[:n-1]
		return id, true
	}
	if s.nextID == s.maxEntries {
		return noEntry, false
	}
	id := s.nextID
	s.nextID++
	if c := id >> entryChunkBits; s.chunks[c] == nil {
		s.chunks[c] = new(entryChunk)
	}
	return id, true
}

func (s *store) notify() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// refuseLPEarly and refuseHPEarly are the pre-decode checks, from the gauges alone.
func (s *store) refuseLPEarly() bool {
	return s.used.Load() >= s.lpLimit.Load()
}

func (s *store) refuseHPEarly() bool {
	return s.used.Load() >= s.a.nblocks && s.lpQueuedBlk.Load() == 0 && s.lpFlightA.Load() == 0
}

// placement says how many new blocks a size-byte request of class c needs, given the room left
// in the class's open block (avail). An open block no request touches any more is reused from its
// start. Caller holds the lock.
func (s *store) placement(c, size int) (need, avail int32) {
	st := &s.streams[c]
	if st.tail != noBlock {
		if s.a.ref[st.tail] == 1 { // only the class's hold: nothing in it is live
			st.off = 0
		}
		avail = int32(s.a.blockSize) - st.off
	}
	if int(avail) >= size {
		return 0, avail
	}
	bs := s.a.blockSize
	return int32((size - int(avail) + bs - 1) / bs), avail
}

// place appends a size-byte request to class c's chain, taking need new blocks, and returns where
// it starts, its last block and how many blocks it touches. Caller holds the lock and has checked
// that need blocks are free.
func (s *store) place(c, size int, need, avail int32) (head, off, last, nb int32) {
	st := &s.streams[c]
	fresh := int32(noBlock)
	if need > 0 {
		fresh = s.a.alloc(need)
		s.classBlk[c] += need
		if st.tail != noBlock {
			s.a.next[st.tail] = fresh
		}
	}
	if avail > 0 {
		head, off, nb = st.tail, st.off, need+1
	} else {
		head, off, nb = fresh, 0, need
	}
	last = head
	for i := int32(0); ; i++ {
		s.a.ref[last]++
		if i == nb-1 {
			break
		}
		last = s.a.next[last]
	}
	bs := int32(s.a.blockSize)
	if need == 0 {
		st.off += int32(size)
	} else {
		if st.tail != noBlock {
			s.unhold(c, st.tail)
		}
		st.tail = last
		s.a.ref[last]++ // the class's hold on its open block
		st.off = int32(size) - avail - (need-1)*bs
	}
	if st.off == bs { // full: the next request starts a new block
		s.unhold(c, st.tail)
		st.tail, st.off = noBlock, 0
	}
	return head, off, last, nb
}

// unhold drops class c's hold on blk, freeing it if nothing else references it.
func (s *store) unhold(c int, blk int32) {
	if s.a.ref[blk]--; s.a.ref[blk] == 0 {
		s.a.releaseOne(blk)
		s.classBlk[c]--
	} else if s.a.ref[blk] < 0 {
		broken("block %d has %d references", blk, s.a.ref[blk])
	}
}

// reserve admits a request of size bytes and spans spans, or says why not. On admission it
// returns an entry in the filling state, placed at the end of its class's chain. The caller holds
// the class's intake lock until it has written and committed the entry, so requests of one class
// are placed one at a time and queued in the order of their place in the chain.
func (s *store) reserve(hp bool, size, spans int) (id int32, code codes.Code, msg string) {
	if size <= 0 || spans <= 0 {
		broken("reserve of %d bytes holding %d spans", size, spans)
	}
	if s.a.blocksFor(size) > s.a.nblocks || size > math.MaxInt32 || spans > math.MaxInt32 { // entries record both as int32
		s.refused(hp, spans)
		return noEntry, codes.ResourceExhausted, fmt.Sprintf("request of %d bytes (%d spans) does not fit the arena", size, spans)
	}
	c := classOf(hp)
	s.mu.Lock()
	defer s.mu.Unlock()
	need, avail := s.placement(c, size)
	used := s.a.nblocks - s.a.free
	if !hp {
		if used+need > s.lpLimit.Load() {
			s.refused(false, spans)
			return noEntry, codes.ResourceExhausted, "priorityarena: LP limit reached"
		}
	} else if s.a.free < need {
		if s.a.free+s.classBlk[lpClass] < need { // evicting all LP would not make room: keep it
			s.refused(true, spans)
			return noEntry, codes.Unavailable, "priorityarena: full of checkpoints"
		}
		if !s.evictFor(need) {
			s.refused(true, spans)
			return noEntry, codes.Unavailable, "priorityarena: full of checkpoints"
		}
		s.c.hpByEviction.Add(int64(spans))
		if need, avail = s.placement(c, size); s.a.free < need { // the wait released the lock
			s.refused(true, spans)
			return noEntry, codes.Unavailable, "priorityarena: full of checkpoints"
		}
	}
	id, ok := s.newSlot()
	for !ok && hp && s.lp.tail != noEntry { // a checkpoint takes an entry from LP too
		s.evictNewestLP()
		id, ok = s.newSlot()
	}
	if !ok {
		s.refused(hp, spans)
		if !hp {
			return noEntry, codes.ResourceExhausted, "priorityarena: too many requests queued"
		}
		return noEntry, codes.Unavailable, "priorityarena: too many requests queued"
	}
	head, off, last, nb := s.place(c, size, need, avail)
	*s.ent(id) = entry{head: head, off: off, last: last, nblocks: nb, size: int32(size), spans: int32(spans),
		hp: hp, state: entryFilling, prev: noEntry, next: noEntry}
	if hp {
		s.c.hpAdmittedBlk.Add(int64(need))
	} else {
		s.c.lpAdmittedBlk.Add(int64(need))
	}
	s.setUsed()
	return id, codes.OK, ""
}

func (s *store) refused(hp bool, spans int) {
	if hp {
		s.c.hpRefused.Add(int64(spans))
	} else {
		s.c.lpRefused.Add(int64(spans))
	}
}

// write copies a reserved request's bytes into its place in the arena. Only the intake holding
// the entry touches its range, so the store's lock is not needed.
func (s *store) write(id int32, src [][]byte) {
	e := s.ent(id)
	if e.state != entryFilling {
		broken("entry %d written in state %d", id, e.state)
	}
	s.a.fill(e.head, e.off, src)
}

// commit queues a written entry.
func (s *store) commit(id int32) {
	s.mu.Lock()
	e := s.ent(id)
	if e.state != entryFilling {
		broken("entry %d committed in state %d", id, e.state)
	}
	e.state, e.queued = entryQueued, s.now()
	if e.hp {
		s.pushBack(&s.hp, id)
		s.c.hpAdmitted.Add(int64(e.spans))
		s.c.hpAdmittedB.Add(int64(e.size))
	} else {
		s.pushBack(&s.lp, id)
		s.c.lpAdmitted.Add(int64(e.spans))
		s.c.lpAdmittedB.Add(int64(e.size))
	}
	s.mu.Unlock()
	s.notify()
}

// evictFor evicts LP, newest first, until need blocks are free: queued LP, then LP in flight,
// whose blocks come back once its cancelled send returns. Blocks shared with live requests stay,
// so it checks what was actually freed and evicts more if needed, until roomWait has passed.
// Caller holds the lock; the waits release it.
func (s *store) evictFor(need int32) bool {
	deadline := time.Now().Add(s.roomWait)
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		for s.a.free < need && s.lp.tail != noEntry {
			s.evictNewestLP()
		}
		if s.a.free >= need {
			s.setUsed()
			return true
		}
		pending := int32(0) // blocks still to come back from flights already evicted
		for _, f := range s.flights {
			if f.evicted {
				pending += f.lpBlocks
			}
		}
		var cancels []context.CancelFunc
		for i := len(s.flights) - 1; i >= 0 && s.a.free+pending < need; i-- {
			f := s.flights[i]
			if f.evicted {
				continue
			}
			f.evicted = true
			s.lpFlightBlk -= f.lpBlocks
			pending += f.lpBlocks
			if f.cancel != nil {
				cancels = append(cancels, f.cancel)
			}
		}
		s.setUsed()
		if (pending == 0 && s.dead == 0) || s.roomWait <= 0 || !time.Now().Before(deadline) {
			return s.a.free >= need
		}
		if len(cancels) > 0 {
			s.mu.Unlock() // cancelling may run gRPC callbacks that return views
			for _, c := range cancels {
				c()
			}
			s.mu.Lock()
		}
		if timer == nil {
			timer = time.AfterFunc(time.Until(deadline), func() { s.mu.Lock(); s.room.Broadcast(); s.mu.Unlock() })
		}
		if s.a.free < need {
			s.room.Wait()
		}
	}
}

// evictNewestLP drops the newest queued LP entry. Caller holds the lock.
func (s *store) evictNewestLP() {
	id := s.lp.tail
	s.unlink(&s.lp, id)
	s.c.lpEvicted.Add(int64(s.ent(id).spans))
	s.c.lpEvictedReq.Add(1)
	s.drop(id)
}

// drop frees an entry that is out of the queues, or leaves it to gRPC handing back the last view
// of it. Caller holds the lock.
func (s *store) drop(id int32) {
	if s.lentOf(id).Load() > 0 {
		s.ent(id).state = entryDead
		s.dead++
		return
	}
	s.free(id)
}

// free releases an entry's references on its blocks; blocks nothing else references go back to
// the pool. Caller holds the lock.
func (s *store) free(id int32) {
	e := s.ent(id)
	switch e.state {
	case entryFree:
		broken("entry %d freed twice", id)
	case entryDead:
		s.dead--
	}
	c := classOf(e.hp)
	blk := e.head
	for i := int32(0); i < e.nblocks; i++ {
		next := s.a.next[blk] // read before the block may go back to the free list
		switch s.a.ref[blk]--; {
		case s.a.ref[blk] == 0:
			s.a.releaseOne(blk)
			s.classBlk[c]--
		case s.a.ref[blk] == 1 && blk == s.streams[c].tail: // only the class's hold is left
			s.unhold(c, blk)
			s.streams[c] = stream{tail: noBlock}
		case s.a.ref[blk] < 0:
			broken("block %d of entry %d has %d references", blk, id, s.a.ref[blk])
		}
		blk = next
	}
	if s.classBlk[c] < 0 || s.dead < 0 {
		broken("class %d holds %d blocks, %d dead entries", c, s.classBlk[c], s.dead)
	}
	*e = entry{prev: noEntry, next: noEntry}
	s.slots = append(s.slots, id)
	s.setUsed()
	s.room.Broadcast()
}

func (s *store) setUsed() {
	used := s.a.nblocks - s.a.free
	s.used.Store(used)
	s.lpUsedA.Store(s.classBlk[lpClass])
	if used > s.usedMax.Load() {
		s.usedMax.Store(used)
	}
	s.lpQueuedBlk.Store(s.lp.blocks)
	s.lpFlightA.Store(s.lpFlightBlk)
	s.c.hpQueuedSpans.Store(s.hp.spans)
	s.c.lpQueuedSpans.Store(s.lp.spans)
	s.c.hpQueuedBlocks.Store(int64(s.hp.blocks))
	s.c.lpQueuedBlocks.Store(int64(s.lp.blocks))
}

func (s *store) pushBack(f *fifo, id int32) {
	e := s.ent(id)
	e.prev, e.next = f.tail, noEntry
	if f.tail != noEntry {
		s.ent(f.tail).next = id
	} else {
		f.head = id
	}
	f.tail = id
	s.counted(f, id, 1)
}

func (s *store) pushFront(f *fifo, id int32) {
	e := s.ent(id)
	e.prev, e.next = noEntry, f.head
	if f.head != noEntry {
		s.ent(f.head).prev = id
	} else {
		f.tail = id
	}
	f.head = id
	s.counted(f, id, 1)
}

func (s *store) unlink(f *fifo, id int32) {
	e := s.ent(id)
	if e.prev != noEntry {
		s.ent(e.prev).next = e.next
	} else {
		f.head = e.next
	}
	if e.next != noEntry {
		s.ent(e.next).prev = e.prev
	} else {
		f.tail = e.prev
	}
	e.prev, e.next = noEntry, noEntry
	s.counted(f, id, -1)
}

func (s *store) counted(f *fifo, id int32, sign int32) {
	e := s.ent(id)
	f.entries += sign
	f.blocks += sign * e.nblocks
	f.spans += int64(sign) * int64(e.spans)
	if f.entries < 0 || f.blocks < 0 || f.spans < 0 {
		broken("queue totals %d entries, %d blocks, %d spans", f.entries, f.blocks, f.spans)
	}
	s.setUsed()
}

// batch is a set of entries taken for one send.
type batch struct {
	ids   []int32
	hp    bool // forward mode: the class of every entry; pipeline mode: it holds some HP
	spans int
	size  int
	f     *flight // when the batch holds LP
}

type takeLimits struct {
	maxSpans int
	maxBytes int
	linger   time.Duration
	mixed    bool // pipeline mode: HP first, then LP, in one batch
}

// take fills b with queued entries, HP first. It returns false and how long to wait when
// nothing is ready: the queues are empty, sends are paused, or the oldest entry is younger
// than linger and the queue is below the batch limits.
func (s *store) take(b *batch, lim takeLimits) (bool, time.Duration) {
	b.ids, b.spans, b.size, b.f = b.ids[:0], 0, 0, nil
	s.mu.Lock()
	defer s.mu.Unlock()
	defer s.fly(b)
	now := s.now()
	const idle = time.Second
	if p := s.hpPause.Load(); now < p {
		return false, time.Duration(p - now)
	}
	if lim.mixed {
		if s.hp.head == noEntry && s.lp.head == noEntry {
			return false, idle
		}
		if wait := s.lingerWait(now, lim, s.hp.spans+s.lp.spans, s.oldest()); wait > 0 {
			return false, wait
		}
		b.hp = s.hp.head != noEntry
		s.fill(b, &s.hp, lim)
		s.fill(b, &s.lp, lim)
		return true, 0
	}
	if s.hp.head != noEntry { // LP is never sent while a checkpoint waits
		if wait := s.lingerWait(now, lim, s.hp.spans, s.ent(s.hp.head).queued); wait > 0 {
			return false, wait
		}
		b.hp = true
		s.fill(b, &s.hp, lim)
		return true, 0
	}
	if s.lp.head == noEntry {
		return false, idle
	}
	if p := s.lpPause.Load(); now < p {
		return false, time.Duration(p - now)
	}
	if wait := s.lingerWait(now, lim, s.lp.spans, s.ent(s.lp.head).queued); wait > 0 {
		return false, wait
	}
	b.hp = false
	s.fill(b, &s.lp, lim)
	return true, 0
}

// fly records a taken batch's LP as in flight, with the number of distinct blocks it touches
// (consecutive requests share a block). Caller holds the lock.
func (s *store) fly(b *batch) {
	n, prevLast := int32(0), int32(noBlock)
	for _, id := range b.ids {
		e := s.ent(id)
		if e.hp {
			continue
		}
		n += e.nblocks
		if e.head == prevLast {
			n--
		}
		prevLast = e.last
	}
	if n == 0 {
		return
	}
	b.f = &flight{lpBlocks: n}
	s.flights = append(s.flights, b.f)
	s.lpFlightBlk += n
	s.setUsed()
}

// arm gives a batch's flight the cancel of its send; if the flight was evicted already, the
// send is cancelled at once.
func (s *store) arm(b *batch, cancel context.CancelFunc) {
	if b.f == nil {
		return
	}
	s.mu.Lock()
	evicted := b.f.evicted
	b.f.cancel = cancel
	s.mu.Unlock()
	if evicted {
		cancel()
	}
}

func (s *store) oldest() int64 {
	switch {
	case s.hp.head == noEntry:
		return s.ent(s.lp.head).queued
	case s.lp.head == noEntry:
		return s.ent(s.hp.head).queued
	default:
		return min(s.ent(s.hp.head).queued, s.ent(s.lp.head).queued)
	}
}

func (s *store) lingerWait(now int64, lim takeLimits, spans int64, oldest int64) time.Duration {
	if lim.linger <= 0 || spans >= int64(lim.maxSpans) {
		return 0
	}
	return lim.linger - time.Duration(now-oldest)
}

// fill moves entries from the front of f into b while the batch stays within the limits; the
// first entry always goes in.
func (s *store) fill(b *batch, f *fifo, lim takeLimits) {
	for f.head != noEntry {
		e := s.ent(f.head)
		if len(b.ids) > 0 && (b.spans+int(e.spans) > lim.maxSpans || b.size+int(e.size) > lim.maxBytes) {
			return
		}
		id := f.head
		s.unlink(f, id)
		e.state = entryInflight
		b.ids = append(b.ids, id)
		b.spans += int(e.spans)
		b.size += int(e.size)
	}
}

type outcome int

const (
	sent    outcome = iota // delivered: free the entries
	requeue                // not delivered, try again: back to the front of their queues
	failed                 // not delivered, never will be: drop
)

// finish settles a batch taken by take.
func (s *store) finish(b *batch, o outcome) {
	s.mu.Lock()
	evicted := false
	if f := b.f; f != nil {
		for i, g := range s.flights {
			if g == f {
				s.flights = append(s.flights[:i], s.flights[i+1:]...)
				break
			}
		}
		if !f.evicted {
			if s.lpFlightBlk -= f.lpBlocks; s.lpFlightBlk < 0 {
				broken("%d LP blocks in flight", s.lpFlightBlk)
			}
		}
		evicted, b.f = f.evicted, nil
		s.setUsed()
		s.room.Broadcast() // a checkpoint may be waiting for this flight
	}
	for i := len(b.ids) - 1; i >= 0; i-- { // backwards, so a requeued batch keeps its order
		id := b.ids[i]
		e := s.ent(id)
		if e.state != entryInflight {
			broken("entry %d settled in state %d", id, e.state)
		}
		if evicted && !e.hp && o != sent { // evicted for a checkpoint while in flight
			s.c.lpEvicted.Add(int64(e.spans))
			s.c.lpEvictedReq.Add(1)
			s.drop(id)
			continue
		}
		switch o {
		case requeue:
			e.state = entryQueued
			if e.hp {
				s.pushFront(&s.hp, id)
				s.c.hpRequeued.Add(int64(e.spans))
			} else {
				s.pushFront(&s.lp, id)
				s.c.lpRequeued.Add(int64(e.spans))
			}
			continue
		case sent:
			if e.hp {
				s.c.hpSent.Add(int64(e.spans))
			} else {
				s.c.lpSent.Add(int64(e.spans))
			}
		case failed:
			if e.hp {
				s.c.hpFailed.Add(int64(e.spans))
			} else {
				s.c.lpFailed.Add(int64(e.spans))
			}
		}
		s.drop(id)
	}
	s.mu.Unlock()
	if o == requeue {
		s.notify()
	}
}

// views appends the batch's bytes, in order, to out as views of the arena: one per run of
// adjacent memory, so consecutive requests packed into one block share a view. Each view's
// capacity runs pieceSlack past its end (see pieceSlack). The entries are in flight, so nothing
// else touches their ranges.
func (s *store) views(b *batch, out [][]byte) [][]byte {
	runStart, runEnd := -1, -1
	for _, id := range b.ids {
		e := s.ent(id)
		s.a.eachPiece(e.head, e.off, int(e.size), func(start, n int) {
			if start == runEnd {
				runEnd = start + n
				out[len(out)-1] = s.a.view(runStart, runEnd)
				return
			}
			runStart, runEnd = start, start+n
			out = append(out, s.a.view(runStart, runEnd))
		})
	}
	return out
}

// lendPool takes back the views of one send. When gRPC has returned all of them, the entries are
// no longer lent by this send, and dead ones are freed.
type lendPool struct {
	s    *store
	ids  []int32
	left atomic.Int32
}

// Get is never called: gRPC asks a pool for buffers only when it allocates them itself.
func (p *lendPool) Get(n int) *[]byte {
	b := make([]byte, n)
	return &b
}

func (p *lendPool) Put(*[]byte) {
	n := p.left.Add(-1)
	if n < 0 {
		broken("more views returned than lent")
	}
	if n == 0 {
		p.s.returned(p.ids)
	}
}

// returned ends one send's hold on its entries.
func (s *store) returned(ids []int32) {
	var gone []int32
	for _, id := range ids {
		n := s.lentOf(id).Add(-1)
		if n < 0 {
			broken("entry %d returned more often than lent", id)
		}
		if n == 0 {
			gone = append(gone, id)
		}
	}
	if len(gone) == 0 {
		return
	}
	s.mu.Lock()
	for _, id := range gone {
		if s.ent(id).state == entryDead && s.lentOf(id).Load() == 0 {
			s.free(id)
		}
	}
	s.mu.Unlock()
}

// lend returns the batch's bytes as gRPC buffers over the arena, without copying. The entries
// count as lent until gRPC has handed every view back.
func (s *store) lend(b *batch) mem.BufferSlice {
	views := s.views(b, nil)
	p := &lendPool{s: s, ids: append([]int32(nil), b.ids...)}
	p.left.Store(int32(len(views)))
	for _, id := range b.ids {
		if s.ent(id).state != entryInflight {
			broken("entry %d lent in state %d", id, s.ent(id).state)
		}
		s.lentOf(id).Add(1)
	}
	out := make(mem.BufferSlice, len(views))
	for i := range views {
		out[i] = mem.NewBuffer(&views[i], p)
	}
	return out
}

// check verifies the accounting: every block is free or referenced exactly by the entries that
// touch it and its class's hold, each class holds exactly its blocks, and the queues' totals
// match their entries. Tests call it; it takes the lock.
func (s *store) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	a := s.a
	onFree := make([]bool, a.nblocks)
	nfree := int32(0)
	for blk := a.freeHead; blk != noBlock; blk = a.next[blk] {
		if onFree[blk] || a.ref[blk] != -1 {
			return fmt.Errorf("block %d on the free list twice or with %d references", blk, a.ref[blk])
		}
		onFree[blk] = true
		nfree++
	}
	if nfree != a.free {
		return fmt.Errorf("free list holds %d blocks, counter says %d", nfree, a.free)
	}
	refs := make([]int32, a.nblocks)
	class := make([]int8, a.nblocks)
	for i := range class {
		class[i] = -1
	}
	mark := func(blk int32, c int) error {
		if blk < 0 || blk >= a.nblocks || onFree[blk] {
			return fmt.Errorf("block %d is free or out of range", blk)
		}
		if class[blk] != -1 && int(class[blk]) != c {
			return fmt.Errorf("block %d is in both classes", blk)
		}
		class[blk] = int8(c)
		refs[blk]++
		return nil
	}
	live, dead := int32(0), int32(0)
	for id := int32(0); id < s.nextID; id++ {
		e := s.ent(id)
		if e.state == entryFree {
			continue
		}
		live++
		if e.state == entryDead {
			dead++
		}
		c, blk, n, bytes := classOf(e.hp), e.head, int32(0), 0
		if e.off < 0 || int(e.off) >= a.blockSize {
			return fmt.Errorf("entry %d starts at offset %d", id, e.off)
		}
		for left := int(e.size); ; {
			if err := mark(blk, c); err != nil {
				return fmt.Errorf("entry %d: %w", id, err)
			}
			n++
			lo := 0
			if blk == e.head && n == 1 {
				lo = int(e.off)
			}
			k := min(a.blockSize-lo, left)
			bytes += k
			if left -= k; left == 0 {
				break
			}
			blk = a.next[blk]
		}
		if n != e.nblocks || blk != e.last || bytes != int(e.size) {
			return fmt.Errorf("entry %d: %d blocks to %d holding %d bytes, recorded %d to %d, %d bytes",
				id, n, blk, bytes, e.nblocks, e.last, e.size)
		}
	}
	for c, st := range s.streams {
		if st.tail == noBlock {
			if st.off != 0 {
				return fmt.Errorf("class %d has no open block but offset %d", c, st.off)
			}
			continue
		}
		if st.off <= 0 || st.off >= int32(a.blockSize) || a.ref[st.tail] < 2 { // its hold and a request
			return fmt.Errorf("class %d open block %d at offset %d", c, st.tail, st.off)
		}
		if err := mark(st.tail, c); err != nil {
			return fmt.Errorf("class %d open block: %w", c, err)
		}
	}
	var held [2]int32
	for blk := int32(0); blk < a.nblocks; blk++ {
		if onFree[blk] {
			continue
		}
		if refs[blk] == 0 || refs[blk] != a.ref[blk] {
			return fmt.Errorf("block %d: %d references counted, %d recorded", blk, refs[blk], a.ref[blk])
		}
		held[class[blk]]++
	}
	if held != s.classBlk {
		return fmt.Errorf("classes hold %v blocks, counters say %v", held, s.classBlk)
	}
	if dead != s.dead {
		return fmt.Errorf("%d dead entries, counter says %d", dead, s.dead)
	}
	if live+int32(len(s.slots)) != s.nextID {
		return fmt.Errorf("%d live entries and %d free slots, %d handed out", live, len(s.slots), s.nextID)
	}
	flying := int32(0)
	for _, f := range s.flights {
		if !f.evicted {
			flying += f.lpBlocks
		}
	}
	if flying != s.lpFlightBlk {
		return fmt.Errorf("flights hold %d LP blocks, counter says %d", flying, s.lpFlightBlk)
	}
	for _, q := range []struct {
		name string
		f    *fifo
		hp   bool
	}{{"hp", &s.hp, true}, {"lp", &s.lp, false}} {
		var n, blocks int32
		var spans int64
		prev := int32(noEntry)
		for id := q.f.head; id != noEntry; id = s.ent(id).next {
			e := s.ent(id)
			if e.state != entryQueued || e.hp != q.hp || e.prev != prev {
				return fmt.Errorf("%s queue: entry %d state %d hp %v prev %d (want %d)", q.name, id, e.state, e.hp, e.prev, prev)
			}
			prev = id
			n++
			blocks += e.nblocks
			spans += int64(e.spans)
		}
		if prev != q.f.tail || n != q.f.entries || blocks != q.f.blocks || spans != q.f.spans {
			return fmt.Errorf("%s queue totals: %d entries %d blocks %d spans, recorded %d %d %d",
				q.name, n, blocks, spans, q.f.entries, q.f.blocks, q.f.spans)
		}
	}
	return nil
}
