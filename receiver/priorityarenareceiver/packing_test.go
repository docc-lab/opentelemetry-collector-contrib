// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package priorityarenareceiver

import (
	"bytes"
	"math/rand"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/mem"
)

// payload is n bytes that identify their request.
func payload(seed, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(seed*31 + i)
	}
	return b
}

// bytesOf is what the arena holds for entry id.
func bytesOf(s *store, id int32) []byte {
	var out []byte
	for _, v := range s.views(&batch{ids: []int32{id}}, nil) {
		out = append(out, v...)
	}
	return out
}

func TestPackingSharesBlocks(t *testing.T) {
	s := testStore(t, 8, 100)
	var ids []int32
	for i := 0; i < 10; i++ {
		id, code := putBytes(t, s, false, payload(i, 1000), 1)
		require.Equal(t, codes.OK, code)
		ids = append(ids, id)
	}
	require.Equal(t, int32(3), s.used.Load(), "10,000 bytes in three 4 KiB blocks, not ten")
	for i, id := range ids {
		require.Equal(t, payload(i, 1000), bytesOf(s, id))
	}
	e4, e5 := s.ent(ids[4]), s.ent(ids[5])
	require.Equal(t, e4.last, e5.head, "the fifth request ends in the block the sixth starts in")

	var b batch
	ok, _ := s.take(&b, anyBatch)
	require.True(t, ok)
	views := s.views(&b, nil)
	require.Len(t, views, 1, "adjacent blocks make one view")
	require.Equal(t, 10000, len(views[0]))
	s.finish(&b, sent)
	require.Equal(t, int32(0), s.used.Load(), "a drained store holds no blocks, open ones included")
	require.NoError(t, s.check())
}

func TestEvictionFreesOnlyItsOwnBlocks(t *testing.T) {
	s := testStore(t, 6, 100)
	a, _ := putBytes(t, s, false, payload(1, 3000), 1)        // block 0
	b, _ := putBytes(t, s, false, payload(2, 6000), 1)        // ends block 0, all of block 1, part of block 2
	c, _ := putBytes(t, s, false, payload(3, 2*testBlock), 1) // ends block 2, block 3, part of block 4
	require.Equal(t, int32(5), s.used.Load())
	_, code := put(t, s, true, 3) // needs 3 blocks with 1 free: evicting c frees block 3 and 4; b keeps 2
	require.Equal(t, codes.OK, code)
	require.Equal(t, []int32{a, b}, queued(s, &s.lp), "only the newest LP request went")
	require.Equal(t, payload(1, 3000), bytesOf(s, a))
	require.Equal(t, payload(2, 6000), bytesOf(s, b))
	require.Equal(t, int64(1), s.c.lpEvicted.Load())
	_ = c
	require.NoError(t, s.check())
}

func TestCheckpointsEvictLPAndRefuseOnlyWhenNoneLeft(t *testing.T) {
	s := testStore(t, 4, 100)
	putBytes(t, s, false, payload(1, 5000), 1)
	putBytes(t, s, false, payload(2, 5000), 1)
	require.Equal(t, int32(3), s.used.Load())
	_, code := put(t, s, true, 4)
	require.Equal(t, codes.OK, code, "both LP requests evicted, every block back")
	require.Empty(t, queued(s, &s.lp))
	_, code = putBytes(t, s, true, payload(3, 100), 1)
	require.Equal(t, codes.Unavailable, code, "full of checkpoints")
	require.NoError(t, s.check())
}

func TestEntryTableFull(t *testing.T) {
	s := testStore(t, 2, 100) // 4 KiB blocks: one entry per KiB, 8 in all
	require.Equal(t, int32(8), s.maxEntries)
	for i := 0; i < 8; i++ {
		_, code := putBytes(t, s, false, payload(i, 100), 1)
		require.Equal(t, codes.OK, code)
	}
	_, code := putBytes(t, s, false, payload(8, 100), 1)
	require.Equal(t, codes.ResourceExhausted, code, "LP refused when the table is full")
	_, code = putBytes(t, s, true, payload(9, 100), 1)
	require.Equal(t, codes.OK, code, "a checkpoint takes an entry from the newest LP")
	require.Len(t, queued(s, &s.lp), 7)
	require.NoError(t, s.check())
}

// Requests of both classes admitted concurrently through the codec are placed whole, in their
// class's order, and decode back to the spans sent.
func TestConcurrentIntake(t *testing.T) {
	s := testStore(t, 512, 100)
	r := rand.New(rand.NewSource(9))
	reqs := map[bool][][]byte{}
	spans := map[bool]int{}
	for i := 0; i < 400; i++ {
		hp := i%3 == 0
		n := r.Intn(40) + 1
		reqs[hp] = append(reqs[hp], request(t, r, hp, n))
		spans[hp] += n
	}
	var wg sync.WaitGroup
	for _, hp := range []bool{true, false} {
		for w := 0; w < 4; w++ {
			wg.Add(1)
			go func(hp bool, w int) {
				defer wg.Done()
				for i := w; i < len(reqs[hp]); i += 4 {
					in := &inbound{s: s, hp: hp, lp: codes.ResourceExhausted}
					in.admit(mem.BufferSlice{mem.SliceBuffer(reqs[hp][i])})
					if in.code != codes.OK {
						t.Errorf("refused: %v %s", in.code, in.msg)
					}
				}
			}(hp, w)
		}
	}
	wg.Wait()
	require.NoError(t, s.check())
	for _, hp := range []bool{true, false} {
		var b batch
		ok, _ := s.take(&b, takeLimits{maxSpans: 1 << 30, maxBytes: 1 << 30})
		require.True(t, ok)
		require.Equal(t, hp, b.hp)
		var all []byte
		for _, v := range s.views(&b, nil) {
			all = append(all, v...)
		}
		td, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(all)
		require.NoError(t, err, "the class's requests concatenate into one valid request")
		require.Equal(t, spans[hp], td.SpanCount())
		s.finish(&b, sent)
	}
	require.Equal(t, int32(0), s.used.Load())
	require.NoError(t, s.check())
}

// TestPackedStoreRandom runs random admissions of any size, sends, failures, returns and
// evictions, checking the accounting and every request's bytes after each step.
func TestPackedStoreRandom(t *testing.T) {
	r := rand.New(rand.NewSource(11))
	s := testStore(t, 64, 75)
	want := map[int32][]byte{}
	var (
		inflight []batch
		held     []mem.BufferSlice
	)
	for step := 0; step < 30000; step++ {
		if step%500 == 0 {
			s.lpLimit.Store(int32(r.Intn(64) + 1))
		}
		switch op := r.Intn(10); {
		case op < 5:
			hp := r.Intn(3) == 0
			size := r.Intn(3*testBlock) + 1
			if r.Intn(4) == 0 {
				size = r.Intn(300) + 1
			}
			s.mu.Lock()
			need, _ := s.placement(hpClass, size)
			canFit := s.a.free+s.classBlk[lpClass] >= need
			s.mu.Unlock()
			data := payload(step, size)
			id, code := putBytes(t, s, hp, data, r.Intn(5)+1)
			if code == codes.OK {
				want[id] = data
			}
			if hp && code != codes.OK && canFit {
				require.Empty(t, queued(s, &s.lp), "checkpoint refused with LP still queued")
			}
			if !hp && code == codes.OK {
				require.LessOrEqual(t, s.used.Load(), s.lpLimit.Load(), "LP admitted over its limit")
			}
		case op < 7:
			var b batch
			if ok, _ := s.take(&b, takeLimits{maxSpans: r.Intn(12) + 1, maxBytes: 1 << 30}); ok {
				for _, id := range b.ids {
					require.True(t, bytes.Equal(want[id], bytesOf(s, id)), "step %d: entry %d holds other bytes", step, id)
				}
				if r.Intn(2) == 0 {
					held = append(held, s.lend(&b))
				}
				inflight = append(inflight, b)
			}
		case op < 9 && len(inflight) > 0:
			i := r.Intn(len(inflight))
			s.finish(&inflight[i], outcome(r.Intn(3)))
			inflight = append(inflight[:i], inflight[i+1:]...)
		case len(held) > 0:
			i := r.Intn(len(held))
			held[i].Free()
			held = append(held[:i], held[i+1:]...)
		}
		require.NoError(t, s.check(), "step %d", step)
	}
	for i := range inflight {
		s.finish(&inflight[i], sent)
	}
	for _, h := range held {
		h.Free()
	}
	var b batch
	for {
		ok, _ := s.take(&b, anyBatch)
		if !ok {
			break
		}
		s.finish(&b, sent)
	}
	require.NoError(t, s.check())
	require.Equal(t, s.a.nblocks, s.a.free, "every block back")
}
