// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package priorityarenareceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/priorityarenareceiver"

// The arena holds every buffered request's bytes. It is one region mapped
// outside the Go heap and split into equal blocks; it never holds Go pointers, so the garbage
// collector neither scans it nor counts it towards the heap. All bookkeeping is int32 indices.
// The store packs each class's requests back to back into a chain of blocks, so a block can hold
// the end of one request and the start of the next: ref counts the requests that touch a block
// (plus the hold of a class on its open block), and the block is free again when that reaches 0.

import "fmt"

const noBlock = -1

// maxBlocks bounds the arena so that block and entry indices, counts and their sums stay int32.
const maxBlocks = 1 << 30

// pieceSlack is how far the capacity of every view lent to gRPC runs past its end. gRPC treats a
// buffer whose capacity is at most 1 KiB as unpooled and never hands it back, and the store frees
// blocks only once every view of a send is back. The guard block after the last one backs it.
const pieceSlack = 2048

type arena struct {
	mem       []byte // nblocks blocks, then a guard block that never holds data
	blockSize int
	nblocks   int32

	// next links the blocks of a class's chain, or of the free list, in order; noBlock ends it.
	next     []int32
	ref      []int32 // -1: free; otherwise the requests touching the block plus a class's hold
	freeHead int32
	free     int32

	mapped bool
}

// newArena maps size bytes (rounded down to whole blocks), plus a guard block. With useMmap false
// the region is an ordinary Go slice, for tests.
func newArena(size, blockSize int, useMmap bool) (*arena, error) {
	if blockSize <= 0 || size < blockSize {
		return nil, fmt.Errorf("arena of %d bytes cannot hold a %d-byte block", size, blockSize)
	}
	n := size / blockSize
	if n > maxBlocks {
		return nil, fmt.Errorf("arena of %d blocks is too large", n)
	}
	if blockSize < pieceSlack {
		return nil, fmt.Errorf("blocks of %d bytes are smaller than the %d-byte guard", blockSize, pieceSlack)
	}
	total := (n + 1) * blockSize
	a := &arena{blockSize: blockSize, nblocks: int32(n), next: make([]int32, n), ref: make([]int32, n)}
	if useMmap {
		mem, mapped, err := mapArena(total)
		if err != nil {
			return nil, err
		}
		a.mem, a.mapped = mem, mapped
	} else {
		a.mem = make([]byte, total)
	}
	for i := range a.next {
		a.next[i] = int32(i + 1)
		a.ref[i] = -1
	}
	a.next[n-1] = noBlock
	a.freeHead, a.free = 0, int32(n)
	return a, nil
}

func (a *arena) close() error {
	if !a.mapped {
		return nil
	}
	a.mapped = false
	return unmapArena(a.mem)
}

// blocksFor is the number of blocks size bytes need, or nblocks+1 when they cannot fit the
// arena at all (so the int32 count never overflows).
func (a *arena) blocksFor(size int) int32 {
	if size < 0 || size > int(a.nblocks)*a.blockSize {
		return a.nblocks + 1
	}
	return int32((size + a.blockSize - 1) / a.blockSize)
}

// alloc takes n blocks off the free list as a chain and returns its first block. The blocks
// start with no references; the caller has checked a.free.
func (a *arena) alloc(n int32) int32 {
	if n <= 0 || n > a.free {
		broken("alloc of %d blocks with %d free", n, a.free)
	}
	head := a.freeHead
	last := head
	for i := int32(0); ; i++ {
		if a.ref[last] != -1 {
			broken("block %d on the free list has %d references", last, a.ref[last])
		}
		a.ref[last] = 0
		if i == n-1 {
			break
		}
		last = a.next[last]
	}
	a.freeHead = a.next[last]
	a.next[last] = noBlock
	a.free -= n
	return head
}

// releaseOne puts a block nothing references any more back on the free list.
func (a *arena) releaseOne(blk int32) {
	if blk < 0 || blk >= a.nblocks || a.ref[blk] != 0 {
		broken("release of block %d with %d references", blk, a.ref[max(0, min(blk, a.nblocks-1))])
	}
	a.ref[blk] = -1
	a.next[blk] = a.freeHead
	a.freeHead = blk
	a.free++
}

// block returns the whole of block i.
func (a *arena) block(i int32) []byte {
	off := int(i) * a.blockSize
	return a.mem[off : off+a.blockSize : off+a.blockSize]
}

// fill copies src into the chain, starting off bytes into block head.
func (a *arena) fill(head, off int32, src [][]byte) {
	blk, dst, used := head, a.block(head), int(off)
	for _, s := range src {
		for len(s) > 0 {
			if used == a.blockSize {
				if a.next[blk] == noBlock {
					broken("request overran the blocks reserved for it, at block %d", blk)
				}
				blk, used = a.next[blk], 0
				dst = a.block(blk)
			}
			n := copy(dst[used:], s)
			used += n
			s = s[n:]
		}
	}
}

// eachPiece calls f with the position in mem and the length of each block's share of the
// size-byte range that starts off bytes into block head. It follows the chain only as far as the
// range reaches.
func (a *arena) eachPiece(head, off int32, size int, f func(start, n int)) {
	blk, lo := head, int(off)
	for {
		n := min(a.blockSize-lo, size)
		f(int(blk)*a.blockSize+lo, n)
		if size -= n; size == 0 {
			return
		}
		if blk = a.next[blk]; blk == noBlock {
			broken("range runs past the end of its chain")
		}
		lo = 0
	}
}

// view is mem[lo:hi] with pieceSlack bytes of capacity past hi.
func (a *arena) view(lo, hi int) []byte {
	return a.mem[lo:hi:min(hi+pieceSlack, len(a.mem))]
}
