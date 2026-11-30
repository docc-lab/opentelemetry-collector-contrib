# Priority arena receiver: internals

How the receiver stores, admits, evicts and sends requests, what it guarantees about checkpoints, and how that is
checked. [README.md](README.md) covers configuration and use; [DESIGN.md](DESIGN.md) covers why the receiver exists
and how it compares with the pipeline it replaces.

Terms: a *request* is one OTLP `ExportTraceServiceRequest` as a client sent it. Requests carry one class each, from
the `bridges-priority` header: *checkpoints* (HP) or *LP*. A *block* is the arena's allocation unit (`block_kib`,
4 KiB by default).

## Memory layout

| What | Where | Size |
|---|---|---|
| Request bytes | the arena: one region mapped with `mmap` and `MAP_POPULATE` (Linux), outside the Go heap | `memory_mib`, or `memory_percentage` of the container's limit, in whole blocks |
| Guard | one block after the last, never holds data | one block |
| `next` | per block: the next block in its chain (a class's chain or the free list) | 4 bytes per block |
| `ref` | per block: −1 when free, otherwise the number of requests touching it, plus one if it is a class's open block | 4 bytes per block |
| Entries | one per queued request: first block, offset in it, last block, block count, bytes, spans, class, state, queue links, time queued | about 52 bytes each, allocated in chunks of 4,096 as needed |
| Streams | per class: the open block and how much of it is used | |

The arena holds no Go pointers, so the garbage collector neither scans it nor counts it towards the heap. Everything
else is small and allocated once, except the entry table, which grows in chunks that never move (code that reads an
entry without the lock relies on that). The table allows one entry per KiB of arena; at most 2^30 blocks.

## Placing a request (intake)

1. **Tap.** Before gRPC reads a request, its header and the gauges decide whether its class is already over its limit.
   If so it is refused unread.
2. **Scan.** gRPC reads the request into its own receive buffers. A wire scan counts its spans and checks its
   structure without allocating; a malformed request is refused with `InvalidArgument`.
3. **Intake lock.** The class's intake lock is taken and held through steps 4–6. Requests of one class are placed,
   copied and queued strictly one at a time, in arrival order, so each lands right after the previous one in its
   class's chain and the queue order is the chain order. The two classes have separate locks. Copying is the only
   work done under it: at the agent's saturation point, about 300k spans/s or 48 MB/s, the lock is held about 1 % of
   the time.
4. **Reserve** (under the store lock). The request is appended to its class's chain: it continues in the class's open
   block and takes as many new blocks from the shared free list as the rest needs (*need*). The admission rules below
   decide on *need*. On admission each block the request touches gets a reference, the class's open block moves to
   the request's last block (with the class's hold), and an entry is taken.
5. **Write** (no store lock). gRPC's bytes are copied into the request's range, block after block.
6. **Commit** (store lock). The entry goes to the tail of its class's queue, and a sender is woken. gRPC then frees its
   receive buffers and acknowledges the request.

The only unused space is the end of each class's open block. When nothing in an open block is live any more (its
requests were sent or evicted), the class gives it up at once, so a drained receiver holds no blocks.

## Admission

Each decision is on exact block counts, under the store lock, before anything is copied.

* **LP** is admitted if the blocks in use, of either class, plus *need* stay within the LP limit. Otherwise it is
  refused with `lp_refusal_code`.
* **Checkpoints** are admitted if *need* blocks are free. Otherwise LP is evicted (below). Checkpoints are refused with
  `Unavailable`.
* **The LP limit** is fixed (`lp_percentage`, or `lp_limit_percentage` of the arena), or set from the span sizes
  (`checkpoint_reserve_percentage`). Then, once a second, the adapter computes r = checkpoint bytes per span ÷ LP bytes
  per span over the last `size_window` seconds that admitted something (refusals do not bias a size per span), and
  sets the limit to the arena less a band of reserve × max(1, r). Until both classes have been seen over a window, the
  limit is `lp_percentage`, or the band's lower edge. Moving the limit evicts nothing: LP above a lowered limit drains,
  and only new LP is refused.

## Eviction

A checkpoint that finds too few free blocks:

1. evicts queued LP, newest first;
2. if that is not enough, evicts LP sends in flight, newest first: each send is cancelled, and its LP is dropped
   instead of requeued when the send returns (unless it was delivered meanwhile, which then counts as sent);
3. waits, up to 500 ms, for the cancelled sends' blocks to come back from gRPC, re-checking what was actually freed and
   evicting more if new LP was queued meanwhile.

Blocks are shared by adjacent requests, so evicting a request frees only the blocks no other live request touches;
that is why the loop checks real free blocks instead of trusting an estimate. A checkpoint short of an entry (the table
is full) takes one from the newest queued LP the same way.

Eviction works in whole requests and whole sends, so it can free more than the checkpoint needs: at most one request
beyond it for queued LP, and up to one send (`max_batch_kib`, 4 MiB by default) for LP in flight. What is freed beyond
the need stays free for the next checkpoints.

## When a checkpoint is refused

A checkpoint is refused on exactly four paths:

| Path | Condition | LP at that moment |
|---|---|---|
| All LP would not make room | free blocks plus every block LP holds are fewer than *need* | may be queued; it is kept, since evicting it could not admit the checkpoint |
| Eviction gave up | all queued LP evicted, every LP send cancelled, and the blocks still not back after 500 ms | none queued (queued LP is evicted again just before the give-up, under the same lock) |
| No entry | the entry table is full and no queued LP is left to take one from | none queued |
| Before reading | the arena is full and no LP is queued or in flight (gauges) | none queued or in flight |

So a checkpoint is refused while LP still holds blocks only when those blocks cannot be freed in time: a cancelled send
whose blocks gRPC has not handed back within 500 ms, blocks gRPC still holds for requests already dropped, or an LP
request being copied in at that moment. A checkpoint that could fit by evicting queued LP is never refused.

How this is checked:

* The randomized store tests (20,000 steps with whole-block requests, 30,000 with requests of any size) assert after
  every refused checkpoint that no evictable queued LP was left, unless all LP together could not have made room.
* Targeted tests cover refusal only once no LP is left, eviction of LP in flight by cancelling its send, and eviction
  with blocks shared between requests.
* In synthetic runs through a 900 s stall, checkpoints were first refused in the same second as the last LP was evicted,
  and in every second with a checkpoint refusal the arena held no LP blocks (1 s resolution, from the metrics line).

This is a property of the code paths, not a runtime assertion.

## Sending

* **Order.** Workers take requests from the head of the checkpoint queue first; LP is taken only while no checkpoint
  waits. In forward mode a send carries one class; in pipeline mode a batch holds checkpoints, then LP.
* **Batching.** Requests are concatenated up to `max_batch_spans` / `max_batch_kib` (concatenated OTLP requests are one
  valid request), optionally waiting up to `linger` for a fuller batch.
* **Views.** A batch is described as views of the arena, one per run of adjacent memory, so consecutive requests packed
  into one block, or blocks that happen to be adjacent, share a view.
* **Forward mode** hands the views to gRPC as buffers, without copying, through a pool object per send. Each view's
  capacity is set 2 KiB past its end (into the next block, or the guard): gRPC treats a buffer with a capacity of 1 KiB
  or less as unpooled and never hands it back, and the receiver frees a send's blocks only when every view of it is
  back. The entries count as lent until then; an entry dropped while lent is *dead* and freed when the last view
  returns.
* **Pipeline mode** copies the views into one scratch buffer per worker, decodes it into pdata and calls the pipeline.
  A batch that does not decode is retried request by request, and only the bad ones are dropped.
* **Failures.** A request stays in the arena until delivered. On a retryable error its batch goes back to the front of
  its queue in order, and sends pause with a doubling backoff (a refused checkpoint pauses every send, a refused LP send
  only LP). A permanent error drops it.

## Fragmentation

* No external fragmentation: blocks are interchangeable and chains need not be contiguous, so a request fits whenever
  enough blocks are free, and nothing ever moves.
* Internal: only the end of each class's open block. Allocating whole blocks per request instead left 13–15 % of the
  block space empty at 40k spans/s and 53 % at 4k spans/s (small requests), measured while the arena was full; packed,
  the arena is 98–100 % used in both.
* Bytes per allocated block is not a measure of held waste: when queues drain between requests, an open block is
  freed before it fills, and the next request starts a new one. What matters is block use while data is held.
* r is measured in bytes per span, while limits count blocks; with packing the two agree to within the one open block
  per class.

## Concurrency

* Locks: the store mutex guards blocks, entries, queues and flights; the two intake mutexes serialize each class's
  placement. Order: intake, then store. The eviction wait releases the store lock (a condition variable), never an
  intake lock.
* Read without the store lock: an entry's range while it is being written (only its intake touches it) or while it is
  in flight (only its worker touches it), and the gauges (atomics) used by the tap and the metrics line.
* gRPC hands views back on its own goroutines; the per-send pool counts them atomically and takes the store lock only to
  free dead entries.
* The whole suite runs with the race detector.

## Internal checks

Accounting errors that input cannot cause stop the process with `priorityarena: invariant broken: …`: a block allocated
from the free list while referenced, a block released while referenced or twice, a request overrunning its blocks, a
range running past its chain, an entry committed, settled or lent in the wrong state, an entry freed twice, a negative
reference count, queue total, in-flight count or class block count, more views returned than lent, and an adapter band
outside the arena. Inputs that do not fit are refused instead: a request larger than the arena or with more than
2^31−1 bytes or spans. The configuration is bounded: `block_kib` 4–1024, `memory_percentage` below 100, at most 2^30
blocks, `size_window` 1 s–1 h, `lp_percentage` within the arena and below the checkpoint band.

`store.check()` (tests) recomputes every block's references from the entries and open blocks, the free list, each
class's block count, entry states and queue totals, and compares them with the counters.

## Tests

| Test | Covers |
|---|---|
| `store_test.go` | admission, eviction (queued and in flight), take order, batch limits and linger, lending, a 20,000-step randomized run |
| `packing_test.go` | blocks shared by packed requests, byte-exact round trips, eviction freeing only a request's own blocks, the entry table, concurrent intake through the codec, a 30,000-step randomized run with requests of any size and byte checks |
| `adapt_test.go` | the size-ratio LP limit: learning, bounds, a lowered limit evicting nothing, the band taking checkpoints before eviction, over gRPC |
| `invariant_test.go` | every internal check panics, config bounds, oversized requests refused |
| `scan_test.go` | the span scan against pdata, with a fuzz target (`FuzzCountSpans`) |
| `e2e_test.go` | forward mode into pipeline mode over real gRPC, overload keeping checkpoints, malformed requests |
| `generated_*_test.go` | the collector's component lifecycle tests and a goroutine leak check |

`testbed/load` and `testbed/sink` drive a collector with SDK-like load into a stand-in gateway whose capacity follows a
schedule; `testbed/ab/run_ab.py` runs one scenario against one configuration and binary.
