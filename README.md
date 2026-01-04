# Lock-Free Concurrent HashMap

A concurrent hashmap in Go that uses only atomic operations. No mutexes, no RWLocks.

## Why?

Wanted to see if I could beat `sync.Map` and mutex-based maps under heavy contention. Turns out you can, especially for write-heavy workloads where locks become a bottleneck.

## Benchmarks

Ran with 1000 readers + 500 writers for 30 seconds:

| Map | Total ops/s | Notes |
|-----|-------------|-------|
| This one | 6.16M | Balanced reads (3M) and writes (3.2M) |
| Sharded (256) | 4.57M | Fast reads but writes tank to 94K/s |
| sync.Map | 4.32M | Decent all-around |
| RWMutex | 4.04M | Reads fine, writes drop to 20K/s |
| Simple Mutex | 2.88M | Not great under contention |

The interesting part is latency. Mutex-based maps spike to 100-200ms P99 for writes under load. This stays under 1µs.

## How it works

Each bucket is a linked list. Insertions use `CompareAndSwap` to atomically prepend items. Reads just walk the chain with atomic loads.

```
Impl[T]
├── active   -> Map with N buckets
│              └── buckets[i] -> sentinel -> item -> item -> ...
├── secondary -> (used during resize)
└── transferProgress -> (resize coordination)
```

When a bucket gets too long (>4 items), the map resizes:
1. Create new map with 8x more buckets
2. New writes go to both old and new
3. Copy everything over
4. Atomic swap

Reads keep working the whole time.

## Config

```go
const (
    initialBuckets   = 8    // start small
    bucketGrowFactor = 8    // 8 -> 64 -> 512 -> 4K -> 32K -> ...
    maxChainLength   = 4    // resize when chain exceeds this
)
```

Tune these based on your expected load. If you know you'll have 1M keys, maybe start with more buckets.

## Usage

```go
import "custommap/map/service"

m := service.NewImpl[string]()

m.Put("foo", "bar")

val, err := m.Get("foo")
if err != nil {
    // not found
}
```

## Running

```bash
# correctness test with race detector
go run -race scripts/verify.go

# benchmarks
go run scripts/tester.go
```

## Trade-offs

- More atomic ops per operation than a simple mutex
- Allocates a new Item struct on every write
- Resize logic is tricky to get right (ask me how I know)

But: no deadlocks, no priority inversion, consistent latency under load.

## License

MIT
