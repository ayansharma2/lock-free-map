# Lock-Free Concurrent HashMap

A high-performance, lock-free concurrent hash map implementation in Go using only atomic operations. No mutexes, no RWLocks — just pure atomic primitives.

## Performance

In raw in-memory benchmarks with 200 readers and 100 writers:

| Implementation | Throughput | vs Lock-Free |
|----------------|------------|--------------|
| **This Map (lock-free)** | **7.04M ops/sec** | baseline |
| Sharded Map (256) | 4.85M ops/sec | -31% |
| sync.Map | 4.22M ops/sec | -40% |
| RWMutex Map | 3.67M ops/sec | -48% |
| Simple Mutex Map | 3.05M ops/sec | -57% |

## How It Works

### No Locks — Only Atomics

This implementation uses Go's `sync/atomic` package exclusively:

- **`atomic.Pointer`** — For reading/writing map references and linked list nodes
- **`atomic.Int64`** — For tracking bucket chain lengths
- **`CompareAndSwap`** — For lock-free insertion into chains

### Data Structure

```
┌─────────────────────────────────────────────────────────┐
│                    Impl[T]                              │
├─────────────────────────────────────────────────────────┤
│  active   ──────► Map[T]                                │
│                   ├── Len: 8                            │
│                   └── rows: []*Row[T]                   │
│                        ├── [0] ──► sentinel → A → B    │
│                        ├── [1] ──► sentinel → C        │
│                        ├── [2] ──► sentinel            │
│                        └── ...                          │
│                                                         │
│  secondary ─────► (nil, or new Map during resize)      │
│  TransferProgress ──► (nil, or resize state)           │
└─────────────────────────────────────────────────────────┘
```

Each bucket is a linked list of `Item[T]` nodes connected via atomic `Next` pointers.

## Configuration Constants

```go
const (
    initialBuckets   = 8
    bucketGrowFactor = 8
    maxChainLength   = 4
)
```

### `initialBuckets` (default: 8)

The number of hash buckets when the map is first created.

- **Small value (8)**: Memory efficient for small maps
- **Large value (65536)**: Better for maps that will grow large immediately

### `bucketGrowFactor` (default: 8)

How aggressively the map grows when resizing.

- **8x growth**: 8 → 64 → 512 → 4,096 → 32,768 → 262,144
- Fewer resize operations = less overhead
- For 100K keys: only ~5-6 resize operations needed

### `maxChainLength` (default: 4)

Maximum items per bucket before triggering a resize.

- **Lower value (4)**: More frequent resizes, but shorter chains = faster lookups
- **Higher value (8)**: Fewer resizes, but longer chains = slower lookups
- Each chain traversal requires atomic loads, so shorter is better

## Lock-Free Operations

### Get (Read)

```go
func (i *Impl[T]) Get(key string) (T, error) {
    hash := xxhash.Sum64String(key)
    currentMap := i.active.Load()              // Atomic load
    bucket := int(hash % uint64(currentMap.Len))
    item := currentMap.rows[bucket].Items.Load() // Atomic load
    
    for item != nil {
        if item.Hash == hash && item.Key == key {
            return *item.Value.Load(), nil     // Atomic load
        }
        item = item.Next.Load()                // Atomic load
    }
    return zero, notFound
}
```

- Pure atomic reads — no locks acquired
- Multiple concurrent readers never block each other
- Reads can proceed during writes and resizes

### Put (Write)

```go
func (i *Impl[T]) Put(key string, value T) {
    for {
        currentActive := i.active.Load()
        // ... create item, add to chain via CAS ...
        
        // If resize in progress, also add to new map
        if tp := i.TransferProgress.Load(); tp != nil {
            // Add to secondary map
        }
        
        // Retry if map changed during operation
        if i.active.Load() == currentActive {
            return
        }
    }
}
```

- Uses `CompareAndSwap` to atomically append to bucket chain
- Retry loop ensures correctness if resize happens mid-operation
- Writers can proceed concurrently with readers

### Resize (Dynamic Growth)

```go
func (i *Impl[T]) IncreaseBucketCount(newBucketCount int) {
    // 1. Acquire resize lock via CAS
    if !i.TransferProgress.CompareAndSwap(nil, &TransferProgress{}) {
        return  // Another goroutine is already resizing
    }
    
    // 2. Create new larger map
    // 3. Mark secondary as ready (new writes go to both maps)
    // 4. Copy all items from old to new
    // 5. Atomically swap active pointer
    // 6. Clear secondary
}
```

- Only one resize can happen at a time (CAS-based lock)
- Reads continue from old map during resize
- Writes go to both old and new maps during resize
- Atomic pointer swap makes new map visible instantly

## Why Lock-Free?

### Advantages

1. **No Priority Inversion**: High-priority goroutines never wait for low-priority ones
2. **No Deadlocks**: Impossible by design — no locks to deadlock on
3. **Better Throughput**: Especially under high contention with mixed read/write workloads
4. **Predictable Latency**: No lock convoy effects

### Trade-offs

1. **Higher per-operation overhead**: Multiple atomic ops vs single lock
2. **More memory allocations**: New Item created for each write
3. **Complex implementation**: Harder to reason about correctness

## Usage

```go
import "custommap/map/service"

// Create a new map
m := service.NewImpl[string]()

// Write
m.Put("key", "value")

// Read
value, err := m.Get("key")
if err != nil {
    // Key not found
}
```

## Running Tests

```bash
# Correctness tests with race detector
go run -race scripts/verify.go

# Performance benchmark
go run scripts/tester.go
```

## License

MIT

