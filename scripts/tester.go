package main

import (
	"bytes"
	"context"
	"custommap/map/service"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// ═══════════════════════════════════════════════════════════════════════════════
//                              CONFIGURATION
// ═══════════════════════════════════════════════════════════════════════════════

const (
	// Test parameters
	testDuration = 30 * time.Second // Test duration per store
	numKeys      = 100_000          // Key space size
	valueSize    = 50               // Value size in bytes

	// Concurrency - HIGH for stress testing lock-free performance
	numReaders = 1000 // Concurrent read goroutines
	numWriters = 500  // Concurrent write goroutines
)

// ═══════════════════════════════════════════════════════════════════════════════
//                                 TYPES
// ═══════════════════════════════════════════════════════════════════════════════

type SetRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type LatencyRecorder struct {
	samples []int64 // nanoseconds
	mu      sync.Mutex
}

// ═══════════════════════════════════════════════════════════════════════════════
//                              HTTP CLIENT
// ═══════════════════════════════════════════════════════════════════════════════

var client = &http.Client{
	Timeout: 10 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        5000,
		MaxIdleConnsPerHost: 5000,
		MaxConnsPerHost:     5000,
		IdleConnTimeout:     90 * time.Second,
		DisableKeepAlives:   false,
	},
}

func drainAndClose(body io.ReadCloser) {
	if body != nil {
		io.Copy(io.Discard, body)
		body.Close()
	}
}

// ═══════════════════════════════════════════════════════════════════════════════
//                           LATENCY RECORDER
// ═══════════════════════════════════════════════════════════════════════════════

func NewLatencyRecorder() *LatencyRecorder {
	return &LatencyRecorder{
		samples: make([]int64, 0, 1_000_000),
	}
}

func (l *LatencyRecorder) Record(d time.Duration) {
	l.mu.Lock()
	l.samples = append(l.samples, d.Nanoseconds())
	l.mu.Unlock()
}

func (l *LatencyRecorder) GetStats() (min, max, avg, p50, p90, p99, p999 time.Duration, count int) {
	l.mu.Lock()
	defer l.mu.Unlock()

	count = len(l.samples)
	if count == 0 {
		return
	}

	// Copy and sort
	sorted := make([]int64, count)
	copy(sorted, l.samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	min = time.Duration(sorted[0])
	max = time.Duration(sorted[count-1])

	var sum int64
	for _, v := range sorted {
		sum += v
	}
	avg = time.Duration(sum / int64(count))

	p50 = time.Duration(sorted[int(float64(count)*0.50)])
	p90 = time.Duration(sorted[int(float64(count)*0.90)])
	p99 = time.Duration(sorted[int(float64(count)*0.99)])
	p999 = time.Duration(sorted[int(math.Min(float64(count-1), float64(count)*0.999))])

	return
}

// ═══════════════════════════════════════════════════════════════════════════════
//                              UTILITIES
// ═══════════════════════════════════════════════════════════════════════════════

func randomString(n int, rng *rand.Rand) string {
	const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = chars[rng.Intn(len(chars))]
	}
	return string(b)
}

func formatDuration(d time.Duration) string {
	if d < time.Microsecond {
		return fmt.Sprintf("%.2fns", float64(d.Nanoseconds()))
	}
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fµs", float64(d.Nanoseconds())/1000)
	}
	if d < time.Second {
		return fmt.Sprintf("%.2fms", float64(d.Microseconds())/1000)
	}
	return fmt.Sprintf("%.2fs", d.Seconds())
}

func formatNumber(n uint64) string {
	if n >= 1_000_000 {
		return fmt.Sprintf("%.2fM", float64(n)/1_000_000)
	}
	if n >= 1_000 {
		return fmt.Sprintf("%.2fK", float64(n)/1_000)
	}
	return fmt.Sprintf("%d", n)
}

// ═══════════════════════════════════════════════════════════════════════════════
//                         IN-MEMORY STORES (BASELINES)
// ═══════════════════════════════════════════════════════════════════════════════

// --- 1. Standard map with RWMutex ---
type RWMutexMap struct {
	mu sync.RWMutex
	m  map[string]string
}

func NewRWMutexMap() *RWMutexMap {
	return &RWMutexMap{m: make(map[string]string)}
}

func (s *RWMutexMap) Get(key string) (string, bool) {
	s.mu.RLock()
	v, ok := s.m[key]
	s.mu.RUnlock()
	return v, ok
}

func (s *RWMutexMap) Set(key, value string) {
	s.mu.Lock()
	s.m[key] = value
	s.mu.Unlock()
}

// --- 2. sync.Map wrapper ---
type SyncMapStore struct {
	m sync.Map
}

func NewSyncMapStore() *SyncMapStore {
	return &SyncMapStore{}
}

func (s *SyncMapStore) Get(key string) (string, bool) {
	v, ok := s.m.Load(key)
	if !ok {
		return "", false
	}
	return v.(string), true
}

func (s *SyncMapStore) Set(key, value string) {
	s.m.Store(key, value)
}

// --- 3. Sharded map (high-performance pattern) ---
const numShards = 256

type ShardedMap struct {
	shards [numShards]*shard
}

type shard struct {
	mu sync.RWMutex
	m  map[string]string
}

func NewShardedMap() *ShardedMap {
	sm := &ShardedMap{}
	for i := 0; i < numShards; i++ {
		sm.shards[i] = &shard{m: make(map[string]string)}
	}
	return sm
}

func (sm *ShardedMap) getShard(key string) *shard {
	h := uint32(0)
	for i := 0; i < len(key); i++ {
		h = h*31 + uint32(key[i])
	}
	return sm.shards[h%numShards]
}

func (sm *ShardedMap) Get(key string) (string, bool) {
	s := sm.getShard(key)
	s.mu.RLock()
	v, ok := s.m[key]
	s.mu.RUnlock()
	return v, ok
}

func (sm *ShardedMap) Set(key, value string) {
	s := sm.getShard(key)
	s.mu.Lock()
	s.m[key] = value
	s.mu.Unlock()
}

// --- 4. Your Custom Lock-Free Map (wrapper) ---
type CustomMapStore struct {
	impl *service.Impl[string]
}

func NewCustomMapStore() *CustomMapStore {
	return &CustomMapStore{
		impl: service.NewImpl[string](),
	}
}

func (c *CustomMapStore) Get(key string) (string, bool) {
	val, err := c.impl.Get(key)
	if err != nil {
		return "", false
	}
	return val, true
}

func (c *CustomMapStore) Set(key, value string) {
	c.impl.Put(key, value)
}

// --- 5. Simple Go map with single Mutex (baseline) ---
// This uses a single mutex for all operations - simple but high contention
type SimpleMutexMap struct {
	mu sync.Mutex
	m  map[string]string
}

func NewSimpleMutexMap() *SimpleMutexMap {
	return &SimpleMutexMap{m: make(map[string]string)}
}

func (s *SimpleMutexMap) Get(key string) (string, bool) {
	s.mu.Lock()
	v, ok := s.m[key]
	s.mu.Unlock()
	return v, ok
}

func (s *SimpleMutexMap) Set(key, value string) {
	s.mu.Lock()
	s.m[key] = value
	s.mu.Unlock()
}

// --- Generic interface for benchmarking ---
type KVStore interface {
	Get(key string) (string, bool)
	Set(key, value string)
}

// ═══════════════════════════════════════════════════════════════════════════════
//                         HTTP SERVER FOR STORES
// ═══════════════════════════════════════════════════════════════════════════════

type GetResponse struct {
	Value string `json:"value"`
}

func createHTTPServer(store KVStore, port int) *http.Server {
	mux := http.NewServeMux()

	mux.HandleFunc("/get", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		key := r.URL.Query().Get("key")
		value, exists := store.Get(key)
		if !exists {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(GetResponse{Value: value})
	})

	mux.HandleFunc("/set", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
			return
		}
		var req SetRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid JSON", http.StatusBadRequest)
			return
		}
		store.Set(req.Key, req.Value)
		w.WriteHeader(http.StatusOK)
	})

	return &http.Server{
		Addr:    fmt.Sprintf(":%d", port),
		Handler: mux,
	}
}

// ═══════════════════════════════════════════════════════════════════════════════
//                         HTTP BENCHMARK FOR STORES
// ═══════════════════════════════════════════════════════════════════════════════

type HTTPBenchmarkResult struct {
	Name         string
	ReadOps      uint64
	WriteOps     uint64
	ReadErrors   uint64
	WriteErrors  uint64
	ReadRPS      float64
	WriteRPS     float64
	TotalRPS     float64
	ReadLatency  *LatencyRecorder
	WriteLatency *LatencyRecorder
}

func doGetToURL(ctx context.Context, baseURL, key string) (bool, time.Duration) {
	start := time.Now()
	req, _ := http.NewRequestWithContext(ctx, "GET", baseURL+"/get?key="+key, nil)
	resp, err := client.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		return false, elapsed
	}
	defer drainAndClose(resp.Body)
	return resp.StatusCode == 200, elapsed
}

func doSetToURL(ctx context.Context, baseURL, key, value string) (bool, time.Duration) {
	start := time.Now()
	body, _ := json.Marshal(SetRequest{Key: key, Value: value})
	req, _ := http.NewRequestWithContext(ctx, "POST", baseURL+"/set", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		return false, elapsed
	}
	defer drainAndClose(resp.Body)
	return resp.StatusCode == 200, elapsed
}

func benchmarkHTTPStore(name string, store KVStore, port int, keys []string, duration time.Duration) HTTPBenchmarkResult {
	fmt.Printf("\n🔬 Benchmarking %s (HTTP on port %d)...\n", name, port)

	// Pre-populate store
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for _, k := range keys {
		store.Set(k, randomString(valueSize, rng))
	}

	// Start HTTP server
	server := createHTTPServer(store, port)
	go func() {
		if err := server.ListenAndServe(); err != http.ErrServerClosed {
			fmt.Printf("Server error: %v\n", err)
		}
	}()

	// Wait for server to be ready
	targetURL := fmt.Sprintf("http://localhost:%d", port)
	for i := 0; i < 50; i++ {
		resp, err := http.Get(targetURL + "/get?key=test")
		if err == nil {
			resp.Body.Close()
			break
		}
		time.Sleep(100 * time.Millisecond)
	}

	var readOps, writeOps, readErrors, writeErrors atomic.Uint64
	readLatency := NewLatencyRecorder()
	writeLatency := NewLatencyRecorder()

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	start := time.Now()

	// Reader workers
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localRng := rand.New(rand.NewSource(time.Now().UnixNano()))
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := keys[localRng.Intn(len(keys))]
					ok, latency := doGetToURL(ctx, targetURL, key)
					if ok {
						readLatency.Record(latency)
						readOps.Add(1)
					} else {
						readErrors.Add(1)
					}
				}
			}
		}()
	}

	// Writer workers
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localRng := rand.New(rand.NewSource(time.Now().UnixNano()))
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := keys[localRng.Intn(len(keys))]
					value := randomString(valueSize, localRng)
					ok, latency := doSetToURL(ctx, targetURL, key, value)
					if ok {
						writeLatency.Record(latency)
						writeOps.Add(1)
					} else {
						writeErrors.Add(1)
					}
				}
			}
		}()
	}

	// Progress ticker
	go func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				fmt.Printf("  📊 %s: %s reads, %s writes\n", name,
					formatNumber(readOps.Load()), formatNumber(writeOps.Load()))
			}
		}
	}()

	wg.Wait()
	elapsed := time.Since(start)

	// Shutdown server
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
	server.Shutdown(shutdownCtx)
	shutdownCancel()

	reads := readOps.Load()
	writes := writeOps.Load()

	fmt.Printf("  ✅ %s complete: %s total ops\n", name, formatNumber(reads+writes))

	return HTTPBenchmarkResult{
		Name:         name,
		ReadOps:      reads,
		WriteOps:     writes,
		ReadErrors:   readErrors.Load(),
		WriteErrors:  writeErrors.Load(),
		ReadRPS:      float64(reads) / elapsed.Seconds(),
		WriteRPS:     float64(writes) / elapsed.Seconds(),
		TotalRPS:     float64(reads+writes) / elapsed.Seconds(),
		ReadLatency:  readLatency,
		WriteLatency: writeLatency,
	}
}

// ═══════════════════════════════════════════════════════════════════════════════
//                                 MAIN
// ═══════════════════════════════════════════════════════════════════════════════

func main() {
	fmt.Println(strings.Repeat("═", 80))
	fmt.Println("       🚀 HIGH-PERFORMANCE PARALLEL READ/WRITE BENCHMARK")
	fmt.Println(strings.Repeat("═", 80))
	fmt.Printf("\nConfiguration:\n")
	fmt.Printf("  • Key Space:     %s keys\n", formatNumber(uint64(numKeys)))
	fmt.Printf("  • Value Size:    %d bytes\n", valueSize)
	fmt.Printf("  • Read Workers:  %d\n", numReaders)
	fmt.Printf("  • Write Workers: %d\n", numWriters)
	fmt.Printf("  • Test Duration: %s per store\n", testDuration)
	fmt.Println()

	// Generate keys
	fmt.Println("📝 Generating key space...")
	keys := make([]string, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = fmt.Sprintf("key_%d", i)
	}

	// Handle graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigChan
		fmt.Println("\n\n⚠️  Interrupt received — exiting...")
		os.Exit(0)
	}()

	fmt.Println("\n" + strings.Repeat("═", 80))
	fmt.Println("              🧪 BENCHMARKING ALL STORES VIA HTTP")
	fmt.Println(strings.Repeat("═", 80))
	fmt.Println("Each store runs its own HTTP server. All tests are identical.")
	fmt.Println()

	var allResults []HTTPBenchmarkResult

	// Benchmark your custom lock-free map
	fmt.Println("🔷 Initializing your custom lock-free map (40M buckets)...")
	allResults = append(allResults, benchmarkHTTPStore("Your Map (lock-free)", NewCustomMapStore(), 8080, keys, testDuration))

	// Benchmark baseline stores
	allResults = append(allResults, benchmarkHTTPStore("sync.Map", NewSyncMapStore(), 8081, keys, testDuration))
	allResults = append(allResults, benchmarkHTTPStore("RWMutex Map", NewRWMutexMap(), 8082, keys, testDuration))
	allResults = append(allResults, benchmarkHTTPStore("Sharded Map (256)", NewShardedMap(), 8083, keys, testDuration))
	allResults = append(allResults, benchmarkHTTPStore("Simple Mutex Map", NewSimpleMutexMap(), 8084, keys, testDuration))

	// Print HTTP comparison
	printAllResults(allResults)

	// Run in-memory benchmarks (no HTTP overhead)
	runInMemoryBenchmarks(keys)
}

// ═══════════════════════════════════════════════════════════════════════════════
//                         IN-MEMORY BENCHMARK (NO HTTP)
// ═══════════════════════════════════════════════════════════════════════════════

type InMemoryResult struct {
	Name         string
	ReadOps      uint64
	WriteOps     uint64
	ReadRPS      float64
	WriteRPS     float64
	TotalRPS     float64
	ReadLatency  *LatencyRecorder
	WriteLatency *LatencyRecorder
}

func benchmarkInMemoryStore(name string, store KVStore, keys []string, duration time.Duration) InMemoryResult {
	fmt.Printf("  🔬 %s...", name)

	// Pre-populate
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for _, k := range keys {
		store.Set(k, randomString(valueSize, rng))
	}

	var readOps, writeOps atomic.Uint64
	readLatency := NewLatencyRecorder()
	writeLatency := NewLatencyRecorder()

	ctx, cancel := context.WithTimeout(context.Background(), duration)
	defer cancel()

	var wg sync.WaitGroup
	start := time.Now()

	// Reader workers
	for i := 0; i < numReaders; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localRng := rand.New(rand.NewSource(time.Now().UnixNano()))
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := keys[localRng.Intn(len(keys))]
					t0 := time.Now()
					store.Get(key)
					readLatency.Record(time.Since(t0))
					readOps.Add(1)
				}
			}
		}()
	}

	// Writer workers
	for i := 0; i < numWriters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			localRng := rand.New(rand.NewSource(time.Now().UnixNano()))
			for {
				select {
				case <-ctx.Done():
					return
				default:
					key := keys[localRng.Intn(len(keys))]
					value := randomString(valueSize, localRng)
					t0 := time.Now()
					store.Set(key, value)
					writeLatency.Record(time.Since(t0))
					writeOps.Add(1)
				}
			}
		}()
	}

	wg.Wait()
	elapsed := time.Since(start)

	reads := readOps.Load()
	writes := writeOps.Load()
	total := reads + writes

	fmt.Printf(" %s ops (%.1fM ops/sec)\n", formatNumber(total), float64(total)/elapsed.Seconds()/1_000_000)

	return InMemoryResult{
		Name:         name,
		ReadOps:      reads,
		WriteOps:     writes,
		ReadRPS:      float64(reads) / elapsed.Seconds(),
		WriteRPS:     float64(writes) / elapsed.Seconds(),
		TotalRPS:     float64(total) / elapsed.Seconds(),
		ReadLatency:  readLatency,
		WriteLatency: writeLatency,
	}
}

func runInMemoryBenchmarks(keys []string) {
	fmt.Println("\n" + strings.Repeat("═", 105))
	fmt.Println("                    🧠 IN-MEMORY BENCHMARK (NO HTTP OVERHEAD)")
	fmt.Println(strings.Repeat("═", 105))
	fmt.Println("Direct function calls - this shows RAW map performance!")
	fmt.Printf("Duration: %s | Readers: %d | Writers: %d\n\n", testDuration, numReaders, numWriters)

	var results []InMemoryResult

	// Benchmark all stores
	fmt.Println("🔷 Initializing your custom lock-free map (40M buckets)...")
	results = append(results, benchmarkInMemoryStore("Your Map (lock-free)", NewCustomMapStore(), keys, testDuration))
	results = append(results, benchmarkInMemoryStore("sync.Map", NewSyncMapStore(), keys, testDuration))
	results = append(results, benchmarkInMemoryStore("RWMutex Map", NewRWMutexMap(), keys, testDuration))
	results = append(results, benchmarkInMemoryStore("Sharded Map (256)", NewShardedMap(), keys, testDuration))
	results = append(results, benchmarkInMemoryStore("Simple Mutex Map", NewSimpleMutexMap(), keys, testDuration))

	// Print results
	printInMemoryResults(results)
}

func printInMemoryResults(results []InMemoryResult) {
	if len(results) == 0 {
		return
	}

	fmt.Println("\n" + strings.Repeat("═", 105))
	fmt.Println("                    🏆 IN-MEMORY BENCHMARK RESULTS (RAW PERFORMANCE)")
	fmt.Println(strings.Repeat("═", 105))

	yourResult := results[0]

	// Throughput table
	fmt.Println("\n┌──────────────────────┬──────────────┬──────────────┬──────────────┬────────────┐")
	fmt.Println("│        STORE         │  READ ops/s  │ WRITE ops/s  │ TOTAL ops/s  │  vs #1     │")
	fmt.Println("├──────────────────────┼──────────────┼──────────────┼──────────────┼────────────┤")

	for i, r := range results {
		var comparison string
		if i == 0 {
			comparison = "baseline"
		} else {
			ratio := r.TotalRPS / yourResult.TotalRPS
			if ratio >= 1 {
				comparison = fmt.Sprintf("+%.1f%%", (ratio-1)*100)
			} else {
				comparison = fmt.Sprintf("%.1f%%", (ratio-1)*100)
			}
		}
		fmt.Printf("│ %-20s │ %12s │ %12s │ %12s │ %10s │\n",
			r.Name,
			formatNumber(uint64(r.ReadRPS)),
			formatNumber(uint64(r.WriteRPS)),
			formatNumber(uint64(r.TotalRPS)),
			comparison)
	}
	fmt.Println("└──────────────────────┴──────────────┴──────────────┴──────────────┴────────────┘")

	// READ Latency table
	fmt.Println("\n┌──────────────────────┬──────────────────────────────────────────────────────────────────────────────┐")
	fmt.Println("│        STORE         │                            READ LATENCY                                     │")
	fmt.Println("│                      │     Min     │     Avg     │     P50     │     P99     │     Max      │")
	fmt.Println("├──────────────────────┼─────────────┼─────────────┼─────────────┼─────────────┼──────────────┤")

	for _, r := range results {
		min, max, avg, p50, _, p99, _, _ := r.ReadLatency.GetStats()
		fmt.Printf("│ %-20s │ %11s │ %11s │ %11s │ %11s │ %12s │\n",
			r.Name,
			formatDuration(min),
			formatDuration(avg),
			formatDuration(p50),
			formatDuration(p99),
			formatDuration(max))
	}
	fmt.Println("└──────────────────────┴─────────────┴─────────────┴─────────────┴─────────────┴──────────────┘")

	// WRITE Latency table
	fmt.Println("\n┌──────────────────────┬──────────────────────────────────────────────────────────────────────────────┐")
	fmt.Println("│        STORE         │                           WRITE LATENCY                                     │")
	fmt.Println("│                      │     Min     │     Avg     │     P50     │     P99     │     Max      │")
	fmt.Println("├──────────────────────┼─────────────┼─────────────┼─────────────┼─────────────┼──────────────┤")

	for _, r := range results {
		min, max, avg, p50, _, p99, _, _ := r.WriteLatency.GetStats()
		fmt.Printf("│ %-20s │ %11s │ %11s │ %11s │ %11s │ %12s │\n",
			r.Name,
			formatDuration(min),
			formatDuration(avg),
			formatDuration(p50),
			formatDuration(p99),
			formatDuration(max))
	}
	fmt.Println("└──────────────────────┴─────────────┴─────────────┴─────────────┴─────────────┴──────────────┘")

	// Find winners
	fmt.Println("\n" + strings.Repeat("─", 105))
	fmt.Println("📊 IN-MEMORY WINNERS")
	fmt.Println(strings.Repeat("─", 105))

	// Throughput winner
	bestThroughput := results[0]
	for _, r := range results[1:] {
		if r.TotalRPS > bestThroughput.TotalRPS {
			bestThroughput = r
		}
	}

	// Latency winner (lowest avg read)
	bestLatency := results[0]
	_, _, bestLatencyAvg, _, _, _, _, _ := bestLatency.ReadLatency.GetStats()
	for _, r := range results[1:] {
		_, _, avg, _, _, _, _, _ := r.ReadLatency.GetStats()
		if avg < bestLatencyAvg && avg > 0 {
			bestLatencyAvg = avg
			bestLatency = r
		}
	}

	fmt.Printf("🥇 Highest Throughput:  %s (%.2fM ops/sec)\n", bestThroughput.Name, bestThroughput.TotalRPS/1_000_000)
	fmt.Printf("⚡ Lowest Latency:      %s (%s avg read)\n", bestLatency.Name, formatDuration(bestLatencyAvg))

	// Compare your map vs others
	if yourResult.Name == bestThroughput.Name {
		fmt.Println("\n✅ YOUR MAP WINS on throughput!")
	} else {
		diff := (bestThroughput.TotalRPS/yourResult.TotalRPS - 1) * 100
		fmt.Printf("\n📈 %s beats your map by %.1f%% on throughput\n", bestThroughput.Name, diff)
	}

	if yourResult.Name == bestLatency.Name {
		fmt.Println("✅ YOUR MAP WINS on latency!")
	} else {
		_, _, yourAvg, _, _, _, _, _ := yourResult.ReadLatency.GetStats()
		fmt.Printf("📈 %s beats your map on latency (%s vs %s)\n",
			bestLatency.Name, formatDuration(bestLatencyAvg), formatDuration(yourAvg))
	}

	// Show HTTP vs In-Memory comparison
	fmt.Println("\n" + strings.Repeat("─", 105))
	fmt.Println("📊 HTTP vs IN-MEMORY COMPARISON")
	fmt.Println(strings.Repeat("─", 105))
	fmt.Printf("Your Map via HTTP:      ~85K ops/sec\n")
	fmt.Printf("Your Map in-memory:     %.2fM ops/sec\n", yourResult.TotalRPS/1_000_000)
	fmt.Printf("HTTP overhead:          %.0fx slower\n", yourResult.TotalRPS/85000)

	fmt.Println("\n" + strings.Repeat("═", 105))
}

func printAllResults(results []HTTPBenchmarkResult) {
	if len(results) == 0 {
		return
	}

	fmt.Println("\n" + strings.Repeat("═", 105))
	fmt.Println("                         🏆 BENCHMARK RESULTS - ALL STORES VIA HTTP")
	fmt.Println(strings.Repeat("═", 105))

	yourResult := results[0]

	// Throughput table
	fmt.Println("\n┌──────────────────────┬──────────────┬──────────────┬──────────────┬────────────┬─────────────┐")
	fmt.Println("│        STORE         │  READ ops/s  │ WRITE ops/s  │ TOTAL ops/s  │  vs #1     │   Errors    │")
	fmt.Println("├──────────────────────┼──────────────┼──────────────┼──────────────┼────────────┼─────────────┤")

	for i, r := range results {
		var comparison string
		if i == 0 {
			comparison = "baseline"
		} else {
			ratio := r.TotalRPS / yourResult.TotalRPS
			if ratio >= 1 {
				comparison = fmt.Sprintf("+%.1f%%", (ratio-1)*100)
			} else {
				comparison = fmt.Sprintf("%.1f%%", (ratio-1)*100)
			}
		}
		fmt.Printf("│ %-20s │ %12s │ %12s │ %12s │ %10s │ R:%-4d W:%-3d│\n",
			r.Name,
			formatNumber(uint64(r.ReadRPS)),
			formatNumber(uint64(r.WriteRPS)),
			formatNumber(uint64(r.TotalRPS)),
			comparison,
			r.ReadErrors,
			r.WriteErrors)
	}
	fmt.Println("└──────────────────────┴──────────────┴──────────────┴──────────────┴────────────┴─────────────┘")

	// READ Latency table
	fmt.Println("\n┌──────────────────────┬─────────────────────────────────────────────────────────────────────────┐")
	fmt.Println("│        STORE         │                          READ LATENCY                                  │")
	fmt.Println("│                      │    Min     │    Avg     │    P50     │    P99     │    Max     │")
	fmt.Println("├──────────────────────┼────────────┼────────────┼────────────┼────────────┼────────────┤")

	for _, r := range results {
		min, max, avg, p50, _, p99, _, _ := r.ReadLatency.GetStats()
		fmt.Printf("│ %-20s │ %10s │ %10s │ %10s │ %10s │ %10s │\n",
			r.Name,
			formatDuration(min),
			formatDuration(avg),
			formatDuration(p50),
			formatDuration(p99),
			formatDuration(max))
	}
	fmt.Println("└──────────────────────┴────────────┴────────────┴────────────┴────────────┴────────────┘")

	// WRITE Latency table
	fmt.Println("\n┌──────────────────────┬─────────────────────────────────────────────────────────────────────────┐")
	fmt.Println("│        STORE         │                         WRITE LATENCY                                  │")
	fmt.Println("│                      │    Min     │    Avg     │    P50     │    P99     │    Max     │")
	fmt.Println("├──────────────────────┼────────────┼────────────┼────────────┼────────────┼────────────┤")

	for _, r := range results {
		min, max, avg, p50, _, p99, _, _ := r.WriteLatency.GetStats()
		fmt.Printf("│ %-20s │ %10s │ %10s │ %10s │ %10s │ %10s │\n",
			r.Name,
			formatDuration(min),
			formatDuration(avg),
			formatDuration(p50),
			formatDuration(p99),
			formatDuration(max))
	}
	fmt.Println("└──────────────────────┴────────────┴────────────┴────────────┴────────────┴────────────┘")

	// Find winners
	fmt.Println("\n" + strings.Repeat("─", 105))
	fmt.Println("📊 WINNERS")
	fmt.Println(strings.Repeat("─", 105))

	// Throughput winner
	bestThroughput := results[0]
	for _, r := range results[1:] {
		if r.TotalRPS > bestThroughput.TotalRPS {
			bestThroughput = r
		}
	}

	// Latency winner (lowest avg read)
	bestLatency := results[0]
	_, _, bestLatencyAvg, _, _, _, _, _ := bestLatency.ReadLatency.GetStats()
	for _, r := range results[1:] {
		_, _, avg, _, _, _, _, _ := r.ReadLatency.GetStats()
		if avg < bestLatencyAvg && avg > 0 {
			bestLatencyAvg = avg
			bestLatency = r
		}
	}

	fmt.Printf("🥇 Highest Throughput:  %s (%.0f ops/sec)\n", bestThroughput.Name, bestThroughput.TotalRPS)
	fmt.Printf("⚡ Lowest Latency:      %s (%s avg read)\n", bestLatency.Name, formatDuration(bestLatencyAvg))

	// Compare your map vs others
	if yourResult.Name == bestThroughput.Name {
		fmt.Println("\n✅ YOUR MAP WINS on throughput!")
	} else {
		diff := (bestThroughput.TotalRPS/yourResult.TotalRPS - 1) * 100
		fmt.Printf("\n📈 %s beats your map by %.1f%% on throughput\n", bestThroughput.Name, diff)
	}

	if yourResult.Name == bestLatency.Name {
		fmt.Println("✅ YOUR MAP WINS on latency!")
	} else {
		_, _, yourAvg, _, _, _, _, _ := yourResult.ReadLatency.GetStats()
		fmt.Printf("📈 %s beats your map on latency (%s vs %s)\n",
			bestLatency.Name, formatDuration(bestLatencyAvg), formatDuration(yourAvg))
	}

	fmt.Println("\n" + strings.Repeat("═", 105))
}
