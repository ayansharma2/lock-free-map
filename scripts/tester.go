package main

import (
	"bytes"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

/* =========================
   Config
========================= */

const (
	baseURL     = "http://localhost:8080"
	port        = 8080
	numKeys     = 1_000_000
	numReadOps  = 500_000 // Separate read operations
	numWriteOps = 500_000 // Separate write operations
	numWorkers  = 1_000
	valueSize   = 50
	dataFile    = "testdata.gob"
)

/* =========================
   Types
========================= */

type TestData struct {
	Keys   []string
	Values map[string]string
}

type SetRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type GetResponse struct {
	Value string `json:"value"`
}

type TestResult struct {
	operation string
	duration  time.Duration
	success   bool
}

type Sample struct {
	Time time.Time
	CPU  float64 // %
	RSS  uint64  // bytes
}

/* =========================
   HTTP Client
========================= */

var client = &http.Client{
	Timeout: 5 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        200,
		MaxIdleConnsPerHost: 200,
	},
}

/* =========================
   Globals
========================= */

var (
	samples   []Sample
	samplesMu sync.Mutex
)

/* =========================
   Utilities
========================= */

func randomString(n int) string {
	const chars = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, n)
	for i := range b {
		b[i] = chars[rand.Intn(len(chars))]
	}
	return string(b)
}

/* =========================
   Persistent Test Data
========================= */

func loadOrGenerateData() *TestData {
	if f, err := os.Open(dataFile); err == nil {
		defer f.Close()
		var d TestData
		if gob.NewDecoder(f).Decode(&d) == nil {
			fmt.Println("✅ Loaded test data from disk")
			return &d
		}
	}

	fmt.Println("Generating test data...")
	start := time.Now()

	d := &TestData{
		Keys:   make([]string, numKeys),
		Values: make(map[string]string, numKeys),
	}

	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("key_%d", i)
		d.Keys[i] = k
		d.Values[k] = randomString(valueSize)
	}

	fmt.Printf("Generated in %.2fs\n", time.Since(start).Seconds())

	f, _ := os.Create(dataFile)
	defer f.Close()
	gob.NewEncoder(f).Encode(d)

	return d
}

/* =========================
   PID Detection
========================= */

func findPIDByPort(port int) (int, error) {
	var cmd string

	switch runtime.GOOS {
	case "darwin":
		cmd = fmt.Sprintf("lsof -nP -iTCP:%d -sTCP:LISTEN", port)
	case "linux":
		cmd = fmt.Sprintf("ss -ltnp '( sport = :%d )'", port)
	case "windows":
		cmd = fmt.Sprintf("netstat -ano | findstr :%d", port)
	default:
		return 0, fmt.Errorf("unsupported OS")
	}

	out, err := exec.Command("sh", "-c", cmd).Output()
	if err != nil {
		return 0, err
	}

	for _, f := range strings.Fields(string(out)) {
		if pid, err := strconv.Atoi(strings.Trim(f, "pid=,()")); err == nil {
			return pid, nil
		}
	}

	return 0, fmt.Errorf("PID not found")
}

/* =========================
   Resource Monitoring
========================= */

func monitorService(pid int, stop <-chan struct{}) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-stop:
			return
		case <-ticker.C:
			cpu, rss, err := readProcessStats(pid)
			if err != nil {
				continue
			}
			samplesMu.Lock()
			samples = append(samples, Sample{
				Time: time.Now(),
				CPU:  cpu,
				RSS:  rss,
			})
			samplesMu.Unlock()
		}
	}
}

func readProcessStats(pid int) (float64, uint64, error) {
	out, err := exec.Command(
		"ps", "-p", strconv.Itoa(pid), "-o", "%cpu=,rss=",
	).Output()
	if err != nil {
		return 0, 0, err
	}

	f := strings.Fields(strings.TrimSpace(string(out)))
	if len(f) < 2 {
		return 0, 0, fmt.Errorf("invalid ps output")
	}

	cpu, _ := strconv.ParseFloat(f[0], 64)
	rssKB, _ := strconv.ParseUint(f[1], 10, 64)

	return cpu, rssKB * 1024, nil
}

/* =========================
   HTTP Ops
========================= */

func setValue(k, v string) TestResult {
	start := time.Now()
	body, _ := json.Marshal(SetRequest{k, v})
	resp, err := client.Post(baseURL+"/set", "application/json", bytes.NewBuffer(body))
	d := time.Since(start)

	if err != nil {
		return TestResult{"SET", d, false}
	}
	defer resp.Body.Close()
	io.ReadAll(resp.Body)

	return TestResult{"SET", d, resp.StatusCode == 200}
}

func getValue(k string) (TestResult, string) {
	start := time.Now()
	resp, err := client.Get(baseURL + "/get?key=" + k)
	d := time.Since(start)

	if err != nil {
		return TestResult{"GET", d, false}, ""
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		io.ReadAll(resp.Body)
		return TestResult{"GET", d, false}, ""
	}

	var r GetResponse
	json.NewDecoder(resp.Body).Decode(&r)
	return TestResult{"GET", d, true}, r.Value
}

/* =========================
   Tests
========================= */

func testAccuracy(d *TestData) bool {
	fmt.Println("\n=== Accuracy Test ===")
	for i := 0; i < 100; i++ {
		k := d.Keys[i]
		setValue(k, d.Values[k])
	}
	for i := 0; i < 100; i++ {
		k := d.Keys[i]
		_, v := getValue(k)
		if v != d.Values[k] {
			return false
		}
	}
	fmt.Println("✅ Passed")
	return true
}

func testPerformance(d *TestData) {
	fmt.Println("\n=== Performance Test ===")
	fmt.Printf("Running %d READ and %d WRITE operations in parallel\n", numReadOps, numWriteOps)

	results := make([]TestResult, 0, numReadOps+numWriteOps)
	resultsMu := sync.Mutex{}

	// Create separate channels for reads and writes
	readOps := make(chan struct{}, numReadOps)
	writeOps := make(chan struct{}, numWriteOps)

	for i := 0; i < numReadOps; i++ {
		readOps <- struct{}{}
	}
	close(readOps)

	for i := 0; i < numWriteOps; i++ {
		writeOps <- struct{}{}
	}
	close(writeOps)

	start := time.Now()
	wg := sync.WaitGroup{}

	// Spawn workers for READ operations
	for i := 0; i < numWorkers/2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]TestResult, 0, numReadOps/numWorkers)
			for range readOps {
				k := d.Keys[rand.Intn(len(d.Keys))]
				r, _ := getValue(k)
				local = append(local, r)
			}
			resultsMu.Lock()
			results = append(results, local...)
			resultsMu.Unlock()
		}()
	}

	// Spawn workers for WRITE operations
	for i := 0; i < numWorkers/2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]TestResult, 0, numWriteOps/numWorkers)
			for range writeOps {
				k := d.Keys[rand.Intn(len(d.Keys))]
				r := setValue(k, d.Values[k])
				local = append(local, r)
			}
			resultsMu.Lock()
			results = append(results, local...)
			resultsMu.Unlock()
		}()
	}

	wg.Wait()
	elapsed := time.Since(start)

	fmt.Printf("Completed in %.2fs\n", elapsed.Seconds())
	fmt.Printf("Total throughput: %.2f ops/sec\n",
		float64(numReadOps+numWriteOps)/elapsed.Seconds())

	var gets, sets []TestResult
	for _, r := range results {
		if r.operation == "GET" {
			gets = append(gets, r)
		} else {
			sets = append(sets, r)
		}
	}

	printStats("GET", gets)
	printStats("SET", sets)
}

/* =========================
   Request Stats
========================= */

func printStats(op string, results []TestResult) {
	if len(results) == 0 {
		return
	}

	var durs []time.Duration
	success := 0

	for _, r := range results {
		if r.success {
			success++
			durs = append(durs, r.duration)
		}
	}

	sort.Slice(durs, func(i, j int) bool {
		return durs[i] < durs[j]
	})

	fmt.Printf("\n%s operations: %d\n", op, len(results))
	fmt.Printf("Success rate: %.1f%%\n",
		float64(success)/float64(len(results))*100)

	if len(durs) == 0 {
		return
	}

	var total time.Duration
	for _, d := range durs {
		total += d
	}

	p50 := durs[len(durs)/2]
	p95 := durs[int(float64(len(durs))*0.95)]
	p99 := durs[int(float64(len(durs))*0.99)]

	fmt.Printf("Avg latency: %.2fms\n",
		float64(total.Microseconds())/float64(len(durs))/1000)
	fmt.Printf("P50 latency: %.2fms\n", float64(p50.Microseconds())/1000)
	fmt.Printf("P95 latency: %.2fms\n", float64(p95.Microseconds())/1000)
	fmt.Printf("P99 latency: %.2fms\n", float64(p99.Microseconds())/1000)
}

/* =========================
   Graphs + CSV
========================= */

func writeCSV(name string, values []float64) {
	f, _ := os.Create(name)
	defer f.Close()
	fmt.Fprintln(f, "time_sec,value")

	start := samples[0].Time
	for i, s := range samples {
		t := s.Time.Sub(start).Seconds()
		fmt.Fprintf(f, "%.1f,%.2f\n", t, values[i])
	}
}

func printGraph(title, unit string, values []float64) {
	const width, height = 40, 10

	min, max := values[0], values[0]
	for _, v := range values {
		if v < min {
			min = v
		}
		if v > max {
			max = v
		}
	}

	fmt.Printf("\n%s\n\n", title)

	for y := height; y >= 0; y-- {
		level := min + (max-min)*float64(y)/height
		fmt.Printf("%6.1f %s | ", level, unit)
		for _, v := range values {
			if v >= level {
				fmt.Print("█")
			} else {
				fmt.Print(" ")
			}
		}
		fmt.Println()
	}

	fmt.Println("        +" + strings.Repeat("-", width))
	fmt.Println("          start" + strings.Repeat(" ", width-10) + "end")
}

/* =========================
   Main
========================= */

func main() {
	rand.Seed(time.Now().UnixNano())

	pid, err := findPIDByPort(port)
	stop := make(chan struct{})

	if err == nil {
		fmt.Printf("✅ Monitoring service PID %d (port %d)\n", pid, port)
		go monitorService(pid, stop)
	}

	data := loadOrGenerateData()

	if testAccuracy(data) {
		testPerformance(data)
	}

	time.Sleep(2 * time.Second)
	close(stop)

	samplesMu.Lock()
	defer samplesMu.Unlock()

	fmt.Println("\n=== Service Resource Usage ===")

	if len(samples) == 0 {
		fmt.Println("⚠️  No samples collected")
		return
	}

	var cpuVals, memVals []float64
	var totalCPU float64
	var maxRSS uint64

	for _, s := range samples {
		totalCPU += s.CPU
		cpuVals = append(cpuVals, s.CPU)
		memVals = append(memVals, float64(s.RSS)/1024/1024)
		if s.RSS > maxRSS {
			maxRSS = s.RSS
		}
	}

	fmt.Printf("Avg CPU: %.2f%%\n", totalCPU/float64(len(samples)))
	fmt.Printf("Max RSS: %.2f MB\n", float64(maxRSS)/1024/1024)

	printGraph("CPU Usage Over Time", "%", cpuVals)
	printGraph("Memory Usage Over Time", "MB", memVals)

	writeCSV("cpu.csv", cpuVals)
	writeCSV("memory.csv", memVals)

	fmt.Println("\n📈 cpu.csv and memory.csv written")
}
