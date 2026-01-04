package main

import (
	"custommap/map/service"
	"fmt"
	"sync"
	"time"
)

// Minimal test to expose the async resize race condition
func main() {
	fmt.Println("═══════════════════════════════════════════════════════════")
	fmt.Println("        🔬 MINIMAL ASYNC RESIZE RACE DEBUG")
	fmt.Println("═══════════════════════════════════════════════════════════")

	// Run multiple iterations to catch the race
	for iteration := 1; iteration <= 50; iteration++ {
		fmt.Printf("\n━━━ Iteration %d ━━━\n", iteration)

		m := service.NewImpl[string]()

		// Track all keys we write
		var mu sync.Mutex
		writtenKeys := make(map[string]string)

		// Write enough keys to trigger resize (8 -> 16 -> 32)
		// With 8 buckets and threshold of 8 items per bucket, we need ~64 items to trigger first resize
		numKeys := 100

		var wg sync.WaitGroup

		// Use multiple writers to increase chance of race
		numWriters := 4
		keysPerWriter := numKeys / numWriters

		fmt.Printf("Writing %d keys with %d concurrent writers...\n", numKeys, numWriters)

		for w := 0; w < numWriters; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				start := workerID * keysPerWriter
				end := start + keysPerWriter

				for i := start; i < end; i++ {
					key := fmt.Sprintf("key_%03d", i)
					value := fmt.Sprintf("value_%d_from_worker_%d", i, workerID)

					// Log before write
					fmt.Printf("[W%d] PUT key=%s\n", workerID, key)

					m.Put(key, value)

					// Track what we wrote
					mu.Lock()
					writtenKeys[key] = value
					mu.Unlock()

					// Small sleep to spread out writes and increase race window
					time.Sleep(100 * time.Microsecond)
				}
			}(w)
		}

		wg.Wait()
		fmt.Println("All writes complete.")

		// Small delay to let any pending resize goroutines finish
		time.Sleep(100 * time.Millisecond)

		// Now verify all keys
		fmt.Printf("Verifying %d keys...\n", len(writtenKeys))

		missing := []string{}
		wrong := []string{}

		for key, expectedValue := range writtenKeys {
			gotValue, err := m.Get(key)
			if err != nil {
				missing = append(missing, key)
				fmt.Printf("  ❌ MISSING: key=%s (expected=%s)\n", key, expectedValue)
			} else if gotValue != expectedValue {
				wrong = append(wrong, key)
				fmt.Printf("  ❌ WRONG: key=%s expected=%s got=%s\n", key, expectedValue, gotValue)
			}
		}

		if len(missing) == 0 && len(wrong) == 0 {
			fmt.Printf("  ✅ All %d keys verified!\n", len(writtenKeys))
		} else {
			fmt.Printf("  ❌ FAILURES: %d missing, %d wrong values\n", len(missing), len(wrong))

			// Debug: print what buckets the missing keys should be in
			if len(missing) > 0 {
				fmt.Println("\n  Missing keys analysis:")
				for _, key := range missing {
					fmt.Printf("    key=%s\n", key)
				}
			}
			break // Stop on first failure to analyze
		}
	}
}
