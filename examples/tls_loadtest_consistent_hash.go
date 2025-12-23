package main

import (
	"flag"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	blazecache "github.com/blazecache/client"
)

func main() {
	serversStr := flag.String("servers", "127.0.0.1:8443", "Comma-separated list of TLS TCP server addresses")
	numOps := flag.Int("ops", 10000, "Number of operations")
	numWorkers := flag.Int("workers", 10, "Number of concurrent workers")
	valueSize := flag.Int("value-size", 1024, "Value size in bytes")
	flag.Parse()

	servers := strings.Split(*serversStr, ",")
	for i := range servers {
		servers[i] = strings.TrimSpace(servers[i])
	}

	fmt.Printf("🚀 TLS TCP Load Test (Consistent Hashing)\n")
	fmt.Printf("==========================================\n")
	fmt.Printf("Servers: %s\n", *serversStr)
	fmt.Printf("Operations: %d\n", *numOps)
	fmt.Printf("Workers: %d\n", *numWorkers)
	fmt.Printf("Value size: %d bytes\n\n", *valueSize)

	// Connect and verify servers are ready
	fmt.Println("Connecting to servers...")
	testClient, err := blazecache.NewTLSInsecure(servers...)
	if err != nil {
		log.Fatalf("Failed to create TLS client: %v", err)
	}

	// Enable consistent hashing
	testClient.Client.WithStrategy(blazecache.ConsistentHashing)

	if err := testClient.Ping(); err != nil {
		log.Fatalf("Server connection failed: %v", err)
	}
	fmt.Println("✓ Connected\n")

	// Test 1: Concurrent PUT operations
	fmt.Println("📊 Test 1: Concurrent PUT Operations")
	putStart := time.Now()
	var putSuccess, putErrors uint64
	opsPerWorker := *numOps / *numWorkers

	var wg sync.WaitGroup
	for workerID := 0; workerID < *numWorkers; workerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client, err := blazecache.NewTLSInsecure(servers...)
			if err != nil {
				atomic.AddUint64(&putErrors, uint64(opsPerWorker))
				return
			}

			// Enable consistent hashing
			client.Client.WithStrategy(blazecache.ConsistentHashing)

			value := make([]byte, *valueSize)
			for i := 0; i < *valueSize; i++ {
				value[i] = byte(id)
			}

			for i := 0; i < opsPerWorker; i++ {
				key := fmt.Sprintf("key-%d-%d", id, i)
				item := &blazecache.Item{Key: key, Value: value}
				if err := client.Set(item); err != nil {
					atomic.AddUint64(&putErrors, 1)
				} else {
					atomic.AddUint64(&putSuccess, 1)
				}
			}
		}(workerID)
	}
	wg.Wait()

	putDuration := time.Since(putStart)
	putSuccessCount := atomic.LoadUint64(&putSuccess)
	putErrorCount := atomic.LoadUint64(&putErrors)
	putThroughput := float64(putSuccessCount) / putDuration.Seconds()

	fmt.Printf("  Duration: %.2fs\n", putDuration.Seconds())
	fmt.Printf("  Successful: %d\n", putSuccessCount)
	fmt.Printf("  Errors: %d\n", putErrorCount)
	fmt.Printf("  Throughput: %.2f ops/s\n\n", putThroughput)

	// Test 2: Concurrent GET operations
	fmt.Println("📊 Test 2: Concurrent GET Operations")
	getStart := time.Now()
	var getSuccess, getErrors, getMisses uint64

	wg = sync.WaitGroup{}
	for workerID := 0; workerID < *numWorkers; workerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client, err := blazecache.NewTLSInsecure(servers...)
			if err != nil {
				atomic.AddUint64(&getErrors, uint64(opsPerWorker))
				return
			}

			// Enable consistent hashing
			client.Client.WithStrategy(blazecache.ConsistentHashing)

			for i := 0; i < opsPerWorker; i++ {
				key := fmt.Sprintf("key-%d-%d", id, i)
				item, err := client.Get(key)
				if err != nil {
					if err == blazecache.ErrNotFound {
						atomic.AddUint64(&getMisses, 1)
					} else {
						atomic.AddUint64(&getErrors, 1)
					}
				} else if item != nil {
					atomic.AddUint64(&getSuccess, 1)
				} else {
					atomic.AddUint64(&getMisses, 1)
				}
			}
		}(workerID)
	}
	wg.Wait()

	getDuration := time.Since(getStart)
	getSuccessCount := atomic.LoadUint64(&getSuccess)
	getErrorCount := atomic.LoadUint64(&getErrors)
	getMissCount := atomic.LoadUint64(&getMisses)
	getThroughput := float64(getSuccessCount) / getDuration.Seconds()

	fmt.Printf("  Duration: %.2fs\n", getDuration.Seconds())
	fmt.Printf("  Successful: %d\n", getSuccessCount)
	fmt.Printf("  Misses: %d\n", getMissCount)
	fmt.Printf("  Errors: %d\n", getErrorCount)
	fmt.Printf("  Throughput: %.2f ops/s\n\n", getThroughput)

	// Test 3: Mixed Workload (60% GET, 30% PUT, 10% DELETE)
	fmt.Println("📊 Test 3: Mixed Workload (60% GET, 30% PUT, 10% DELETE)")
	mixedStart := time.Now()
	var mixedSuccess, mixedErrors uint64

	wg = sync.WaitGroup{}
	for workerID := 0; workerID < *numWorkers; workerID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			client, err := blazecache.NewTLSInsecure(servers...)
			if err != nil {
				atomic.AddUint64(&mixedErrors, uint64(opsPerWorker))
				return
			}

			// Enable consistent hashing
			client.Client.WithStrategy(blazecache.ConsistentHashing)

			value := make([]byte, *valueSize)
			for i := 0; i < *valueSize; i++ {
				value[i] = byte(id)
			}

			for i := 0; i < opsPerWorker; i++ {
				key := fmt.Sprintf("key-mixed-%d-%d", id, i)
				opType := (i * 10) % 10

				var err error
				if opType < 6 {
					// GET (60%)
					_, err = client.Get(key)
					if err == blazecache.ErrNotFound {
						err = nil // Not found is not an error
					}
				} else if opType < 9 {
					// PUT (30%)
					item := &blazecache.Item{Key: key, Value: value}
					err = client.Set(item)
				} else {
					// DELETE (10%)
					err = client.Delete(key)
					if err == blazecache.ErrNotFound {
						err = nil // Not found is not an error for DELETE
					}
				}

				if err != nil {
					atomic.AddUint64(&mixedErrors, 1)
				} else {
					atomic.AddUint64(&mixedSuccess, 1)
				}
			}
		}(workerID)
	}
	wg.Wait()

	mixedDuration := time.Since(mixedStart)
	mixedSuccessCount := atomic.LoadUint64(&mixedSuccess)
	mixedErrorCount := atomic.LoadUint64(&mixedErrors)
	mixedThroughput := float64(mixedSuccessCount) / mixedDuration.Seconds()

	fmt.Printf("  Duration: %.2fs\n", mixedDuration.Seconds())
	fmt.Printf("  Successful: %d\n", mixedSuccessCount)
	fmt.Printf("  Errors: %d\n", mixedErrorCount)
	fmt.Printf("  Throughput: %.2f ops/s\n\n", mixedThroughput)

	fmt.Println("✅ Load test completed!")

	fmt.Println("\nSummary:")
	fmt.Printf("  PUT throughput: %.2f ops/s\n", putThroughput)
	fmt.Printf("  GET throughput: %.2f ops/s\n", getThroughput)
	fmt.Printf("  Mixed throughput: %.2f ops/s\n", mixedThroughput)
}

