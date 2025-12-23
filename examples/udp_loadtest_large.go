package main

import (
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	blazecache "github.com/blazecache/client"
)

func main() {
	serverAddrStr := os.Getenv("SERVER_ADDR")
	if serverAddrStr == "" {
		serverAddrStr = "127.0.0.1:6793"
	}
	servers := []string{}
	for _, s := range splitAndTrim(serverAddrStr, ",") {
		if s != "" {
			servers = append(servers, s)
		}
	}
	if len(servers) == 0 {
		servers = []string{"127.0.0.1:6793"}
	}

	numOps := getEnvInt("NUM_OPS", 1000)
	numWorkers := getEnvInt("NUM_WORKERS", 10)
	valueSize := getEnvInt("VALUE_SIZE", 1048576)      // 1 MB default
	maxValueSize := getEnvInt("MAX_VALUE_SIZE", 104857600) // 100 MB max

	fmt.Printf("=== Go UDP Load Test (Large Values) ===\n")
	fmt.Printf("Servers: %v\n", servers)
	fmt.Printf("Operations: %d\n", numOps)
	fmt.Printf("Workers: %d\n", numWorkers)
	fmt.Printf("Value size: %d bytes (%.2f MB)\n", valueSize, float64(valueSize)/1048576.0)
	fmt.Printf("Max value size: %d bytes (%.2f MB)\n\n", maxValueSize, float64(maxValueSize)/1048576.0)

	// Verify connection
	testClient, err := blazecache.NewUDPClient(servers[0])
	if err != nil {
		log.Fatalf("Failed to create UDP client: %v", err)
	}
	defer testClient.Close()

	if err := testClient.Ping(); err != nil {
		log.Fatalf("Server connection failed: %v", err)
	}
	fmt.Println("✓ Server connection verified\n")

	start := time.Now()
	var totalSuccess int64
	var totalErrors int64
	var wg sync.WaitGroup

	opsPerWorker := numOps / numWorkers
	remainder := numOps % numWorkers

	for workerID := 0; workerID < numWorkers; workerID++ {
		ops := opsPerWorker
		if workerID < remainder {
			ops++
		}

		server := servers[workerID%len(servers)]
		wg.Add(1)
		go func(id int, numOps int, srv string) {
			defer wg.Done()

			client, err := blazecache.NewUDPClient(srv)
			if err != nil {
				atomic.AddInt64(&totalErrors, int64(numOps*2))
				return
			}
			defer client.Close()

			for i := 0; i < numOps; i++ {
				// Vary value size up to maxValueSize
				currentValueSize := valueSize
				if maxValueSize > valueSize {
					currentValueSize = valueSize + ((i * (maxValueSize - valueSize)) / numOps)
				}

				key := fmt.Sprintf("go-key-%d-%d", id, i)
				value := make([]byte, currentValueSize)
				for j := range value {
					value[j] = byte((id + i + j) % 256)
				}

				// PUT
				if err := client.Set(key, value, 3600); err != nil {
					atomic.AddInt64(&totalErrors, 1)
					continue
				}

				// GET
				retrieved, err := client.Get(key)
				if err != nil {
					atomic.AddInt64(&totalErrors, 1)
				} else if len(retrieved) == currentValueSize {
					atomic.AddInt64(&totalSuccess, 1)
				} else {
					atomic.AddInt64(&totalErrors, 1)
				}
			}
		}(workerID, ops, server)
	}

	wg.Wait()
	elapsed := time.Since(start)

	totalOps := totalSuccess + totalErrors
	rps := float64(totalSuccess) / elapsed.Seconds()

	fmt.Println("\n=== Results ===")
	fmt.Printf("Duration: %v\n", elapsed)
	fmt.Printf("Total operations: %d\n", totalOps)
	fmt.Printf("Successful: %d (%.2f%%)\n", totalSuccess, float64(totalSuccess)/float64(totalOps)*100.0)
	fmt.Printf("Errors: %d (%.2f%%)\n", totalErrors, float64(totalErrors)/float64(totalOps)*100.0)
	fmt.Printf("Throughput: %.2f ops/sec\n", rps)
}

func getEnvInt(key string, defaultValue int) int {
	if val := os.Getenv(key); val != "" {
		var result int
		if _, err := fmt.Sscanf(val, "%d", &result); err == nil {
			return result
		}
	}
	return defaultValue
}

func splitAndTrim(s, sep string) []string {
	parts := []string{}
	for _, p := range strings.Split(s, sep) {
		trimmed := strings.TrimSpace(p)
		if trimmed != "" {
			parts = append(parts, trimmed)
		}
	}
	if len(parts) == 0 {
		parts = []string{s}
	}
	return parts
}

