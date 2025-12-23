package main

import (
	"fmt"
	"log"
	"os"

	"github.com/blazecache/client"
)

func main() {
	serverAddr := "localhost:6784"
	if len(os.Args) > 1 {
		serverAddr = os.Args[1]
	}

	fmt.Println("=== Testing Go Client - All Commands ===")
	fmt.Printf("Connecting to server at %s...\n\n", serverAddr)

	// Create client
	c, err := blazecache.New(serverAddr)
	if err != nil {
		log.Fatalf("Failed to create client: %v", err)
	}
	fmt.Println("✓ Connected\n")

	// Test PING
	fmt.Println("1. Testing PING...")
	if err := c.Ping(); err != nil {
		fmt.Printf("   ✗ PING failed: %v\n", err)
	} else {
		fmt.Println("   ✓ PING successful")
	}

	// Test PUT
	fmt.Println("\n2. Testing PUT...")
	item1 := &blazecache.Item{
		Key:   "test-key-1",
		Value: []byte("test-value-1"),
	}
	if err := c.Set(item1); err != nil {
		fmt.Printf("   ✗ PUT failed (key: test-key-1): %v\n", err)
	} else {
		fmt.Println("   ✓ PUT successful (key: test-key-1)")
	}

	item2 := &blazecache.Item{
		Key:   "test-key-2",
		Value: []byte("test-value-2"),
	}
	if err := c.Set(item2); err != nil {
		fmt.Printf("   ✗ PUT failed (key: test-key-2): %v\n", err)
	} else {
		fmt.Println("   ✓ PUT successful (key: test-key-2)")
	}

	// Test GET
	fmt.Println("\n3. Testing GET...")
	result, err := c.Get("test-key-1")
	if err != nil {
		fmt.Printf("   ✗ GET failed: %v\n", err)
	} else if result == nil {
		fmt.Println("   ✗ GET returned nil")
	} else {
		valueStr := string(result.Value)
		if valueStr == "test-value-1" {
			fmt.Printf("   ✓ GET successful (key: test-key-1, value: %s)\n", valueStr)
		} else {
			fmt.Printf("   ✗ GET value mismatch: expected 'test-value-1', got '%s'\n", valueStr)
		}
	}

	_, err = c.Get("nonexistent-key")
	if err == nil {
		fmt.Println("   ✗ GET should have failed for nonexistent key")
	} else {
		fmt.Println("   ✓ GET correctly returned error for nonexistent key")
	}

	// Test DELETE
	fmt.Println("\n4. Testing DELETE...")
	err = c.Delete("test-key-1")
	if err != nil {
		fmt.Printf("   ✗ DELETE failed: %v\n", err)
	} else {
		fmt.Println("   ✓ DELETE successful (key: test-key-1)")
	}

	// Verify DELETE worked
	_, err = c.Get("test-key-1")
	if err == nil {
		fmt.Println("   ✗ GET after DELETE should have failed")
	} else {
		fmt.Println("   ✓ GET after DELETE correctly returned error")
	}

	// Test STATS
	fmt.Println("\n5. Testing STATS...")
	stats, err := c.Stats()
	if err != nil {
		fmt.Printf("   ✗ STATS failed: %v\n", err)
	} else {
		fmt.Println("   ✓ STATS successful")
		fmt.Printf("   Stats JSON: %s\n", stats)
	}

	// Test large value
	fmt.Println("\n6. Testing additional operations...")
	largeValue := make([]byte, 1024)
	for i := range largeValue {
		largeValue[i] = byte(i % 256)
	}
	largeItem := &blazecache.Item{
		Key:   "large-key",
		Value: largeValue,
	}
	if err := c.Set(largeItem); err != nil {
		fmt.Printf("   ✗ PUT large value failed: %v\n", err)
	} else {
		fmt.Println("   ✓ PUT large value successful (1KB)")
	}

	fmt.Println("\n=== All Go Client Tests Complete ===")
}
