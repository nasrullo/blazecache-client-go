package main

import (
	"flag"
	"fmt"
	"log"

	blazecache "github.com/blazecache/client"
)

func main() {
	serverAddr := flag.String("server", "127.0.0.1:8444", "QUIC server address")
	flag.Parse()

	fmt.Printf("=== Testing Go QUIC Client ===\n")
	fmt.Printf("Server: %s\n\n", *serverAddr)

	// Create QUIC client
	quicClient, err := blazecache.NewQUICClient(*serverAddr)
	if err != nil {
		log.Fatalf("Failed to create QUIC client: %v", err)
	}
	defer quicClient.Close()

	// Test PING
	fmt.Println("1. Testing PING...")
	err = quicClient.Ping()
	if err != nil {
		log.Fatalf("PING failed: %v", err)
	}
	fmt.Println("   ✓ PING successful")

	// Test PUT
	fmt.Println("\n2. Testing PUT...")
	testKey := "test-key-quic"
	testValue := []byte("test-value-quic")
	err = quicClient.Set(testKey, testValue, 3600)
	if err != nil {
		log.Fatalf("PUT failed: %v", err)
	}
	fmt.Printf("   ✓ PUT successful: key=%s, value=%s\n", testKey, string(testValue))

	// Test GET
	fmt.Println("\n3. Testing GET...")
	retrievedValue, err := quicClient.Get(testKey)
	if err != nil {
		log.Fatalf("GET failed: %v", err)
	}
	if string(retrievedValue) != string(testValue) {
		log.Fatalf("GET value mismatch: expected %s, got %s", string(testValue), string(retrievedValue))
	}
	fmt.Printf("   ✓ GET successful: value=%s\n", string(retrievedValue))

	// Test DELETE
	fmt.Println("\n4. Testing DELETE...")
	err = quicClient.Delete(testKey)
	if err != nil {
		log.Fatalf("DELETE failed: %v", err)
	}
	fmt.Println("   ✓ DELETE successful")

	// Verify deletion
	fmt.Println("\n5. Verifying deletion...")
	_, err = quicClient.Get(testKey)
	if err == nil {
		log.Fatalf("GET should have failed after DELETE")
	}
	fmt.Printf("   ✓ Key deleted (GET returned error: %v)\n", err)

	fmt.Println("\n✅ All QUIC client tests passed!")
}

