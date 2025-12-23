package blazecache

import (
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"sync"
)

// quicConsistentHashRing is a consistent hash ring for QUIC multi-client
type quicConsistentHashRing struct {
	sortedHashes  []uint64 // sorted hash values for binary search
	serverIndices []int    // parallel array: index into servers array for each hash
	servers       []string // server addresses (no duplication)
	replicas      int
}

// QUICMultiClient manages multiple QUIC connections with consistent hashing
// Connections are reused across multiple operations for better performance
type QUICMultiClient struct {
	clients    map[string]*QUICClient // server -> client (reused connections)
	servers    []string
	hashRing   *quicConsistentHashRing
	mu         sync.RWMutex
}

// NewQUICMultiClient creates a new multi-server QUIC client with consistent hashing
func NewQUICMultiClient(servers ...string) (*QUICMultiClient, error) {
	if len(servers) == 0 {
		return nil, errors.New("at least one server required")
	}

	clients := make(map[string]*QUICClient)
	for _, server := range servers {
		client, err := NewQUICClient(server)
		if err != nil {
			// Close already created clients
			for _, c := range clients {
				c.Close()
			}
			return nil, fmt.Errorf("failed to connect to %s: %w", server, err)
		}
		clients[server] = client
	}

	mc := &QUICMultiClient{
		clients:  clients,
		servers:  servers,
		hashRing: nil,
	}
	mc.rebuildHashRing()

	return mc, nil
}

// rebuildHashRing builds the consistent hash ring
func (mc *QUICMultiClient) rebuildHashRing() {
	ring := &quicConsistentHashRing{
		sortedHashes:  make([]uint64, 0),
		serverIndices: make([]int, 0),
		servers:       make([]string, len(mc.servers)),
		replicas:      150, // Match Rust client
	}

	// Copy servers to ring's server array
	copy(ring.servers, mc.servers)

	// Build hash entries (hash, serverIndex pairs)
	type hashEntry struct {
		hash      uint64
		serverIdx int
	}
	entries := make([]hashEntry, 0, len(mc.servers)*ring.replicas)

	for serverIdx, server := range mc.servers {
		for i := 0; i < ring.replicas; i++ {
			virtualID := fmt.Sprintf("%s-%d", server, i)
			hash := quicFnvHash64(virtualID)
			entries = append(entries, hashEntry{hash: hash, serverIdx: serverIdx})
		}
	}

	// Sort by hash value
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].hash < entries[j].hash
	})

	// Build parallel arrays
	ring.sortedHashes = make([]uint64, len(entries))
	ring.serverIndices = make([]int, len(entries))
	for i, entry := range entries {
		ring.sortedHashes[i] = entry.hash
		ring.serverIndices[i] = entry.serverIdx
	}

	mc.mu.Lock()
	mc.hashRing = ring
	mc.mu.Unlock()
}

// quicFnvHash64 computes FNV-1a hash
func quicFnvHash64(input string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(input))
	return h.Sum64()
}

// selectServer selects a server using consistent hashing
func (mc *QUICMultiClient) selectServer(key string) string {
	mc.mu.RLock()
	ring := mc.hashRing
	mc.mu.RUnlock()

	if ring == nil || len(ring.sortedHashes) == 0 {
		// Fallback to first server
		return mc.servers[0]
	}

	keyHash := quicFnvHash64(key)

	// Binary search for first hash >= keyHash
	idx := sort.Search(len(ring.sortedHashes), func(i int) bool {
		return ring.sortedHashes[i] >= keyHash
	})

	// If no hash >= keyHash, wrap around to first
	if idx >= len(ring.sortedHashes) {
		idx = 0
	}

	// Direct array access
	serverIdx := ring.serverIndices[idx]
	return ring.servers[serverIdx]
}

// Ping sends a PING to the first server
func (mc *QUICMultiClient) Ping() error {
	if len(mc.servers) == 0 {
		return errors.New("no servers available")
	}
	client := mc.clients[mc.servers[0]]
	return client.Ping()
}

// Get retrieves a value using consistent hashing
func (mc *QUICMultiClient) Get(key string) ([]byte, error) {
	server := mc.selectServer(key)
	client := mc.clients[server]
	return client.Get(key)
}

// Set stores a value using consistent hashing
func (mc *QUICMultiClient) Set(key string, value []byte, ttl uint32) error {
	server := mc.selectServer(key)
	client := mc.clients[server]
	return client.Set(key, value, ttl)
}

// Delete removes a key using consistent hashing
func (mc *QUICMultiClient) Delete(key string) error {
	server := mc.selectServer(key)
	client := mc.clients[server]
	return client.Delete(key)
}

// Stats retrieves stats from the first server
func (mc *QUICMultiClient) Stats() (string, error) {
	if len(mc.servers) == 0 {
		return "", errors.New("no servers available")
	}
	client := mc.clients[mc.servers[0]]
	return client.Stats()
}

// Close closes all QUIC connections
func (mc *QUICMultiClient) Close() error {
	var firstErr error
	for _, client := range mc.clients {
		if err := client.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

