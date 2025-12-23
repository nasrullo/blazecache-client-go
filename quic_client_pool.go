package blazecache

import (
	"errors"
	"fmt"
	"sync"
)

// QUICClientPool manages a pool of QUIC multi-clients for connection reuse
// This significantly improves performance by reusing connections across workers
type QUICClientPool struct {
	servers []string
	pool    []*QUICMultiClient
	mu      sync.Mutex
	index   int
	maxSize int
}

// NewQUICClientPool creates a new pool of QUIC multi-clients
// maxSize: maximum number of clients in the pool (defaults to numWorkers if 0)
func NewQUICClientPool(servers []string, maxSize int) (*QUICClientPool, error) {
	if len(servers) == 0 {
		return nil, errors.New("at least one server required")
	}

	if maxSize <= 0 {
		maxSize = 10 // Default pool size
	}

	pool := &QUICClientPool{
		servers: servers,
		pool:    make([]*QUICMultiClient, 0, maxSize),
		maxSize: maxSize,
	}

	// Pre-create a few clients for immediate use
	for i := 0; i < 3 && i < maxSize; i++ {
		client, err := NewQUICMultiClient(servers...)
		if err != nil {
			// Close already created clients
			pool.Close()
			return nil, fmt.Errorf("failed to create initial client: %w", err)
		}
		pool.pool = append(pool.pool, client)
	}

	return pool, nil
}

// Get retrieves a client from the pool (round-robin)
// Creates a new client if pool is not full
func (p *QUICClientPool) Get() (*QUICMultiClient, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	// If pool has clients, return one (round-robin)
	if len(p.pool) > 0 {
		client := p.pool[p.index%len(p.pool)]
		p.index++
		return client, nil
	}

	// Pool is empty, create new client
	client, err := NewQUICMultiClient(p.servers...)
	if err != nil {
		return nil, err
	}

	// Add to pool if not at max size
	if len(p.pool) < p.maxSize {
		p.pool = append(p.pool, client)
	}

	return client, nil
}

// Close closes all clients in the pool
func (p *QUICClientPool) Close() error {
	p.mu.Lock()
	defer p.mu.Unlock()

	var firstErr error
	for _, client := range p.pool {
		if err := client.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	p.pool = p.pool[:0]
	return firstErr
}

