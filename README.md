# BlazeCache Go Client

High-performance Go client library for BlazeCache distributed cache.

## Installation

```bash
go get github.com/blazecache/blazecache-client-go
```

## Features

- **Multiple Transports**: TCP, TLS TCP, and QUIC support
- **Connection Pooling**: Efficient connection reuse
- **Server Selection**: Consistent hashing and round-robin strategies
- **High Performance**: Optimized binary protocol
- **Concurrent Safe**: Thread-safe client implementation

## Quick Start

```go
package main

import (
    "fmt"
    blazecache "github.com/blazecache/blazecache-client-go"
)

func main() {
    // Create client with consistent hashing
    client, err := blazecache.NewClient("127.0.0.1:6784")
    if err != nil {
        panic(err)
    }
    defer client.Close()
    
    client.WithStrategy(blazecache.ConsistentHashing)
    
    // Set a value
    item := &blazecache.Item{
        Key:   "key",
        Value: []byte("value"),
        TTL:   3600,
    }
    err = client.Set(item)
    if err != nil {
        panic(err)
    }
    
    // Get a value
    item, err = client.Get("key")
    if err != nil {
        panic(err)
    }
    fmt.Printf("Got: %s\n", string(item.Value))
}
```

## Transport Options

### TCP Client
```go
client, err := blazecache.NewClient("127.0.0.1:6784")
```

### TLS TCP Client
```go
client, err := blazecache.NewTLSInsecure("127.0.0.1:8443")
```

### QUIC Client
```go
client, err := blazecache.NewQUICClient("127.0.0.1:8444")
defer client.Close()
```

## Server Selection Strategies

### Round Robin
```go
client.WithStrategy(blazecache.RoundRobin)
```

### Consistent Hashing
```go
client.WithStrategy(blazecache.ConsistentHashing)
```

## License

MIT
