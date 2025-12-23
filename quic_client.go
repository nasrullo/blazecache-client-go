package blazecache

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"time"

	"github.com/quic-go/quic-go"
)

// QUICClient implements a QUIC-based client using quic-go library
// QUIC provides reliable, multiplexed, and secure transport over UDP
type QUICClient struct {
	conn       *quic.Conn
	serverAddr string
}

// NewQUICClient creates a new QUIC client connected to the specified server
func NewQUICClient(serverAddr string) (*QUICClient, error) {
	// Parse address
	addr, err := net.ResolveUDPAddr("udp", serverAddr)
	if err != nil {
		return nil, fmt.Errorf("invalid server address: %w", err)
	}

	// Create TLS config that accepts any certificate (for development)
	// In production, use proper certificate validation
	// Note: quic-go requires NextProtos, but we can use empty slice for compatibility
	tlsConfig := &tls.Config{
		InsecureSkipVerify: true,
		NextProtos:         []string{}, // Empty ALPN for compatibility
	}

	// Connect to QUIC server with optimized config
	conn, err := quic.DialAddr(context.Background(), addr.String(), tlsConfig, &quic.Config{
		MaxIdleTimeout:        60 * time.Second, // Longer timeout for connection reuse
		MaxIncomingStreams:     1000,             // Allow many concurrent streams
		MaxIncomingUniStreams: 1000,
		KeepAlivePeriod:        20 * time.Second, // Keep connections alive
		DisablePathMTUDiscovery: false,          // Enable PMTUD for better performance
	})
	if err != nil {
		return nil, fmt.Errorf("failed to connect to QUIC server: %w", err)
	}

	return &QUICClient{
		conn:       conn,
		serverAddr: serverAddr,
	}, nil
}

// Close closes the QUIC connection
func (c *QUICClient) Close() error {
	if c.conn != nil {
		return c.conn.CloseWithError(0, "client closing")
	}
	return nil
}

// Ping sends a PING request and waits for a PONG response
func (c *QUICClient) Ping() error {
	// Open bidirectional stream
	stream, err := c.conn.OpenStreamSync(context.Background())
	if err != nil {
		return fmt.Errorf("failed to open stream: %w", err)
	}
	defer stream.Close()

	// Encode PING command: [0x00]
	cmd := []byte{0x00}
	if _, err := stream.Write(cmd); err != nil {
		return fmt.Errorf("failed to send ping: %w", err)
	}
	stream.Close()

	// Read response
	response, err := io.ReadAll(stream)
	if err != nil {
		return fmt.Errorf("failed to receive pong: %w", err)
	}

	// Parse response: [status:1][data:...]
	if len(response) < 1 {
		return errors.New("invalid pong response")
	}

	status := response[0]
	if status != 0x02 { // 0x02 = PONG
		return fmt.Errorf("ping failed: status %d", status)
	}

	return nil
}

// Get retrieves a value from the cache
func (c *QUICClient) Get(key string) ([]byte, error) {
	// Open bidirectional stream
	stream, err := c.conn.OpenStreamSync(context.Background())
	if err != nil {
		return nil, fmt.Errorf("failed to open stream: %w", err)
	}
	defer stream.Close()

	// Encode GET command: [0x01][KEY_LEN:2][KEY:bytes]
	keyBytes := []byte(key)
	keyLen := uint16(len(keyBytes))
	
	var cmd bytes.Buffer
	cmd.WriteByte(0x01) // GET command
	cmd.WriteByte(byte(keyLen >> 8))
	cmd.WriteByte(byte(keyLen & 0xFF))
	cmd.Write(keyBytes)

	if _, err := stream.Write(cmd.Bytes()); err != nil {
		stream.Close()
		return nil, fmt.Errorf("failed to send get request: %w", err)
	}
	if err := stream.Close(); err != nil {
		return nil, fmt.Errorf("failed to close stream: %w", err)
	}

	// Read response
	response, err := io.ReadAll(stream)
	if err != nil {
		return nil, fmt.Errorf("failed to receive response: %w", err)
	}

	return c.parseGetResponse(response)
}

// Set stores a value in the cache
func (c *QUICClient) Set(key string, value []byte, ttl uint32) error {
	// Open bidirectional stream
	stream, err := c.conn.OpenStreamSync(context.Background())
	if err != nil {
		return fmt.Errorf("failed to open stream: %w", err)
	}
	defer stream.Close()

	// Encode PUT command: [0x02][KEY_LEN:2][KEY:bytes][VALUE_LEN:4][VALUE:bytes][TTL:4]
	keyBytes := []byte(key)
	keyLen := uint16(len(keyBytes))
	valueLen := uint32(len(value))
	
	var cmd bytes.Buffer
	cmd.WriteByte(0x02) // PUT command
	cmd.WriteByte(byte(keyLen >> 8))
	cmd.WriteByte(byte(keyLen & 0xFF))
	cmd.Write(keyBytes)
	cmd.WriteByte(byte(valueLen >> 24))
	cmd.WriteByte(byte(valueLen >> 16))
	cmd.WriteByte(byte(valueLen >> 8))
	cmd.WriteByte(byte(valueLen & 0xFF))
	cmd.Write(value)
	cmd.WriteByte(byte(ttl >> 24))
	cmd.WriteByte(byte(ttl >> 16))
	cmd.WriteByte(byte(ttl >> 8))
	cmd.WriteByte(byte(ttl & 0xFF))

	if _, err := stream.Write(cmd.Bytes()); err != nil {
		stream.Close()
		return fmt.Errorf("failed to send set request: %w", err)
	}
	if err := stream.Close(); err != nil {
		return fmt.Errorf("failed to close stream: %w", err)
	}

	// Read response
	response, err := io.ReadAll(stream)
	if err != nil {
		return fmt.Errorf("failed to receive response: %w", err)
	}

	return c.parsePutResponse(response)
}

// Delete removes a key from the cache
func (c *QUICClient) Delete(key string) error {
	// Open bidirectional stream
	stream, err := c.conn.OpenStreamSync(context.Background())
	if err != nil {
		return fmt.Errorf("failed to open stream: %w", err)
	}
	defer stream.Close()

	// Encode DELETE command: [0x03][KEY_LEN:2][KEY:bytes]
	keyBytes := []byte(key)
	keyLen := uint16(len(keyBytes))
	
	var cmd bytes.Buffer
	cmd.WriteByte(0x03) // DELETE command
	cmd.WriteByte(byte(keyLen >> 8))
	cmd.WriteByte(byte(keyLen & 0xFF))
	cmd.Write(keyBytes)

	if _, err := stream.Write(cmd.Bytes()); err != nil {
		stream.Close()
		return fmt.Errorf("failed to send delete request: %w", err)
	}
	if err := stream.Close(); err != nil {
		return fmt.Errorf("failed to close stream: %w", err)
	}

	// Read response
	response, err := io.ReadAll(stream)
	if err != nil {
		return fmt.Errorf("failed to receive response: %w", err)
	}

	return c.parseDeleteResponse(response)
}

// parseGetResponse parses a GET response
// Format: [status:1][VALUE_LEN:4][VALUE:bytes]
func (c *QUICClient) parseGetResponse(data []byte) ([]byte, error) {
	if len(data) < 1 {
		return nil, errors.New("response too short")
	}

	status := data[0]
	switch status {
	case 0x00: // OK
		if len(data) < 5 {
			return nil, errors.New("invalid response format")
		}
		valueLen := uint32(data[1])<<24 | uint32(data[2])<<16 | uint32(data[3])<<8 | uint32(data[4])
		if valueLen == 0 {
			return nil, nil // Empty value
		}
		if len(data) < 5+int(valueLen) {
			return nil, errors.New("incomplete response data")
		}
		return data[5 : 5+valueLen], nil
	case 0x01: // NOT FOUND
		return nil, errors.New("key not found")
	case 0x02: // ERROR
		if len(data) < 3 {
			return nil, errors.New("invalid error response format")
		}
		msgLen := uint16(data[1])<<8 | uint16(data[2])
		if len(data) < 3+int(msgLen) {
			return nil, errors.New("incomplete error message")
		}
		msg := string(data[3 : 3+msgLen])
		return nil, fmt.Errorf("server error: %s", msg)
	default:
		return nil, fmt.Errorf("unknown response status: %d", status)
	}
}

// parsePutResponse parses a PUT response
// Format: [status:1]
func (c *QUICClient) parsePutResponse(data []byte) error {
	if len(data) < 1 {
		return errors.New("response too short")
	}

	status := data[0]
	switch status {
	case 0x00: // OK
		return nil
	case 0x02: // ERROR
		if len(data) < 3 {
			return errors.New("invalid error response format")
		}
		msgLen := uint16(data[1])<<8 | uint16(data[2])
		if len(data) < 3+int(msgLen) {
			return errors.New("incomplete error message")
		}
		msg := string(data[3 : 3+msgLen])
		return fmt.Errorf("server error: %s", msg)
	default:
		return fmt.Errorf("unknown response status: %d", status)
	}
}

// parseDeleteResponse parses a DELETE response
// Format: [status:1]
func (c *QUICClient) parseDeleteResponse(data []byte) error {
	if len(data) < 1 {
		return errors.New("response too short")
	}

	status := data[0]
	switch status {
	case 0x00: // OK
		return nil
	case 0x01: // NOT FOUND
		return errors.New("key not found")
	case 0x02: // ERROR
		if len(data) < 3 {
			return errors.New("invalid error response format")
		}
		msgLen := uint16(data[1])<<8 | uint16(data[2])
		if len(data) < 3+int(msgLen) {
			return errors.New("incomplete error message")
		}
		msg := string(data[3 : 3+msgLen])
		return fmt.Errorf("server error: %s", msg)
	default:
		return fmt.Errorf("unknown response status: %d", status)
	}
}

// Stats retrieves server statistics
func (c *QUICClient) Stats() (string, error) {
	// Open bidirectional stream
	stream, err := c.conn.OpenStreamSync(context.Background())
	if err != nil {
		return "", fmt.Errorf("failed to open stream: %w", err)
	}
	defer stream.Close()

	// Encode STATS command: [0x05]
	cmd := []byte{0x05}
	if _, err := stream.Write(cmd); err != nil {
		return "", fmt.Errorf("failed to send stats request: %w", err)
	}
	if err := stream.Close(); err != nil {
		return "", fmt.Errorf("failed to close stream: %w", err)
	}

	// Read response
	response, err := io.ReadAll(stream)
	if err != nil {
		return "", fmt.Errorf("failed to receive stats response: %w", err)
	}

	// Parse response: [status:1][DATA_LEN:4][DATA:bytes]
	if len(response) < 1 {
		return "", errors.New("response too short")
	}

	status := response[0]
	if status != 0x00 { // 0x00 = OK
		return "", fmt.Errorf("stats failed: status %d", status)
	}

	if len(response) < 5 {
		return "", errors.New("invalid stats response format")
	}

	dataLen := uint32(response[1])<<24 | uint32(response[2])<<16 | uint32(response[3])<<8 | uint32(response[4])
	if dataLen == 0 {
		return "", nil
	}

	if len(response) < 5+int(dataLen) {
		return "", errors.New("incomplete stats data")
	}

	return string(response[5 : 5+dataLen]), nil
}

