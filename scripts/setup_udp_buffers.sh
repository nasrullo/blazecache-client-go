#!/bin/bash
# Setup script to increase UDP buffer sizes for optimal QUIC performance
# Based on quic-go recommendations: https://github.com/quic-go/quic-go/wiki/UDP-Buffer-Sizes

echo "Setting up UDP buffer sizes for QUIC performance..."

# Check if running as root
if [ "$EUID" -ne 0 ]; then 
    echo "Please run as root (use sudo)"
    exit 1
fi

# Set maximum buffer sizes (7.5MB as recommended by quic-go)
echo "Setting maximum UDP buffer sizes..."
sysctl -w net.core.rmem_max=7500000
sysctl -w net.core.wmem_max=7500000

# Set default buffer sizes
echo "Setting default UDP buffer sizes..."
sysctl -w net.core.rmem_default=2500000
sysctl -w net.core.wmem_default=2500000

# Verify settings
echo ""
echo "Current UDP buffer settings:"
sysctl net.core.rmem_max net.core.wmem_max net.core.rmem_default net.core.wmem_default

echo ""
echo "To make these changes permanent, add the following to /etc/sysctl.conf:"
echo "net.core.rmem_max=7500000"
echo "net.core.wmem_max=7500000"
echo "net.core.rmem_default=2500000"
echo "net.core.wmem_default=2500000"
echo ""
echo "Then run: sudo sysctl -p"

