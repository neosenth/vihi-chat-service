#!/bin/bash
# Script to setup MinIO buckets with proper policies for media uploads

echo "Setting up MinIO buckets for chat media..."

# Install mc if not available
if ! command -v mc &> /dev/null; then
    echo "Installing MinIO Client (mc)..."
    echo "Please install mc manually or use Docker:"
    echo "  docker run --rm -it minio/mc /bin/sh"
    exit 1
fi

# Configure MinIO alias
mc alias set local http://localhost:9000 minioadmin minioadmin

# Create buckets if they don't exist
echo "Creating buckets..."
mc mb local/chat-media --ignore-existing
mc mb local/chat-thumbnails --ignore-existing

# Set bucket policies to allow public read/write
echo "Setting bucket policies..."
mc anonymous set public local/chat-media
mc anonymous set public local/chat-thumbnails

# Verify buckets
echo "Verifying buckets..."
mc ls local
mc anonymous get local/chat-media

echo "✅ MinIO buckets setup complete!"
