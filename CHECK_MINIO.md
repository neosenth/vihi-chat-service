# MinIO Bucket Check Commands

## Prerequisites
1. Install MinIO Client (`mc`):
   ```bash
   # Windows (using Chocolatey)
   choco install minio-client
   
   # Or download from: https://min.io/download#/windows
   ```

2. Or use Docker to run MinIO Client:
   ```bash
   docker run --rm -it minio/mc /bin/sh
   ```

## Connect to Local MinIO

```bash
# Configure MinIO alias
mc alias set local http://localhost:9000 minioadmin minioadmin

# Or for Android emulator access
mc alias set local http://10.0.2.2:9000 minioadmin minioadmin
```

## Check Buckets

```bash
# List all buckets
mc ls local

# Check specific bucket
mc ls local/chat-media

# Check bucket policy
mc anonymous get local/chat-media

# Set bucket policy (if needed)
mc anonymous set public local/chat-media
```

## Check Bucket Contents

```bash
# List all objects in chat-media bucket
mc ls local/chat-media --recursive

# List all objects in chat-thumbnails bucket
mc ls local/chat-thumbnails --recursive

# Get bucket info
mc stat local/chat-media
```

## Verify Upload Permissions

```bash
# Test upload
echo "test" > test.txt
mc cp test.txt local/chat-media/
mc rm local/chat-media/test.txt

# Check bucket policy
mc admin policy list local
```

## Using MinIO Web Console

1. Open browser: http://localhost:9001 (or http://10.0.2.2:9001 for Android emulator)
2. Login with: `minioadmin` / `minioadmin`
3. Navigate to buckets to see contents and policies

## Check via cURL

```bash
# List buckets
curl http://localhost:9000

# List objects in bucket
curl http://localhost:9000/chat-media/

# Test presigned URL (if you have one)
curl -X PUT "YOUR_PRESIGNED_URL" -H "Content-Type: image/jpeg" --data-binary @test.jpg
```

## Environment Variables

Set these in your backend environment for proper configuration:

```bash
# For Android emulator access
export MINIO_ENDPOINT=localhost:9000          # Internal endpoint
export MINIO_PUBLIC_URL=10.0.2.2:9000        # Public endpoint for presigned URLs

# For iOS/Web
export MINIO_ENDPOINT=localhost:9000
export MINIO_PUBLIC_URL=localhost:9000

# For physical Android device (use your machine's IP)
export MINIO_ENDPOINT=localhost:9000
export MINIO_PUBLIC_URL=192.168.1.100:9000   # Replace with your IP
```
