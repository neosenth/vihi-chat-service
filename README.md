# vihi-chat-service

Real-time chat service for the Vihi platform built with ConnectRPC (gRPC + HTTP/JSON).

## Features

- **Real-time messaging** with bidirectional streaming (`MessageStream`)
- **Conversations** - Direct messaging with full CRUD
- **Media sharing** - Images, videos, documents with S3 presigned uploads
- **Read receipts** and unread counts
- **User presence** - Online/offline status tracking
- **Typing indicators**

## Quick Start

```bash
# Copy example files
cp .env.example .env
cp .netrc.example .netrc

# Edit .env with your configuration
# Edit .netrc with your registry credentials

# Run locally
go run ./cmd/server
```

## API Endpoints

### gRPC/Connect (Port 8080)
- `chat.v1.ChatService/GetConversations`
- `chat.v1.ChatService/GetOrCreateConversation`
- `chat.v1.ChatService/DeleteConversation`
- `chat.v1.ChatService/SendMessage`
- `chat.v1.ChatService/GetMessages`
- `chat.v1.ChatService/DeleteMessage`
- `chat.v1.ChatService/MarkAsRead`
- `chat.v1.ChatService/GetUnreadCounts`
- `chat.v1.ChatService/InitiateMediaUpload`
- `chat.v1.ChatService/ConfirmMediaUpload`
- `chat.v1.ChatService/MessageStream` (bidirectional streaming)

### REST (Port 8080)
- `GET /health` - Health check
- `GET /ready` - Readiness check
- `POST /api/media/upload` - Direct media upload
- `GET /api/media/{key}` - Media proxy with Range support
- `GET /api/users/search` - User search

## Configuration

See [.env.example](.env.example) for all environment variables.

Key configuration groups:
- **Server**: Port, timeouts, gRPC reflection
- **Database**: PostgreSQL connection and pooling
- **Redis**: Standalone or Sentinel mode for caching
- **S3**: MinIO/S3 compatible storage for media

## Architecture

```
cmd/server/          # Application entry point
internal/
  config/            # Configuration with validation
  handler/v1/        # ConnectRPC handlers
  middleware/        # Auth interceptors
  models/            # Domain types
  repository/        # Database operations
  service/           # Business logic
  streaming/         # WebSocket/streaming hub
  database/          # Migrations
pkg/
  errutil/           # Standardized error handling
  s3/                # AWS SDK v2 S3 client
```

## Docker

```bash
# Build
docker build -t vihi-chat-service .

# Run
docker run -p 8080:8080 --env-file .env vihi-chat-service
```

## Dependencies

- Go 1.25+
- PostgreSQL 14+
- Redis 7+
- S3-compatible storage (MinIO, AWS S3)
