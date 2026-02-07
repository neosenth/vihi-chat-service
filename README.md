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

# Edit .env with your configuration
# Default Port: 8004

# Run locally (requires DB/Redis running)
go run ./cmd/server
```

## Architecture

```text
.
├── cmd
│   └── server/          # Application entry point (Reflection enabled)
├── internal
│   ├── config/          # Configuration loading & validation
│   ├── handler/v1/      # ConnectRPC API handlers
│   ├── middleware/      # Auth & Rate limiting interceptors
│   ├── repository/      # Database access layer (PGX)
│   └── service/         # Business logic & orchestration
├── migrations/          # SQL Migrations (golang-migrate)
└── pkg
    └── s3/              # AWS SDK v2 Wrapper
```

## Database & Migrations

- **Extensions**: Requires `timescaledb` and `uuid-ossp`.
- **Migration Strategy**:
  - **Local Dev**: Run migrations as superuser (extensions created automatically).
  - **Kubernetes**: Uses `db-init` container to install extensions + `migrate` container to run schema changes. App user does not need superuser privileges.

## Configuration

See [.env.example](.env.example). Key variables:

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVER_PORT` | `8004` | Service port |
| `SERVER_ENABLE_REFLECTION` | `true` | Enable gRPC reflection |
| `DB_NAME` | `vihi_chat_db` | Postgres database name |

## API Endpoints (Port 8004)

### gRPC/Connect
- `chat.v1.ChatService/GetConversations`
- `chat.v1.ChatService/SendMessage`
- `chat.v1.ChatService/MessageStream`
- ...and more

### HTTP
- `GET /health` - Health check
- `GET /ready` - Readiness check (Redis ping)

## Scaling (multi-instance)

**Redis Pub/Sub** is used for the streaming hub so that realtime events (new messages, presence, typing, read receipts) are delivered to clients on any replica. All instances subscribe to the same Redis channel (`REDIS_KEY_PREFIX:hub:events`); when one replica publishes an event, every replica receives it and forwards to its local hub. **2+ replicas are supported**—run multiple chat-service instances sharing the same Redis for consistent realtime behaviour across instances.

## Dependencies

- Go 1.25+
- PostgreSQL 14+ (TimescaleDB extension required)
- Redis 7+
- S3-compatible storage
