# Vihi Chat App - Setup Guide

This guide will help you set up and run the chat application with real users on two Android emulators.

## Prerequisites

- Docker and Docker Compose installed
- Go 1.21+ installed
- FFmpeg installed and available on PATH (required for video thumbnail generation)
- Flutter SDK installed
- Android Studio with Android emulators set up
- Two Android emulators running

## Step 1: Start Infrastructure Services

Start TimescaleDB, MinIO, and Redis using Docker Compose:

```bash
cd vihi-chat-service
docker-compose up -d
```

Wait about 10-15 seconds for services to start. Verify they're running:

```bash
docker-compose ps
```

You should see:
- `timescale` (TimescaleDB) on port 5432
- `minio` on ports 9000 and 9001
- `redis` on port 6379

## Step 2: Start Backend Server

In a terminal, navigate to the backend directory and start the server:

```bash
cd vihi-chat-service/backend
go mod tidy
go run cmd/server/main.go
```

You should see:
```
🚀 Server starting on http://localhost:8080
```

The backend will:
- Connect to TimescaleDB
- Run database migrations (creates users, conversations, messages tables)
- Start the HTTP server on port 8080

## Step 3: Start Frontend on First Emulator

In a new terminal, navigate to the frontend directory:

```bash
cd vihi-chat-service/frontend
flutter pub get
flutter devices
```

You should see your emulators listed. Note the device ID of your first emulator.

Start the app on the first emulator:

```bash
flutter run -d <device-id-1>
```

When the app starts:
1. Enter a username (e.g., "alice")
2. The app will register you with the backend
3. You'll see the conversations screen

## Step 4: Start Frontend on Second Emulator

In another terminal, start the app on the second emulator:

```bash
cd vihi-chat-service/frontend
flutter run -d <device-id-2>
```

When the app starts:
1. Enter a different username (e.g., "bob")
2. The app will register you with the backend
3. You'll see the conversations screen

## Step 5: Test Chat Between Two Users

### On First Emulator (alice):
1. Tap the "+" button (floating action button)
2. Search for "bob" in the user search screen
3. Tap on "bob" to start a conversation
4. Send a message

### On Second Emulator (bob):
1. You should see the conversation appear in the conversations list
2. Tap on the conversation
3. You should see the message from alice
4. Reply with a message

### Verify Chat History:
- Messages are stored in TimescaleDB
- Chat history persists across app restarts
- Both users can see the full conversation history

## Troubleshooting

### Black Screen on Emulator

If you see a black screen:

1. **Check Backend Connection:**
   - Verify backend is running: `curl http://localhost:8080/api/health`
   - Should return: `{"status":"healthy","database":"connected"}`

2. **Check Network Configuration:**
   - Android emulator uses `10.0.2.2` to access `localhost` on your host machine
   - The frontend is configured to use `http://10.0.2.2:8080` for Android emulators
   - For iOS simulator, change to `http://localhost:8080` in `chat_service.dart`

3. **Check Logs:**
   - Backend logs: Check the terminal where backend is running
   - Frontend logs: Check Flutter console output
   - Look for connection errors or database errors

4. **Restart Services:**
   ```bash
   # Stop everything
   docker-compose down
   # Restart
   docker-compose up -d
   # Restart backend
   cd backend && go run cmd/server/main.go
   ```

### Database Connection Issues

If you see database connection errors:

1. **Check TimescaleDB is running:**
   ```bash
   docker-compose ps timescale
   ```

2. **Check database connection:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT 1;"
   ```

3. **Reset database (WARNING: This deletes all data):**
   ```bash
   docker-compose down -v
   docker-compose up -d
   ```

### Users Not Appearing in Search

1. **Verify users are registered:**
   - Check backend logs for user registration
   - Users are created when they enter their username

2. **Check database:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT id, username, is_online FROM users;"
   ```

3. **Try searching with different queries:**
   - Search is case-insensitive
   - Partial matches work (e.g., "al" will find "alice")

### Messages Not Appearing

1. **Check backend logs** for message creation errors
2. **Verify conversation exists:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT * FROM conversations;"
   ```
3. **Check messages table:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT * FROM messages ORDER BY created_at DESC LIMIT 10;"
   ```

## Architecture

- **Backend:** Go with Connect RPC, TimescaleDB for data storage
- **Frontend:** Flutter with Riverpod for state management
- **Database:** TimescaleDB (PostgreSQL with time-series extensions)
- **Storage:** MinIO for media files (implemented)
- **Caching:** Redis for real-time features (implemented)

## API Endpoints

- `POST /api/users/register` - Register a new user
- `POST /api/users/search` - Search for users
- `GET /api/health` - Health check
- `POST /chat.v1.ChatService/GetConversations` - Get user's conversations
- `POST /chat.v1.ChatService/GetOrCreateConversation` - Create or get conversation
- `POST /chat.v1.ChatService/SendMessage` - Send a message
- `POST /chat.v1.ChatService/GetMessages` - Get messages in a conversation

## Next Steps

- Real-time messaging is handled via ConnectRPC bidi streaming (`ChatService/MessageStream`)
- Add user authentication
- Implement media sharing (images, videos)
- Add push notifications
- Implement read receipts
- Add group conversations
