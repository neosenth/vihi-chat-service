# Quick Fix - Restart Backend to Create Database Tables

## The Problem
You're seeing: `ERROR: relation "conversations" does not exist`

This means the database tables haven't been created yet. The migrations need to run when the backend starts.

## Solution: Restart Backend Server

### Step 1: Stop Current Backend
If the backend is running, stop it:
- Press `Ctrl+C` in the terminal where backend is running
- Or close that terminal

### Step 2: Start Backend Again
```bash
cd vihi-chat-service/backend
go run cmd/server/main.go
```

### Step 3: Look for Success Messages
You should see:
```
✅ TimescaleDB extension enabled
✅ Users table created
✅ Conversations and messages tables created
✅ Database migrations completed successfully
🚀 Server starting on http://localhost:8080
```

### Step 4: Verify Tables Created
In a new terminal, check:
```bash
docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "\dt"
```

You should see:
- users
- conversations
- conversation_participants
- messages
- message_reads

### Step 5: Check Registered Users
```bash
docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT id, username, is_online FROM users;"
```

You should see:
- rahul (from first emulator)
- raj (from second emulator)

## After Restart

1. **On First Emulator (rahul):**
   - Open user search
   - You should see "raj" in the list
   - Tap to start chat

2. **On Second Emulator (raj):**
   - Open user search  
   - You should see "rahul" in the list
   - Tap to start chat

3. **Send Messages:**
   - Messages will be saved to database
   - Chat history will persist

## If Still Not Working

1. **Check Backend Logs:**
   - Look for migration error messages
   - Check database connection errors

2. **Check Database:**
   ```bash
   docker-compose ps timescale
   ```
   Should show "Up"

3. **Restart Database:**
   ```bash
   docker-compose restart timescale
   ```

4. **Full Reset (if needed):**
   ```bash
   docker-compose down -v
   docker-compose up -d
   # Wait 10 seconds
   cd backend
   go run cmd/server/main.go
   ```

## About the Gradle Warning

The Gradle warning in VS Code is harmless - it's just the IDE suggesting you reload the project. You can ignore it. Your Flutter app builds and runs fine.
