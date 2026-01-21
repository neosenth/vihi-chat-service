# Troubleshooting Guide

## Black Screen Issues

### Issue: One emulator shows black screen

**Possible Causes:**
1. Backend not running
2. Network connection issue
3. User registration failed
4. Navigation error

**Solutions:**

1. **Check Backend is Running:**
   ```bash
   # In backend directory
   cd vihi-chat-service/backend
   go run cmd/server/main.go
   ```
   You should see: `🚀 Server starting on http://localhost:8080`

2. **Test Backend Connection:**
   ```bash
   curl http://localhost:8080/api/health
   ```
   Should return: `{"status":"healthy","database":"connected"}`

3. **Check User Registration:**
   - When entering username, ensure you see success message
   - If registration fails, you'll see an error with retry option
   - Check backend logs for registration errors

4. **Restart the App:**
   - Close the app completely on the emulator
   - Restart Flutter: `flutter run -d <device-id>`
   - Enter username again

5. **Check Network:**
   - Android emulator uses `10.0.2.2` to access `localhost`
   - Ensure backend is accessible from host machine
   - Check firewall settings

## User Registration Issues

### Issue: Username not saved to database

**Solutions:**

1. **Check Backend Logs:**
   - Look for "Error creating user" messages
   - Check database connection errors

2. **Verify Database:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT id, username, is_online FROM users;"
   ```

3. **Manual Registration Test:**
   ```bash
   curl -X POST http://localhost:8080/api/users/register \
     -H "Content-Type: application/json" \
     -d '{"user_id":"test123","username":"testuser"}'
   ```

4. **Check User Registration Endpoint:**
   - Ensure `/api/users/register` is accessible
   - Check CORS settings

## Search Issues

### Issue: Users not appearing in search

**Solutions:**

1. **Verify Users in Database:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT id, username FROM users;"
   ```

2. **Test Search Endpoint:**
   ```bash
   curl -X POST http://localhost:8080/api/users/search \
     -H "Content-Type: application/json" \
     -H "X-User-ID: test123" \
     -d '{"query":"","limit":20}'
   ```

3. **Check Search Query:**
   - Empty query should return all users
   - Partial username matches work (case-insensitive)
   - Current user is excluded from results

4. **Clear and Retry:**
   - Clear search field to see all users
   - Type username to filter

## Chat Issues

### Issue: Messages not sending/receiving

**Solutions:**

1. **Check User ID in Headers:**
   - Ensure `X-User-ID` header is sent with requests
   - Verify user_id is stored in SharedPreferences

2. **Check Conversation Creation:**
   - Verify conversation is created in database
   - Check backend logs for errors

3. **Verify Message Storage:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT * FROM messages ORDER BY created_at DESC LIMIT 10;"
   ```

## Database Connection Issues

### Issue: Database connection failed

**Solutions:**

1. **Check TimescaleDB is Running:**
   ```bash
   docker-compose ps timescale
   ```

2. **Check Database Connection:**
   ```bash
   docker exec -it vihi-chat-service-timescale-1 psql -U vihi -d vihi_chat -c "SELECT 1;"
   ```

3. **Restart Database:**
   ```bash
   docker-compose restart timescale
   ```

4. **Check Connection String:**
   - Default: `postgres://vihi:vihi123@localhost:5432/vihi_chat?sslmode=disable`
   - Verify in `backend/internal/config/config.go`

## General Debugging Steps

1. **Check Backend Logs:**
   - Look for error messages
   - Check for database errors
   - Verify request handling

2. **Check Frontend Logs:**
   - Run with: `flutter run -d <device-id> -v`
   - Look for network errors
   - Check for navigation errors

3. **Verify Services:**
   ```bash
   docker-compose ps
   ```
   All services should be "Up"

4. **Reset Everything:**
   ```bash
   # Stop all services
   docker-compose down -v
   
   # Restart services
   docker-compose up -d
   
   # Restart backend
   cd backend && go run cmd/server/main.go
   
   # Restart frontend
   cd frontend && flutter run -d <device-id>
   ```

## Common Error Messages

### "Failed to register user"
- Backend not running
- Database connection issue
- Network connectivity problem

### "No users found"
- No users registered yet
- Search query too specific
- Database connection issue

### "Black screen"
- Navigation error
- Backend connection failed
- User registration failed

### "Database connection failed"
- TimescaleDB not running
- Wrong connection string
- Port conflict
