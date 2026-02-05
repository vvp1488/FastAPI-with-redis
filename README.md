## 🚀 Setup Instructions

1. **Activate Virtual Environment**
   ```bash
   source .venv/bin/activate
   ```

2. **Install Dependencies**
   ```bash
   pip install -r requirements.txt
   ```

3. **Setup Redis** (Required for multiple workers)
   The easiest way is using Docker:
   ```bash
   docker-compose up -d
   ```

4. **Configuration**
   Create a `.env` file if necessary based on the example:
   ```bash
   cp .env.example .env
   ```

## 🏃‍♂️ Running the Server

### Single Worker (Development)
```bash
uvicorn main:app --host 0.0.0.0 --port 8000
```

### Multiple Workers (Production/Scaling)
To enable Redis for syncing state across workers:
```bash
USE_REDIS=true uvicorn main:app --host 0.0.0.0 --port 8000 --workers 2
```

## 🔌 Endpoints

### 1. `/test` - Testing Interface
- **URL**: `http://localhost:8000/test`
- **Usage**:
  - Open in browser to access the test UI.
  - Click **Connect** to establish a WebSocket connection.
  - Send messages to test broadcasting.
  - **Note**: With Redis enabled, messages are broadcast to **all** users across **all** workers.

### 2. `/metrics` - System Statistics
Returns JSON with connection stats:
- **Total Connections**: Global count across all workers (via Redis).
- **Workers Breakdown**: Detailed connection count per worker instance.
- **Config**: Current notification interval and Redis status.

### 3. `/health` - Health Check
Checks system status and whether a shutdown is in progress.

### 4. `/docs` - API Documentation
Auto-generated Swagger UI for API reference.

### 5. `/ws` - WebSocket Endpoint
Main endpoint for client connections to receive real-time notifications and chat.

## 🛑 Graceful Shutdown Logic

The server handles `SIGTERM` and `SIGINT` signals to ensure a smooth shutdown process:

1. **Trigger**: When a shutdown signal is received, the server enters "Shutting Down" mode.
2. **Notification**: All connected users receive a warning that the server will close in **30 minutes**.
3. **New Connections**: No new connections are accepted; the `/health` endpoint reports `shutting_down: true`.
4. **Periodic Checks**: A background task runs every minute.
5. **Early Exit**: If the last active user disconnects before the timer expires, the server shuts down immediately.
6. **Force Exit**: If users are still connected after 30 minutes, the server forcibly closes connections and shuts down.
7. **Startup Cleanup: Each time the server starts with multiple Uvicorn workers, the Redis database is flushed to ensure a clean shared state.
