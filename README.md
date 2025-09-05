# Matchmaking Service Lite

A lightweight matchmaking service with REST API and WebSocket support.

## Prerequisites

- Node.js v16 or higher
- npm

## Running Locally (Non-Docker)

1. Install dependencies:

    ```sh
    npm install
    ```

2. Start the server:

    ```sh
    node matchmaking-lite.js
    ```

3. The service will be available at:
    - WebSocket: `ws://localhost:3000`
    - REST API: `http://localhost:3000/api`
    - Health: `http://localhost:3000/health`
    - Metrics: `http://localhost:3000/api/metrics`

## Running with Docker

1. Build the Docker image:

    ```sh
    docker build -t matchmaking-lite .
    ```

2. Run the container:

    ```sh
    docker run -p 3000:3000 matchmaking-lite
    ```

3. The service will be available at the same endpoints as above.

## Environment Variables

You can set the following environment variables to customize behavior:

- `PORT`: Server port (default: 3000)
- `LOG_LEVEL`: Logging level (`ERROR`, `WARN`, `INFO`, `DEBUG`)
- `LOG_FILE`: Path to log file (optional)
- `PERSISTENCE_FILE`: Path to persistence file (optional)
- `CORS_ORIGIN`: Allowed CORS origin (default: `*`)
- `NODE_ENV`: Node environment (default: `development`)

Example (non-Docker):

```sh
LOG_LEVEL=DEBUG node matchmaking-lite.js
```

Example (Docker):

```sh
docker run -p 3000:3000 -e LOG_LEVEL=DEBUG matchmaking-lite
```

## API Endpoints

- `GET /health` — Health check and metrics
- `GET /api/queue/:gameType` — Queue status for a game type
- `POST /api/session/:sessionId/start` — Start a session
- `POST /api/session/:sessionId/end` — End a session
- `GET /api/session/:sessionId` — Get session details
- `POST /api/config/:gameType` — Update game type config
- `GET /api/metrics` — Service metrics

## WebSocket Events

- `join_queue`
- `leave_queue`
- `ready`
- `match_found`
- `queue_update`
- `session_ended`
- `game_started`
- `player_reconnected`
- `player_left`
- `queue_timeout`
- `server_shutdown`

---

For more details, see [matchmaking-lite.js](matchmaking-lite.js)