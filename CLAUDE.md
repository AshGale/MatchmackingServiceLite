# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

### Development Commands
- `npm install` - Install dependencies
- `node matchmaking-lite.js` - Start the matchmaking server
- `npm start` - Alternative way to start the server (runs `node server.js`, but main file is `matchmaking-lite.js`)

### Docker Commands
- `docker build -t matchmaking-lite .` - Build Docker image
- `docker run -p 3000:3000 matchmaking-lite` - Run container

### Testing
- No test framework configured (package.json shows placeholder test command)

## Architecture Overview

This is a lightweight matchmaking service built with Node.js, Express, and Socket.IO. The system consists of three main components:

### Core Files
- **matchmaking-lite.js** - Main server application with comprehensive matchmaking logic
- **client-lite.js** - Robust client library for connecting to the matchmaking service
- **boilerplate.js** - Example client implementation showing basic usage

### Server Architecture (matchmaking-lite.js)
The server implements a full-featured matchmaking system with:

- **Connection Management**: Socket.IO for real-time communication with CORS support
- **Player System**: UUID-based player identification with session tracking
- **Queue Management**: Multiple game types with fair matching (longest waiting first)
- **Session Handling**: Complete session lifecycle from creation to cleanup
- **Persistence**: Optional state saving for graceful shutdowns
- **Health Monitoring**: Comprehensive logging, metrics, and cleanup processes
- **Rate Limiting**: Built-in protection against abuse
- **Reconnection Support**: Grace period for player reconnections

### Client Library (client-lite.js)
The client provides production-ready features:

- **Auto-Reconnection**: Exponential backoff with configurable attempts
- **State Persistence**: Automatic save/restore across browser sessions  
- **Health Monitoring**: Connection quality tracking and heartbeat system
- **Event System**: Comprehensive event handling with once() support
- **Error Recovery**: Retry logic for queue operations and API calls
- **Diagnostics**: Built-in debugging and diagnostic information

### Configuration
- **Game Types**: Default, quick, and large game modes pre-configured
- **Environment Variables**: Extensive customization via env vars (LOG_LEVEL, PORT, CORS_ORIGIN, etc.)
- **Logging**: Multiple levels (ERROR, WARN, INFO, DEBUG) with optional file output

### API Endpoints
REST API available at `/api/` with endpoints for:
- Queue status (`/api/queue/:gameType`)
- Session management (`/api/session/:sessionId/start|end`)
- Configuration updates (`/api/config/:gameType`)
- Health check (`/health`)
- Metrics (`/api/metrics`)

### WebSocket Events
Complete event system for real-time communication:
- Queue operations: `join_queue`, `leave_queue`, `queue_update`
- Matching: `match_found`, `ready`, `session_details`
- Game lifecycle: `game_started`, `session_ended`, `player_left`
- Connection: `player_reconnected`, `server_shutdown`

### Dependencies
- **express** (^5.1.0) - Web server framework
- **socket.io** (^4.8.1) - Real-time communication
- **socket.io-client** (^4.8.1) - Client-side Socket.IO
- **uuid** (^12.0.0) - Unique ID generation

## Development Notes

- Server runs on port 3000 by default (configurable via PORT env var)
- No TypeScript - pure JavaScript with extensive JSDoc documentation
- No testing framework currently set up
- Production-ready with comprehensive error handling and logging
- Supports both browser and Node.js client environments
- Includes Docker support for containerized deployment