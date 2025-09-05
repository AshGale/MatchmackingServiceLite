const express = require('express');
const http = require('http');
const socketIo = require('socket.io');
const { v4: uuidv4 } = require('uuid');
const fs = require('fs');
const path = require('path');

const app = express();
const server = http.createServer(app);
const io = socketIo(server, {
    cors: {
        origin: process.env.CORS_ORIGIN || "*",
        methods: ["GET", "POST", "PUT", "DELETE"],
        credentials: true
    },
    pingTimeout: 60000,
    pingInterval: 25000
});

app.use(express.json({ limit: '10mb' }));
app.use(express.static('public'));

// Enhanced logging system
const LOG_LEVELS = { ERROR: 0, WARN: 1, INFO: 2, DEBUG: 3 };
const currentLogLevel = LOG_LEVELS[process.env.LOG_LEVEL] || LOG_LEVELS.INFO;

function log(level, message, data = null) {
    if (LOG_LEVELS[level] <= currentLogLevel) {
        const timestamp = new Date().toISOString();
        const logEntry = {
            timestamp,
            level,
            message,
            data,
            pid: process.pid
        };
        
        console.log(`[${timestamp}] ${level}: ${message}`, data ? JSON.stringify(data, null, 2) : '');
        
        // Optional: Write to file for production
        if (process.env.LOG_FILE) {
            fs.appendFileSync(process.env.LOG_FILE, JSON.stringify(logEntry) + '\n');
        }
    }
}

// Persistent storage for graceful shutdowns
const PERSISTENCE_FILE = process.env.PERSISTENCE_FILE || './matchmaking-state.json';

// In-memory storage with enhanced structure
const players = new Map(); // playerId -> player object
const queues = new Map(); // queueName -> Set of playerIds  
const sessions = new Map(); // sessionId -> session object
const playerSockets = new Map(); // playerId -> socket instance
const socketToPlayer = new Map(); // socketId -> playerId
const disconnectedPlayers = new Map(); // playerId -> { player, disconnectTime }

// Enhanced configuration with validation
const defaultGameConfig = {
    minPlayers: 2,
    maxPlayers: 30,
    matchTimeout: 30000,
    sessionTimeout: 300000, // 5 minutes
    reconnectGracePeriod: 60000, // 1 minute
    maxQueueTime: 600000 // 10 minutes
};

const gameConfigs = new Map([
    ['default', { ...defaultGameConfig }],
    ['quick', { ...defaultGameConfig, minPlayers: 2, maxPlayers: 10, matchTimeout: 15000 }],
    ['large', { ...defaultGameConfig, minPlayers: 10, maxPlayers: 50, matchTimeout: 60000 }]
]);

// Rate limiting
const rateLimits = new Map(); // socketId -> { lastAction, actionCount }
const RATE_LIMIT_WINDOW = 60000; // 1 minute
const MAX_ACTIONS_PER_WINDOW = 10;

// Metrics tracking
const metrics = {
    totalMatches: 0,
    totalPlayers: 0,
    avgQueueTime: 0,
    sessionsStarted: 0,
    sessionsCompleted: 0,
    errors: 0
};

// Enhanced player object with validation
function createPlayer(socketId, gameType = 'default', preferences = {}) {
    if (!gameConfigs.has(gameType)) {
        throw new Error(`Invalid game type: ${gameType}`);
    }
    
    const player = {
        id: uuidv4(),
        socketId,
        gameType,
        preferences: validatePreferences(preferences),
        joinTime: Date.now(),
        status: 'searching', // searching, matched, in_game, disconnected
        sessionId: null,
        queuedAt: null,
        lastActivity: Date.now()
    };
    
    log('DEBUG', 'Created new player', { playerId: player.id, gameType });
    metrics.totalPlayers++;
    return player;
}

// Enhanced session object
function createSession(players, gameType) {
    const session = {
        id: uuidv4(),
        gameType,
        players: players.map(p => ({ 
            id: p.id, 
            socketId: p.socketId,
            joinedAt: p.joinTime 
        })),
        status: 'waiting_start', // waiting_start, active, completed, failed
        createdAt: Date.now(),
        startedAt: null,
        endedAt: null,
        expectedPlayers: players.length,
        connectedPlayers: players.length
    };
    
    log('INFO', 'Created new session', { 
        sessionId: session.id, 
        gameType, 
        playerCount: players.length 
    });
    
    metrics.totalMatches++;
    return session;
}

// Input validation functions
function validateGameType(gameType) {
    if (!gameType || typeof gameType !== 'string') {
        throw new Error('Game type must be a non-empty string');
    }
    if (gameType.length > 50) {
        throw new Error('Game type too long');
    }
    return gameType.toLowerCase();
}

function validatePreferences(preferences) {
    if (!preferences || typeof preferences !== 'object') {
        return {};
    }
    
    // Sanitize preferences - only allow safe values
    const sanitized = {};
    for (const [key, value] of Object.entries(preferences)) {
        if (typeof key === 'string' && key.length <= 50) {
            if (typeof value === 'string' && value.length <= 100) {
                sanitized[key] = value;
            } else if (typeof value === 'number' && !isNaN(value)) {
                sanitized[key] = value;
            }
        }
    }
    
    return sanitized;
}

function validateSessionId(sessionId) {
    if (!sessionId || typeof sessionId !== 'string') {
        throw new Error('Invalid session ID');
    }
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/i.test(sessionId)) {
        throw new Error('Session ID must be a valid UUID');
    }
    return sessionId;
}

// Rate limiting function
function checkRateLimit(socketId) {
    const now = Date.now();
    const limit = rateLimits.get(socketId);
    
    if (!limit) {
        rateLimits.set(socketId, { lastAction: now, actionCount: 1 });
        return true;
    }
    
    if (now - limit.lastAction > RATE_LIMIT_WINDOW) {
        // Reset window
        rateLimits.set(socketId, { lastAction: now, actionCount: 1 });
        return true;
    }
    
    if (limit.actionCount >= MAX_ACTIONS_PER_WINDOW) {
        log('WARN', 'Rate limit exceeded', { socketId });
        return false;
    }
    
    limit.actionCount++;
    limit.lastAction = now;
    return true;
}

// Enhanced queue management with fairness
function addToQueue(player) {
    try {
        const queueName = player.gameType;
        if (!queues.has(queueName)) {
            queues.set(queueName, new Set());
        }
        
        // Remove from queue if already there (prevent duplicates)
        queues.get(queueName).delete(player.id);
        queues.get(queueName).add(player.id);
        
        player.queuedAt = Date.now();
        player.status = 'searching';
        
        log('INFO', 'Player joined queue', { 
            playerId: player.id, 
            queueName, 
            queueSize: queues.get(queueName).size 
        });
        
        broadcastQueueStatus(queueName);
        
        // Try to create a match
        setTimeout(() => tryCreateMatch(queueName), 100);
        
    } catch (error) {
        log('ERROR', 'Failed to add player to queue', { error: error.message, playerId: player.id });
        throw error;
    }
}

function removeFromQueue(playerId) {
    try {
        const player = players.get(playerId);
        if (!player) return false;
        
        const queueName = player.gameType;
        if (queues.has(queueName)) {
            const removed = queues.get(queueName).delete(playerId);
            if (removed) {
                log('INFO', 'Player removed from queue', { playerId, queueName });
                broadcastQueueStatus(queueName);
                return true;
            }
        }
        return false;
    } catch (error) {
        log('ERROR', 'Failed to remove player from queue', { error: error.message, playerId });
        return false;
    }
}

// Enhanced matching with fairness (longest waiting first)
function tryCreateMatch(queueName) {
    try {
        const queue = queues.get(queueName);
        const config = gameConfigs.get(queueName) || gameConfigs.get('default');
        
        if (!queue || queue.size < config.minPlayers) {
            return;
        }
        
        // Sort players by queue time (fairness)
        const queuedPlayers = Array.from(queue)
            .map(pid => players.get(pid))
            .filter(p => p && p.status === 'searching')
            .sort((a, b) => a.queuedAt - b.queuedAt);
        
        if (queuedPlayers.length < config.minPlayers) {
            return;
        }
        
        // Take up to maxPlayers, prioritizing longest waiting
        const playersToMatch = queuedPlayers.slice(0, config.maxPlayers);
        
        if (playersToMatch.length >= config.minPlayers) {
            createGameSession(playersToMatch, queueName);
            
            // Remove matched players from queue
            playersToMatch.forEach(player => {
                queue.delete(player.id);
                player.status = 'matched';
            });
            
            broadcastQueueStatus(queueName);
        }
        
    } catch (error) {
        log('ERROR', 'Failed to create match', { error: error.message, queueName });
    }
}

function createGameSession(matchedPlayers, gameType) {
    try {
        const session = createSession(matchedPlayers, gameType);
        sessions.set(session.id, session);
        
        // Update player sessions
        matchedPlayers.forEach(player => {
            player.sessionId = session.id;
            player.status = 'matched';
        });
        
        // Calculate average queue time for metrics
        const queueTimes = matchedPlayers.map(p => Date.now() - p.queuedAt);
        const avgTime = queueTimes.reduce((a, b) => a + b, 0) / queueTimes.length;
        metrics.avgQueueTime = (metrics.avgQueueTime + avgTime) / 2;
        
        // Notify all matched players
        const notificationPromises = matchedPlayers.map(player => {
            return new Promise((resolve) => {
                const socket = playerSockets.get(player.id);
                if (socket && socket.connected) {
                    socket.emit('match_found', {
                        sessionId: session.id,
                        players: session.players.length,
                        gameType: session.gameType,
                        queueTime: Date.now() - player.queuedAt
                    });
                    socket.join(`session_${session.id}`);
                    resolve(true);
                } else {
                    log('WARN', 'Player socket not available for match notification', { playerId: player.id });
                    resolve(false);
                }
            });
        });
        
        Promise.all(notificationPromises).then(() => {
            log('INFO', 'Match notifications sent', { sessionId: session.id });
        });
        
        // Enhanced auto-cleanup with grace period
        setTimeout(() => {
            const currentSession = sessions.get(session.id);
            if (currentSession && currentSession.status === 'waiting_start') {
                log('WARN', 'Session timeout - never started', { sessionId: session.id });
                endSession(session.id, 'timeout');
            }
        }, gameConfigs.get(gameType)?.sessionTimeout || defaultGameConfig.sessionTimeout);
        
    } catch (error) {
        log('ERROR', 'Failed to create game session', { error: error.message, gameType });
        metrics.errors++;
    }
}

function broadcastQueueStatus(queueName) {
    try {
        const queueSize = queues.get(queueName)?.size || 0;
        const config = gameConfigs.get(queueName) || gameConfigs.get('default');
        
        if (queues.has(queueName)) {
            const queueArray = Array.from(queues.get(queueName));
            queueArray.forEach((playerId, index) => {
                const socket = playerSockets.get(playerId);
                if (socket && socket.connected) {
                    socket.emit('queue_update', {
                        position: index + 1,
                        queueSize,
                        estimatedWait: Math.max(0, config.minPlayers - queueSize),
                        averageWaitTime: metrics.avgQueueTime
                    });
                }
            });
        }
    } catch (error) {
        log('ERROR', 'Failed to broadcast queue status', { error: error.message, queueName });
    }
}

function endSession(sessionId, reason = 'completed') {
    try {
        const session = sessions.get(sessionId);
        if (!session) {
            log('WARN', 'Attempted to end non-existent session', { sessionId });
            return false;
        }
        
        session.status = reason === 'completed' ? 'completed' : 'failed';
        session.endedAt = Date.now();
        
        if (reason === 'completed') {
            metrics.sessionsCompleted++;
        }
        
        // Clean up players
        session.players.forEach(({ id }) => {
            const player = players.get(id);
            if (player) {
                player.sessionId = null;
                player.status = 'searching';
            }
        });
        
        // Notify session room
        io.to(`session_${sessionId}`).emit('session_ended', { reason, sessionId });
        
        log('INFO', 'Session ended', { sessionId, reason, duration: session.endedAt - session.createdAt });
        
        // Cleanup after delay
        setTimeout(() => {
            sessions.delete(sessionId);
            log('DEBUG', 'Session cleaned up from memory', { sessionId });
        }, 60000);
        
        return true;
        
    } catch (error) {
        log('ERROR', 'Failed to end session', { error: error.message, sessionId, reason });
        return false;
    }
}

// Enhanced player reconnection handling
function handlePlayerReconnection(playerId, newSocket) {
    try {
        const disconnectedData = disconnectedPlayers.get(playerId);
        if (!disconnectedData) {
            return false;
        }
        
        const { player } = disconnectedData;
        const gracePeriod = gameConfigs.get(player.gameType)?.reconnectGracePeriod || defaultGameConfig.reconnectGracePeriod;
        
        if (Date.now() - disconnectedData.disconnectTime > gracePeriod) {
            disconnectedPlayers.delete(playerId);
            return false;
        }
        
        // Restore player
        player.socketId = newSocket.id;
        player.status = player.sessionId ? 'matched' : 'searching';
        player.lastActivity = Date.now();
        
        players.set(playerId, player);
        playerSockets.set(playerId, newSocket);
        socketToPlayer.set(newSocket.id, playerId);
        disconnectedPlayers.delete(playerId);
        
        // Rejoin session if applicable
        if (player.sessionId) {
            newSocket.join(`session_${player.sessionId}`);
            const session = sessions.get(player.sessionId);
            if (session) {
                session.connectedPlayers++;
                io.to(`session_${player.sessionId}`).emit('player_reconnected', { playerId });
            }
        }
        
        log('INFO', 'Player reconnected', { playerId, gracePeriodUsed: Date.now() - disconnectedData.disconnectTime });
        return true;
        
    } catch (error) {
        log('ERROR', 'Failed to handle player reconnection', { error: error.message, playerId });
        return false;
    }
}

// Persistence functions for graceful shutdowns
function saveState() {
    try {
        const state = {
            players: Array.from(players.entries()),
            sessions: Array.from(sessions.entries()),
            queues: Array.from(queues.entries()).map(([name, set]) => [name, Array.from(set)]),
            metrics,
            timestamp: Date.now()
        };
        
        fs.writeFileSync(PERSISTENCE_FILE, JSON.stringify(state, null, 2));
        log('INFO', 'State saved to disk');
    } catch (error) {
        log('ERROR', 'Failed to save state', { error: error.message });
    }
}

function loadState() {
    try {
        if (fs.existsSync(PERSISTENCE_FILE)) {
            const state = JSON.parse(fs.readFileSync(PERSISTENCE_FILE, 'utf8'));
            
            // Only restore if state is recent (within 1 hour)
            if (Date.now() - state.timestamp < 3600000) {
                state.players.forEach(([id, player]) => players.set(id, player));
                state.sessions.forEach(([id, session]) => sessions.set(id, session));
                state.queues.forEach(([name, arr]) => queues.set(name, new Set(arr)));
                Object.assign(metrics, state.metrics);
                
                log('INFO', 'State restored from disk', { 
                    players: players.size, 
                    sessions: sessions.size,
                    age: Date.now() - state.timestamp 
                });
            } else {
                log('INFO', 'Saved state too old, starting fresh');
            }
        }
    } catch (error) {
        log('ERROR', 'Failed to load state', { error: error.message });
    }
}

// Enhanced Socket.IO connection handling
io.on('connection', (socket) => {
    log('DEBUG', 'Socket connected', { socketId: socket.id, ip: socket.handshake.address });
    
    socket.on('join_queue', (data) => {
        try {
            if (!checkRateLimit(socket.id)) {
                socket.emit('error', { type: 'rate_limited', message: 'Too many requests' });
                return;
            }
            
            const { gameType = 'default', preferences = {}, playerId = null } = data;
            const validatedGameType = validateGameType(gameType);
            const validatedPreferences = validatePreferences(preferences);
            
            // Handle reconnection
            if (playerId && handlePlayerReconnection(playerId, socket)) {
                socket.emit('player_reconnected', { playerId });
                return;
            }
            
            // Create new player
            const player = createPlayer(socket.id, validatedGameType, validatedPreferences);
            players.set(player.id, player);
            playerSockets.set(player.id, socket);
            socketToPlayer.set(socket.id, player.id);
            
            socket.emit('player_created', { playerId: player.id, gameType: validatedGameType });
            
            addToQueue(player);
            
        } catch (error) {
            log('ERROR', 'Error handling join_queue', { error: error.message, socketId: socket.id });
            socket.emit('error', { type: 'invalid_request', message: error.message });
            metrics.errors++;
        }
    });
    
    socket.on('leave_queue', () => {
        try {
            const playerId = socketToPlayer.get(socket.id);
            if (playerId && removeFromQueue(playerId)) {
                socket.emit('queue_left');
            }
        } catch (error) {
            log('ERROR', 'Error handling leave_queue', { error: error.message, socketId: socket.id });
        }
    });
    
    socket.on('ready', () => {
        try {
            const playerId = socketToPlayer.get(socket.id);
            const player = players.get(playerId);
            
            if (player && player.sessionId) {
                const session = sessions.get(player.sessionId);
                if (session) {
                    socket.emit('session_details', {
                        sessionId: session.id,
                        players: session.players,
                        gameType: session.gameType,
                        status: session.status,
                        createdAt: session.createdAt
                    });
                }
            }
        } catch (error) {
            log('ERROR', 'Error handling ready', { error: error.message, socketId: socket.id });
        }
    });
    
    socket.on('disconnect', (reason) => {
        try {
            const playerId = socketToPlayer.get(socket.id);
            log('INFO', 'Socket disconnected', { socketId: socket.id, playerId, reason });
            
            if (playerId) {
                const player = players.get(playerId);
                if (player) {
                    // Move to disconnected players for potential reconnection
                    disconnectedPlayers.set(playerId, {
                        player,
                        disconnectTime: Date.now()
                    });
                    
                    // Handle session disconnection
                    if (player.sessionId) {
                        const session = sessions.get(player.sessionId);
                        if (session && session.status === 'active') {
                            session.connectedPlayers--;
                            io.to(`session_${player.sessionId}`).emit('player_left', { playerId });
                            
                            // End session if too many players left
                            if (session.connectedPlayers <= 1) {
                                endSession(player.sessionId, 'insufficient_players');
                            }
                        }
                    }
                    
                    removeFromQueue(playerId);
                    player.status = 'disconnected';
                }
                
                // Cleanup references
                players.delete(playerId);
                playerSockets.delete(playerId);
                socketToPlayer.delete(socket.id);
                rateLimits.delete(socket.id);
            }
        } catch (error) {
            log('ERROR', 'Error handling disconnect', { error: error.message, socketId: socket.id });
        }
    });
});

// Enhanced REST API with better error handling
app.use((req, res, next) => {
    log('DEBUG', 'API Request', { method: req.method, url: req.url, ip: req.ip });
    next();
});

// Health check with detailed metrics
app.get('/health', (req, res) => {
    const queueStats = Array.from(queues.entries()).map(([name, queue]) => ({
        name,
        size: queue.size,
        config: gameConfigs.get(name)
    }));
    
    res.json({
        status: 'healthy',
        timestamp: Date.now(),
        uptime: process.uptime(),
        memory: process.memoryUsage(),
        stats: {
            activePlayers: players.size,
            disconnectedPlayers: disconnectedPlayers.size,
            activeQueues: queueStats,
            activeSessions: sessions.size,
            metrics
        }
    });
});

// Enhanced API endpoints with validation
app.get('/api/queue/:gameType', (req, res) => {
    try {
        const gameType = validateGameType(req.params.gameType);
        const queue = queues.get(gameType);
        const config = gameConfigs.get(gameType) || gameConfigs.get('default');
        
        res.json({
            gameType,
            queueSize: queue ? queue.size : 0,
            minPlayers: config.minPlayers,
            maxPlayers: config.maxPlayers,
            estimatedWait: config.matchTimeout,
            averageWaitTime: metrics.avgQueueTime
        });
    } catch (error) {
        log('ERROR', 'API error getting queue status', { error: error.message });
        res.status(400).json({ error: error.message });
    }
});

app.post('/api/session/:sessionId/start', (req, res) => {
    try {
        const sessionId = validateSessionId(req.params.sessionId);
        const session = sessions.get(sessionId);
        
        if (!session) {
            return res.status(404).json({ error: 'Session not found' });
        }
        
        if (session.status !== 'waiting_start') {
            return res.status(400).json({ error: `Session is ${session.status}, cannot start` });
        }
        
        session.status = 'active';
        session.startedAt = Date.now();
        metrics.sessionsStarted++;
        
        // Update all players in session
        session.players.forEach(({ id }) => {
            const player = players.get(id);
            if (player) {
                player.status = 'in_game';
            }
        });
        
        io.to(`session_${sessionId}`).emit('game_started');
        
        log('INFO', 'Session started via API', { sessionId });
        res.json({ success: true, session });
        
    } catch (error) {
        log('ERROR', 'API error starting session', { error: error.message });
        res.status(400).json({ error: error.message });
    }
});

app.post('/api/session/:sessionId/end', (req, res) => {
    try {
        const sessionId = validateSessionId(req.params.sessionId);
        const { reason = 'completed' } = req.body;
        
        if (endSession(sessionId, reason)) {
            res.json({ success: true });
        } else {
            res.status(404).json({ error: 'Session not found' });
        }
    } catch (error) {
        log('ERROR', 'API error ending session', { error: error.message });
        res.status(400).json({ error: error.message });
    }
});

app.get('/api/session/:sessionId', (req, res) => {
    try {
        const sessionId = validateSessionId(req.params.sessionId);
        const session = sessions.get(sessionId);
        
        if (!session) {
            return res.status(404).json({ error: 'Session not found' });
        }
        
        res.json(session);
    } catch (error) {
        log('ERROR', 'API error getting session', { error: error.message });
        res.status(400).json({ error: error.message });
    }
});

// Configuration management
app.post('/api/config/:gameType', (req, res) => {
    try {
        const gameType = validateGameType(req.params.gameType);
        const { minPlayers, maxPlayers, matchTimeout, sessionTimeout, reconnectGracePeriod } = req.body;
        
        const config = {
            minPlayers: Math.max(1, parseInt(minPlayers) || defaultGameConfig.minPlayers),
            maxPlayers: Math.max(1, parseInt(maxPlayers) || defaultGameConfig.maxPlayers),
            matchTimeout: Math.max(1000, parseInt(matchTimeout) || defaultGameConfig.matchTimeout),
            sessionTimeout: Math.max(10000, parseInt(sessionTimeout) || defaultGameConfig.sessionTimeout),
            reconnectGracePeriod: Math.max(5000, parseInt(reconnectGracePeriod) || defaultGameConfig.reconnectGracePeriod)
        };
        
        if (config.minPlayers > config.maxPlayers) {
            return res.status(400).json({ error: 'minPlayers cannot be greater than maxPlayers' });
        }
        
        gameConfigs.set(gameType, config);
        
        log('INFO', 'Game config updated', { gameType, config });
        res.json({ success: true, gameType, config });
        
    } catch (error) {
        log('ERROR', 'API error updating config', { error: error.message });
        res.status(400).json({ error: error.message });
    }
});

// Metrics endpoint
app.get('/api/metrics', (req, res) => {
    res.json({
        ...metrics,
        timestamp: Date.now(),
        uptime: process.uptime()
    });
});

// Enhanced cleanup processes
setInterval(() => {
    try {
        const now = Date.now();
        
        // Clean up stale sessions
        for (const [sessionId, session] of sessions.entries()) {
            const config = gameConfigs.get(session.gameType) || defaultGameConfig;
            const staleThreshold = config.sessionTimeout;
            
            if (session.status === 'waiting_start' && (now - session.createdAt) > staleThreshold) {
                log('INFO', 'Cleaning up stale session', { sessionId });
                endSession(sessionId, 'stale');
            }
        }
        
        // Clean up old disconnected players
        for (const [playerId, data] of disconnectedPlayers.entries()) {
            const gracePeriod = gameConfigs.get(data.player.gameType)?.reconnectGracePeriod || defaultGameConfig.reconnectGracePeriod;
            if (now - data.disconnectTime > gracePeriod) {
                disconnectedPlayers.delete(playerId);
                log('DEBUG', 'Cleaned up disconnected player', { playerId });
            }
        }
        
        // Clean up old rate limits
        for (const [socketId, limit] of rateLimits.entries()) {
            if (now - limit.lastAction > RATE_LIMIT_WINDOW * 2) {
                rateLimits.delete(socketId);
            }
        }
        
        // Save state periodically
        if (process.env.PERSISTENCE_FILE) {
            saveState();
        }
        
    } catch (error) {
        log('ERROR', 'Error in cleanup process', { error: error.message });
    }
}, 60000); // Run every minute

// Remove players who have been in queue too long
setInterval(() => {
    try {
        const now = Date.now();
        
        for (const [queueName, queue] of queues.entries()) {
            const config = gameConfigs.get(queueName) || defaultGameConfig;
            
            for (const playerId of queue) {
                const player = players.get(playerId);
                if (player && player.queuedAt && (now - player.queuedAt) > config.maxQueueTime) {
                    removeFromQueue(playerId);
                    
                    const socket = playerSockets.get(playerId);
                    if (socket) {
                        socket.emit('queue_timeout', { maxQueueTime: config.maxQueueTime });
                    }
                    
                    log('INFO', 'Player removed from queue due to timeout', { playerId, queueName });
                }
            }
        }
    } catch (error) {
        log('ERROR', 'Error in queue timeout cleanup', { error: error.message });
    }
}, 120000); // Check every 2 minutes

// Load state on startup
loadState();

// Graceful shutdown handling
let isShuttingDown = false;

function gracefulShutdown(signal) {
    if (isShuttingDown) return;
    isShuttingDown = true;
    
    log('INFO', `Received ${signal}, starting graceful shutdown`);
    
    // Stop accepting new connections
    server.close(() => {
        log('INFO', 'HTTP server closed');
        
        // Save current state
        if (process.env.PERSISTENCE_FILE) {
            saveState();
        }
        
        // Notify all active sessions
        for (const [sessionId, session] of sessions.entries()) {
            if (session.status === 'active') {
                io.to(`session_${sessionId}`).emit('server_shutdown', {
                    message: 'Server is shutting down, please save your progress',
                    gracePeriod: 30000
                });
            }
        }
        
        // Give games time to handle shutdown
        setTimeout(() => {
            log('INFO', 'Closing socket connections');
            io.close(() => {
                log('INFO', 'All connections closed, exiting');
                process.exit(0);
            });
        }, 30000); // 30 second grace period
    });
    
    // Force exit after timeout
    setTimeout(() => {
        log('ERROR', 'Forced shutdown after timeout');
        process.exit(1);
    }, 60000); // 1 minute maximum shutdown time
}

// Handle various shutdown signals
process.on('SIGTERM', () => gracefulShutdown('SIGTERM'));
process.on('SIGINT', () => gracefulShutdown('SIGINT'));
process.on('SIGUSR2', () => gracefulShutdown('SIGUSR2')); // nodemon restart

// Handle uncaught errors
process.on('uncaughtException', (error) => {
    log('ERROR', 'Uncaught exception', { error: error.message, stack: error.stack });
    metrics.errors++;
    
    // Don't exit immediately, try to save state first
    if (process.env.PERSISTENCE_FILE) {
        try {
            saveState();
        } catch (saveError) {
            log('ERROR', 'Failed to save state during crash', { error: saveError.message });
        }
    }
    
    // Exit after attempting to save
    setTimeout(() => process.exit(1), 1000);
});

process.on('unhandledRejection', (reason, promise) => {
    log('ERROR', 'Unhandled promise rejection', { reason, promise });
    metrics.errors++;
});

// Start server
const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
    log('INFO', `Matchmaking service v2 started`, {
        port: PORT,
        environment: process.env.NODE_ENV || 'development',
        logLevel: Object.keys(LOG_LEVELS)[currentLogLevel],
        persistence: !!process.env.PERSISTENCE_FILE,
        corsOrigin: process.env.CORS_ORIGIN || '*'
    });
    
    console.log(`
🎮 Matchmaking Service v2 Ready!
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
📡 WebSocket: ws://localhost:${PORT}
🌐 REST API:  http://localhost:${PORT}/api
📊 Health:    http://localhost:${PORT}/health
📈 Metrics:   http://localhost:${PORT}/api/metrics
━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

Environment Variables:
• LOG_LEVEL=${process.env.LOG_LEVEL || 'INFO'} (ERROR|WARN|INFO|DEBUG)
• LOG_FILE=${process.env.LOG_FILE || 'console only'}
• PERSISTENCE_FILE=${process.env.PERSISTENCE_FILE || 'none'}
• CORS_ORIGIN=${process.env.CORS_ORIGIN || '*'}
• NODE_ENV=${process.env.NODE_ENV || 'development'}

Game Types Configured:
${Array.from(gameConfigs.entries()).map(([name, config]) => 
    `• ${name}: ${config.minPlayers}-${config.maxPlayers} players`
).join('\n')}
    `);
});