/**
 * Matchmaking Client Library v2 - Robust Edition
 * 
 * A resilient client library for connecting to the generic matchmaking service.
 * Features automatic reconnection, state persistence, error recovery, and comprehensive event handling.
 * Works in both browser and Node.js environments.
 * 
 * @example
 * // Production-ready usage
 * const client = new MatchmakingClient('ws://localhost:3000', {
 *   autoReconnect: true,
 *   persistState: true,
 *   maxReconnectAttempts: 10,
 *   heartbeatInterval: 30000
 * });
 * 
 * client.on('match_found', (data) => {
 *   console.log('Match found!', data);
 *   client.ready(); // Get session details
 * });
 * 
 * client.joinQueue('quick', { region: 'us-east' });
 */

class MatchmakingClient {
    constructor(serverUrl, options = {}) {
        this.serverUrl = serverUrl;
        this.options = {
            // Connection options
            autoReconnect: true,
            reconnectDelay: 2000,
            maxReconnectAttempts: 10,
            reconnectBackoff: 1.5, // Exponential backoff multiplier
            maxReconnectDelay: 30000,
            
            // State management
            persistState: true,
            storageKey: 'matchmaking_client_state',
            
            // Health monitoring
            heartbeatInterval: 30000,
            connectionTimeout: 10000,
            
            // Retry options
            queueRetryAttempts: 3,
            apiRetryAttempts: 3,
            
            // Debug options
            debug: false,
            logLevel: 'INFO', // ERROR, WARN, INFO, DEBUG
            
            ...options
        };
        
        // Connection state
        this.socket = null;
        this.playerId = null;
        this.currentSessionId = null;
        this.isConnected = false;
        this.connectionAttempts = 0;
        this.lastConnectTime = null;
        
        // Queue state
        this.isInQueue = false;
        this.currentGameType = null;
        this.currentPreferences = null;
        this.queueJoinedAt = null;
        this.queuePosition = null;
        
        // Session state
        this.sessionDetails = null;
        this.lastMatchData = null;
        
        // Health monitoring
        this.heartbeatTimer = null;
        this.lastHeartbeat = null;
        this.connectionQuality = 'good'; // good, poor, bad
        
        // Event handling
        this.eventHandlers = new Map();
        this.onceHandlers = new Map();
        
        // Error tracking
        this.errors = [];
        this.maxErrorHistory = 50;
        
        this.log('INFO', 'Matchmaking client initialized', { serverUrl, options: this.options });
        
        // Load persisted state
        if (this.options.persistState) {
            this.loadState();
        }
        
        this.connect();
    }
    
    /**
     * Enhanced logging system
     * @private
     */
    log(level, message, data = null) {
        if (!this.options.debug && level === 'DEBUG') return;
        
        const levels = { ERROR: 0, WARN: 1, INFO: 2, DEBUG: 3 };
        const currentLevel = levels[this.options.logLevel] || levels.INFO;
        
        if (levels[level] <= currentLevel) {
            const timestamp = new Date().toISOString();
            const prefix = `[${timestamp}] [MatchmakingClient] ${level}:`;
            
            if (data) {
                console.log(prefix, message, data);
            } else {
                console.log(prefix, message);
            }
            
            // Track errors for diagnostics
            if (level === 'ERROR') {
                this.errors.push({
                    timestamp,
                    message,
                    data,
                    connectionState: this.getConnectionState()
                });
                
                if (this.errors.length > this.maxErrorHistory) {
                    this.errors.shift();
                }
            }
        }
    }
    
    /**
     * Get comprehensive connection state for diagnostics
     * @private
     */
    getConnectionState() {
        return {
            isConnected: this.isConnected,
            playerId: this.playerId,
            sessionId: this.currentSessionId,
            isInQueue: this.isInQueue,
            connectionAttempts: this.connectionAttempts,
            lastConnectTime: this.lastConnectTime,
            connectionQuality: this.connectionQuality,
            uptime: this.lastConnectTime ? Date.now() - this.lastConnectTime : 0
        };
    }
    
    /**
     * Save client state to localStorage/storage
     * @private
     */
    saveState() {
        if (!this.options.persistState) return;
        
        try {
            const state = {
                playerId: this.playerId,
                currentGameType: this.currentGameType,
                currentPreferences: this.currentPreferences,
                sessionId: this.currentSessionId,
                isInQueue: this.isInQueue,
                queueJoinedAt: this.queueJoinedAt,
                timestamp: Date.now()
            };
            
            if (typeof window !== 'undefined' && window.localStorage) {
                localStorage.setItem(this.options.storageKey, JSON.stringify(state));
            } else if (typeof global !== 'undefined') {
                // Node.js - could use file system or memory
                global._matchmakingClientState = state;
            }
            
            this.log('DEBUG', 'State saved', state);
        } catch (error) {
            this.log('ERROR', 'Failed to save state', { error: error.message });
        }
    }
    
    /**
     * Load client state from localStorage/storage
     * @private
     */
    loadState() {
        if (!this.options.persistState) return;
        
        try {
            let state = null;
            
            if (typeof window !== 'undefined' && window.localStorage) {
                const stored = localStorage.getItem(this.options.storageKey);
                if (stored) state = JSON.parse(stored);
            } else if (typeof global !== 'undefined' && global._matchmakingClientState) {
                state = global._matchmakingClientState;
            }
            
            if (state && state.timestamp) {
                // Only restore recent state (within 1 hour)
                const age = Date.now() - state.timestamp;
                if (age < 3600000) {
                    this.playerId = state.playerId;
                    this.currentGameType = state.currentGameType;
                    this.currentPreferences = state.currentPreferences;
                    this.currentSessionId = state.sessionId;
                    this.isInQueue = state.isInQueue;
                    this.queueJoinedAt = state.queueJoinedAt;
                    
                    this.log('INFO', 'State restored', { age, state });
                } else {
                    this.log('INFO', 'Saved state too old, starting fresh', { age });
                }
            }
        } catch (error) {
            this.log('ERROR', 'Failed to load state', { error: error.message });
        }
    }
    
    /**
     * Enhanced connection with better error handling
     * @private
     */
    connect() {
        if (this.isConnected || (this.socket && this.socket.connected)) {
            this.log('WARN', 'Already connected or connecting');
            return;
        }
        
        try {
            this.connectionAttempts++;
            this.log('INFO', `Connecting to matchmaking server (attempt ${this.connectionAttempts})`);
            
            // Calculate reconnect delay with exponential backoff
            const baseDelay = this.options.reconnectDelay;
            const backoffMultiplier = Math.pow(this.options.reconnectBackoff, this.connectionAttempts - 1);
            const delay = Math.min(baseDelay * backoffMultiplier, this.options.maxReconnectDelay);
            
            // Check if we're in browser or Node.js
            if (typeof window !== 'undefined') {
                if (typeof io === 'undefined') {
                    throw new Error('Socket.IO client library not found. Please include socket.io-client.');
                }
                this.socket = io(this.serverUrl, {
                    timeout: this.options.connectionTimeout,
                    autoConnect: false
                });
            } else {
                // Node.js environment
                try {
                    const io = require('socket.io-client');
                    this.socket = io(this.serverUrl, {
                        timeout: this.options.connectionTimeout,
                        autoConnect: false
                    });
                } catch (requireError) {
                    throw new Error('socket.io-client package not found. Run: npm install socket.io-client');
                }
            }
            
            this.setupSocketHandlers();
            this.socket.connect();
            
        } catch (error) {
            this.log('ERROR', 'Failed to create socket connection', { error: error.message });
            this.emit('error', { 
                type: 'connection_failed', 
                error: error.message,
                canRetry: this.connectionAttempts < this.options.maxReconnectAttempts 
            });
            
            if (this.options.autoReconnect) {
                this.scheduleReconnect();
            }
        }
    }
    
    /**
     * Schedule reconnection with exponential backoff
     * @private
     */
    scheduleReconnect() {
        if (this.connectionAttempts >= this.options.maxReconnectAttempts) {
            this.log('ERROR', 'Maximum reconnection attempts reached');
            this.emit('error', { 
                type: 'max_reconnect_attempts', 
                message: `Failed to connect after ${this.options.maxReconnectAttempts} attempts`,
                finalError: true
            });
            return;
        }
        
        const baseDelay = this.options.reconnectDelay;
        const backoffMultiplier = Math.pow(this.options.reconnectBackoff, this.connectionAttempts - 1);
        const delay = Math.min(baseDelay * backoffMultiplier, this.options.maxReconnectDelay);
        
        this.log('INFO', `Scheduling reconnect in ${delay}ms (attempt ${this.connectionAttempts + 1}/${this.options.maxReconnectAttempts})`);
        
        setTimeout(() => {
            if (!this.isConnected) {
                this.connect();
            }
        }, delay);
    }
    
    /**
     * Setup comprehensive socket event handlers
     * @private
     */
    setupSocketHandlers() {
        // Connection events
        this.socket.on('connect', () => {
            this.log('INFO', 'Connected to matchmaking server');
            this.isConnected = true;
            this.connectionAttempts = 0;
            this.lastConnectTime = Date.now();
            this.connectionQuality = 'good';
            
            this.startHeartbeat();
            this.saveState();
            
            // Attempt to restore state if we have a player ID
            if (this.playerId && this.isInQueue) {
                this.log('INFO', 'Attempting to restore queue state');
                this.rejoinQueue();
            }
            
            this.emit('connected', this.getConnectionState());
        });
        
        this.socket.on('disconnect', (reason) => {
            this.log('WARN', 'Disconnected from server', { reason });
            this.isConnected = false;
            this.stopHeartbeat();
            
            this.emit('disconnected', { reason, willReconnect: this.options.autoReconnect });
            
            if (this.options.autoReconnect && reason !== 'io client disconnect') {
                this.scheduleReconnect();
            }
        });
        
        this.socket.on('connect_error', (error) => {
            this.log('ERROR', 'Connection error', { error: error.message });
            this.connectionQuality = 'bad';
            this.emit('error', { 
                type: 'connection_error', 
                error: error.message,
                canRetry: this.connectionAttempts < this.options.maxReconnectAttempts
            });
        });
        
        // Player events
        this.socket.on('player_created', (data) => {
            this.log('INFO', 'Player created', data);
            this.playerId = data.playerId;
            this.saveState();
            this.emit('player_created', data);
        });
        
        this.socket.on('player_reconnected', (data) => {
            this.log('INFO', 'Player reconnected', data);
            this.playerId = data.playerId;
            this.saveState();
            this.emit('player_reconnected', data);
        });
        
        // Queue events
        this.socket.on('queue_update', (data) => {
            this.log('DEBUG', 'Queue update', data);
            this.queuePosition = data.position;
            this.emit('queue_update', {
                ...data,
                timeInQueue: this.queueJoinedAt ? Date.now() - this.queueJoinedAt : 0
            });
        });
        
        this.socket.on('queue_left', () => {
            this.log('INFO', 'Left queue successfully');
            this.isInQueue = false;
            this.queueJoinedAt = null;
            this.queuePosition = null;
            this.saveState();
            this.emit('queue_left');
        });
        
        this.socket.on('queue_timeout', (data) => {
            this.log('WARN', 'Queue timeout', data);
            this.isInQueue = false;
            this.queueJoinedAt = null;
            this.saveState();
            this.emit('queue_timeout', data);
        });
        
        // Match events
        this.socket.on('match_found', (data) => {
            this.log('INFO', 'Match found!', data);
            this.currentSessionId = data.sessionId;
            this.lastMatchData = data;
            this.isInQueue = false;
            this.saveState();
            this.emit('match_found', data);
        });
        
        this.socket.on('session_details', (data) => {
            this.log('INFO', 'Session details received', data);
            this.sessionDetails = data;
            this.emit('session_details', data);
        });
        
        // Game events
        this.socket.on('game_started', (data) => {
            this.log('INFO', 'Game started', data);
            this.emit('game_started', { 
                sessionId: this.currentSessionId,
                ...data 
            });
        });
        
        this.socket.on('session_ended', (data) => {
            this.log('INFO', 'Session ended', data);
            const sessionId = this.currentSessionId;
            this.currentSessionId = null;
            this.sessionDetails = null;
            this.saveState();
            this.emit('session_ended', { ...data, sessionId });
        });
        
        this.socket.on('player_left', (data) => {
            this.log('INFO', 'Player left session', data);
            this.emit('player_left', data);
        });
        
        this.socket.on('player_reconnected', (data) => {
            this.log('INFO', 'Player reconnected to session', data);
            this.emit('player_reconnected', data);
        });
        
        // Server events
        this.socket.on('server_shutdown', (data) => {
            this.log('WARN', 'Server shutdown notification', data);
            this.emit('server_shutdown', data);
        });
        
        // Error handling
        this.socket.on('error', (error) => {
            this.log('ERROR', 'Socket error', { error });
            this.connectionQuality = 'poor';
            this.emit('error', { type: 'socket_error', error });
        });
        
        // Heartbeat response
        this.socket.on('pong', () => {
            this.lastHeartbeat = Date.now();
            this.connectionQuality = 'good';
            this.log('DEBUG', 'Heartbeat received');
        });
    }
    
    /**
     * Start connection health monitoring
     * @private
     */
    startHeartbeat() {
        if (this.heartbeatTimer) {
            clearInterval(this.heartbeatTimer);
        }
        
        this.heartbeatTimer = setInterval(() => {
            if (this.socket && this.socket.connected) {
                this.socket.emit('ping');
                
                // Check if last heartbeat was too long ago
                const now = Date.now();
                if (this.lastHeartbeat && (now - this.lastHeartbeat) > this.options.heartbeatInterval * 2) {
                    this.log('WARN', 'Poor connection quality detected');
                    this.connectionQuality = 'poor';
                    this.emit('connection_quality_changed', { quality: 'poor' });
                }
            }
        }, this.options.heartbeatInterval);
    }
    
    /**
     * Stop heartbeat monitoring
     * @private
     */
    stopHeartbeat() {
        if (this.heartbeatTimer) {
            clearInterval(this.heartbeatTimer);
            this.heartbeatTimer = null;
        }
    }
    
    /**
     * Enhanced queue joining with retry logic
     * @param {string} gameType - The type of game to queue for
     * @param {object} preferences - Optional preferences for matchmaking
     * @param {number} retryAttempts - Number of retry attempts (internal use)
     */
    joinQueue(gameType = 'default', preferences = {}, retryAttempts = 0) {
        if (!this.isConnected) {
            const error = new Error('Not connected to matchmaking server');
            this.log('ERROR', 'Cannot join queue - not connected');
            
            if (retryAttempts < this.options.queueRetryAttempts) {
                this.log('INFO', `Retrying queue join in 2s (attempt ${retryAttempts + 1}/${this.options.queueRetryAttempts})`);
                setTimeout(() => {
                    this.joinQueue(gameType, preferences, retryAttempts + 1);
                }, 2000);
                return;
            }
            
            throw error;
        }
        
        if (this.isInQueue) {
            this.log('WARN', 'Already in queue, leaving first');
            this.leaveQueue();
        }
        
        this.currentGameType = gameType;
        this.currentPreferences = preferences;
        this.queueJoinedAt = Date.now();
        this.isInQueue = true;
        
        const joinData = { 
            gameType, 
            preferences,
            playerId: this.playerId // Include for reconnection
        };
        
        this.socket.emit('join_queue', joinData);
        this.saveState();
        
        this.log('INFO', `Joined queue for game type: ${gameType}`, { preferences });
        this.emit('queue_joined', { gameType, preferences });
    }
    
    /**
     * Rejoin queue after reconnection
     * @private
     */
    rejoinQueue() {
        if (this.currentGameType && this.isInQueue) {
            this.log('INFO', 'Rejoining queue after reconnection');
            this.joinQueue(this.currentGameType, this.currentPreferences);
        }
    }
    
    /**
     * Leave the current queue
     */
    leaveQueue() {
        if (!this.isConnected) {
            this.log('WARN', 'Not connected to server, cannot leave queue');
            this.isInQueue = false;
            this.saveState();
            return;
        }
        
        this.socket.emit('leave_queue');
        this.log('INFO', 'Left matchmaking queue');
    }
    
    /**
     * Get session details with automatic ready call
     */
    ready() {
        if (!this.isConnected) {
            throw new Error('Not connected to matchmaking server');
        }
        
        this.socket.emit('ready');
        this.log('DEBUG', 'Sent ready signal');
    }
    
    /**
     * Enhanced API calls with retry logic and better error handling
     * @private
     */
    async makeApiCall(endpoint, options = {}, retryAttempts = 0) {
        const { method = 'GET', body = null, headers = {} } = options;
        const baseUrl = this.serverUrl.replace('ws://', 'http://').replace('wss://', 'https://');
        const url = `${baseUrl}${endpoint}`;
        
        const fetchOptions = {
            method,
            headers: {
                'Content-Type': 'application/json',
                ...headers
            }
        };
        
        if (body) {
            fetchOptions.body = JSON.stringify(body);
        }
        
        try {
            this.log('DEBUG', `API call: ${method} ${endpoint}`, { body });
            
            const response = await fetch(url, fetchOptions);
            
            if (!response.ok) {
                const errorText = await response.text();
                throw new Error(`HTTP ${response.status}: ${errorText}`);
            }
            
            const data = await response.json();
            this.log('DEBUG', `API response: ${method} ${endpoint}`, { data });
            return data;
            
        } catch (error) {
            this.log('ERROR', `API call failed: ${method} ${endpoint}`, { error: error.message });
            
            if (retryAttempts < this.options.apiRetryAttempts) {
                this.log('INFO', `Retrying API call in 1s (attempt ${retryAttempts + 1}/${this.options.apiRetryAttempts})`);
                await new Promise(resolve => setTimeout(resolve, 1000));
                return this.makeApiCall(endpoint, options, retryAttempts + 1);
            }
            
            throw error;
        }
    }
    
    /**
     * Get current queue status for a game type
     * @param {string} gameType - The game type to check
     * @returns {Promise} Promise that resolves with queue status
     */
    async getQueueStatus(gameType = 'default') {
        return this.makeApiCall(`/api/queue/${gameType}`);
    }
    
    /**
     * Get detailed session information
     * @param {string} sessionId - Session ID (optional, uses current session)
     * @returns {Promise} Promise that resolves with session details
     */
    async getSessionDetails(sessionId = null) {
        const id = sessionId || this.currentSessionId;
        if (!id) {
            throw new Error('No session ID provided and no current session');
        }
        
        return this.makeApiCall(`/api/session/${id}`);
    }
    
    /**
     * Get server health and metrics
     * @returns {Promise} Promise that resolves with server health data
     */
    async getServerHealth() {
        return this.makeApiCall('/health');
    }
    
    /**
     * Enhanced event handling with once() support
     * @param {string} event - Event name
     * @param {function} handler - Event handler function
     */
    on(event, handler) {
        if (!this.eventHandlers.has(event)) {
            this.eventHandlers.set(event, []);
        }
        this.eventHandlers.get(event).push(handler);
        
        this.log('DEBUG', `Event handler added: ${event}`);
    }
    
    /**
     * Add event listener that fires only once
     * @param {string} event - Event name
     * @param {function} handler - Event handler function
     */
    once(event, handler) {
        if (!this.onceHandlers.has(event)) {
            this.onceHandlers.set(event, []);
        }
        this.onceHandlers.get(event).push(handler);
        
        this.log('DEBUG', `One-time event handler added: ${event}`);
    }
    
    /**
     * Remove event listener
     * @param {string} event - Event name
     * @param {function} handler - Event handler to remove
     */
    off(event, handler) {
        if (this.eventHandlers.has(event)) {
            const handlers = this.eventHandlers.get(event);
            const index = handlers.indexOf(handler);
            if (index > -1) {
                handlers.splice(index, 1);
                this.log('DEBUG', `Event handler removed: ${event}`);
            }
        }
    }
    
    /**
     * Enhanced event emission with error handling
     * @private
     */
    emit(event, data) {
        this.log('DEBUG', `Emitting event: ${event}`, data);
        
        // Handle regular event handlers
        if (this.eventHandlers.has(event)) {
            this.eventHandlers.get(event).forEach(handler => {
                try {
                    handler(data);
                } catch (error) {
                    this.log('ERROR', `Error in event handler for '${event}'`, { error: error.message });
                }
            });
        }
        
        // Handle one-time event handlers
        if (this.onceHandlers.has(event)) {
            const handlers = this.onceHandlers.get(event);
            handlers.forEach(handler => {
                try {
                    handler(data);
                } catch (error) {
                    this.log('ERROR', `Error in once event handler for '${event}'`, { error: error.message });
                }
            });
            // Clear once handlers after execution
            this.onceHandlers.delete(event);
        }
    }
    
    /**
     * Get comprehensive client diagnostics
     * @returns {object} Diagnostic information
     */
    getDiagnostics() {
        return {
            connectionState: this.getConnectionState(),
            options: this.options,
            errors: this.errors.slice(-10), // Last 10 errors
            performance: {
                connectionAttempts: this.connectionAttempts,
                lastConnectTime: this.lastConnectTime,
                connectionQuality: this.connectionQuality,
                uptime: this.lastConnectTime ? Date.now() - this.lastConnectTime : 0
            },
            queue: {
                isInQueue: this.isInQueue,
                gameType: this.currentGameType,
                position: this.queuePosition,
                timeInQueue: this.queueJoinedAt ? Date.now() - this.queueJoinedAt : 0
            },
            session: {
                currentSessionId: this.currentSessionId,
                hasDetails: !!this.sessionDetails,
                lastMatchData: this.lastMatchData
            }
        };
    }
    
    /**
     * Enhanced disconnect with cleanup
     */
    disconnect() {
        this.log('INFO', 'Disconnecting from matchmaking service');
        
        this.options.autoReconnect = false; // Prevent reconnection
        this.stopHeartbeat();
        
        if (this.socket) {
            this.socket.disconnect();
            this.socket = null;
        }
        
        this.isConnected = false;
        
        // Clear state if not persisting
        if (!this.options.persistState) {
            this.playerId = null;
            this.currentSessionId = null;
            this.isInQueue = false;
        }
        
        this.emit('client_disconnected');
    }
    
    /**
     * Force reconnect (useful for testing or recovery)
     */
    forceReconnect() {
        this.log('INFO', 'Forcing reconnection');
        
        if (this.socket) {
            this.socket.disconnect();
        }
        
        this.isConnected = false;
        this.connectionAttempts = 0;
        
        setTimeout(() => {
            this.connect();
        }, 1000);
    }
    
    // Utility getters
    isConnectedToServer() { return this.isConnected; }
    getPlayerId() { return this.playerId; }
    getCurrentSessionId() { return this.currentSessionId; }
    isCurrentlyInQueue() { return this.isInQueue; }
    getQueuePosition() { return this.queuePosition; }
    getConnectionQuality() { return this.connectionQuality; }
    getCurrentGameType() { return this.currentGameType; }
    getTimeInQueue() { return this.queueJoinedAt ? Date.now() - this.queueJoinedAt : 0; }
}

// Export for different environments
if (typeof module !== 'undefined' && module.exports) {
    module.exports = MatchmakingClient;
} else {
    window.MatchmakingClient = MatchmakingClient;
}

/**
 * COMPREHENSIVE USAGE EXAMPLES:
 * 
 * // 1. Production Setup with Full Options
 * const client = new MatchmakingClient('ws://your-server.com:3000', {
 *   autoReconnect: true,
 *   maxReconnectAttempts: 10,
 *   persistState: true,
 *   heartbeatInterval: 30000,
 *   debug: false,
 *   logLevel: 'INFO'
 * });
 * 
 * // 2. Comprehensive Event Handling
 * client.on('connected', (state) => {
 *   console.log('Connected!', state);
 *   showConnectionStatus('Connected');
 * });
 * 
 * client.on('disconnected', ({ reason, willReconnect }) => {
 *   console.log('Disconnected:', reason);
 *   showConnectionStatus(willReconnect ? 'Reconnecting...' : 'Disconnected');
 * });
 * 
 * client.on('error', (error) => {
 *   console.error('Client error:', error);
 *   if (error.finalError) {
 *     showErrorMessage('Connection failed permanently');
 *   }
 * });
 * 
 * // 3. Queue Management with State Tracking
 * client.on('queue_joined', ({ gameType }) => {
 *   console.log(`Joined ${gameType} queue`);
 *   showQueueUI(true);
 * });
 * 
 * client.on('queue_update', (data) => {
 *   updateQueuePosition(data.position, data.queueSize);
 *   updateEstimatedWait(data.averageWaitTime);
 * });
 * 
 * client.on('queue_timeout', () => {
 *   showMessage('Queue timeout - try again later');
 *   showMainMenu();
 * });
 * 
 * // 4. Match and Session Handling
 * client.on('match_found', (data) => {
 *   console.log(`Match found! Session: ${data.sessionId}`);
 *   showMatchFoundUI(data);
 *   client.ready(); // Get full session details
 * });
 * 
 * client.on('session_details', (session) => {
 *   console.log('Starting game with players:', session.players);
 *   initializeGame(session);
 * });
 * 
 * client.on('game_started', () => {
 *   console.log('Game officially started!');
 *   startGameTimer();
 * });
 * 
 * client.on('session_ended', ({ reason, sessionId }) => {
 *   console.log(`Session ${sessionId} ended: ${reason}`);
 *   cleanupGame();
 *   showGameResults();
 * });
 * 
 * // 5. Player Connection Monitoring
 * client.on('player_left', ({ playerId }) => {
 *   console.log(`Player ${playerId} left the game`);
 *   handlePlayerDisconnection(playerId);
 * });
 * 
 * client.on('player_reconnected', ({ playerId }) => {
 *   console.log(`Player ${playerId} reconnected`);
 *   handlePlayerReconnection(playerId);
 * });
 * 
 * // 6. Server Events
 * client.on('server_shutdown', ({ message, gracePeriod }) => {
 *   showUrgentMessage(`${message} - You have ${gracePeriod/1000}s to save`);
 *   autoSaveGameState();
 * });
 * 
 * client.on('connection_quality_changed', ({ quality }) => {
 *   updateConnectionIndicator(quality);
 *   if (quality === 'poor') {
 *     showLatencyWarning();
 *   }
 * });
 * 
 * // 7. One-time Event Handlers
 * client.once('player_created', ({ playerId }) => {
 *   console.log('First time setup for player:', playerId);
 *   completePlayerSetup(playerId);
 * });
 * 
 * // 8. Advanced Queue Operations
 * async function joinQuickMatch() {
 *   try {
 *     // Check queue status first
 *     const queueStatus = await client.getQueueStatus('quick');
 *     if (queueStatus.queueSize > 20) {
 *       showMessage('Queue is busy, estimated wait: ' + queueStatus.estimatedWait + 'ms');
 *     }
 *     
 *     // Join with preferences
 *     client.joinQueue('quick', {
 *       region: getUserRegion(),
 *       skillLevel: getUserSkillLevel(),
 *       preferredGameMode: 'ranked'
 *     });
 *   } catch (error) {
 *     console.error('Failed to join queue:', error);
 *     showErrorMessage('Could not join matchmaking');
 *   }
 * }
 * 
 * // 9. Health Monitoring and Diagnostics
 * async function checkServerHealth() {
 *   try {
 *     const health = await client.getServerHealth();
 *     console.log('Server status:', health);
 *     
 *     if (health.stats.activePlayers > 1000) {
 *       showMessage('Server is busy - longer wait times expected');
 *     }
 *   } catch (error) {
 *     console.warn('Could not check server health:', error);
 *   }
 * }
 * 
 * // 10. Error Recovery and Retry Logic
 * client.on('error', (error) => {
 *   switch (error.type) {
 *     case 'connection_failed':
 *       if (error.canRetry) {
 *         showMessage('Connecting...', 'info');
 *       } else {
 *         showMessage('Cannot connect to servers', 'error');
 *         enableOfflineMode();
 *       }
 *       break;
 *       
 *     case 'rate_limited':
 *       showMessage('Please slow down - too many requests', 'warning');
 *       disableUITemporarily(5000);
 *       break;
 *       
 *     case 'max_reconnect_attempts':
 *       showMessage('Lost connection to servers', 'error');
 *       offerManualReconnect();
 *       break;
 *   }
 * });
 * 
 * // 11. State Persistence and Recovery
 * function handlePageReload() {
 *   // Client automatically restores state from localStorage
 *   if (client.isCurrentlyInQueue()) {
 *     console.log('Restored queue state after page reload');
 *     showQueueUI(true);
 *     updateQueueInfo();
 *   }
 *   
 *   if (client.getCurrentSessionId()) {
 *     console.log('Restored session state after page reload');
 *     loadGameFromSession();
 *   }
 * }
 * 
 * // 12. Manual Reconnection
 * function handleReconnectButton() {
 *   showMessage('Reconnecting...', 'info');
 *   client.forceReconnect();
 * }
 * 
 * // 13. Cleanup on Page Unload
 * window.addEventListener('beforeunload', () => {
 *   if (client.isCurrentlyInQueue()) {
 *     client.leaveQueue();
 *   }
 *   client.disconnect();
 * });
 * 
 * // 14. Diagnostics and Debugging
 * function showDiagnostics() {
 *   const diagnostics = client.getDiagnostics();
 *   console.log('Client Diagnostics:', diagnostics);
 *   
 *   // Show in UI for debugging
 *   document.getElementById('debug-info').innerHTML = `
 *     <h3>Connection Status</h3>
 *     <p>Connected: ${diagnostics.connectionState.isConnected}</p>
 *     <p>Quality: ${diagnostics.performance.connectionQuality}</p>
 *     <p>Uptime: ${Math.round(diagnostics.performance.uptime / 1000)}s</p>
 *     
 *     <h3>Queue Status</h3>
 *     <p>In Queue: ${diagnostics.queue.isInQueue}</p>
 *     <p>Position: ${diagnostics.queue.position || 'N/A'}</p>
 *     <p>Time in Queue: ${Math.round(diagnostics.queue.timeInQueue / 1000)}s</p>
 *     
 *     <h3>Recent Errors</h3>
 *     ${diagnostics.errors.map(e => `<p>${e.timestamp}: ${e.message}</p>`).join('')}
 *   `;
 * }
 * 
 * // 15. Integration with Game Framework Examples
 * 
 * // Unity WebGL Integration
 * function unityGameIntegration() {
 *   client.on('match_found', (data) => {
 *     // Call Unity function
 *     SendMessage('MatchmakingManager', 'OnMatchFound', JSON.stringify(data));
 *   });
 *   
 *   client.on('session_details', (session) => {
 *     SendMessage('GameManager', 'InitializeMultiplayerGame', JSON.stringify(session));
 *   });
 * }
 * 
 * // React Integration
 * function useMatchmaking() {
 *   const [isConnected, setIsConnected] = useState(false);
 *   const [queueStatus, setQueueStatus] = useState(null);
 *   const [matchData, setMatchData] = useState(null);
 *   
 *   useEffect(() => {
 *     client.on('connected', () => setIsConnected(true));
 *     client.on('disconnected', () => setIsConnected(false));
 *     client.on('queue_update', setQueueStatus);
 *     client.on('match_found', setMatchData);
 *     
 *     return () => {
 *       client.off('connected');
 *       client.off('disconnected'); 
 *       client.off('queue_update');
 *       client.off('match_found');
 *     };
 *   }, []);
 *   
 *   return { isConnected, queueStatus, matchData, client };
 * }
 * 
 * // Phaser Game Integration
 * class MatchmakingScene extends Phaser.Scene {
 *   create() {
 *     client.on('match_found', (data) => {
 *       this.scene.start('MultiplayerGameScene', data);
 *     });
 *     
 *     client.on('session_ended', () => {
 *       this.scene.start('MainMenuScene');
 *     });
 *   }
 * }
 * 
 * // DEVELOPMENT AND TESTING HELPERS
 * 
 * // Enable debug mode for development
 * const debugClient = new MatchmakingClient('ws://localhost:3000', {
 *   debug: true,
 *   logLevel: 'DEBUG',
 *   persistState: false, // Don't persist during testing
 *   autoReconnect: false // Manual control during testing
 * });
 * 
 * // Test reconnection scenarios
 * function testReconnection() {
 *   console.log('Testing reconnection...');
 *   client.forceReconnect();
 * }
 * 
 * // Simulate network issues
 * function simulateNetworkIssue() {
 *   client.socket.disconnect();
 *   setTimeout(() => {
 *     client.forceReconnect();
 *   }, 5000);
 * }
 * 
 * // Performance testing
 * function stressTestQueue() {
 *   for (let i = 0; i < 10; i++) {
 *     setTimeout(() => {
 *       client.joinQueue('test');
 *       setTimeout(() => client.leaveQueue(), 1000);
 *     }, i * 2000);
 *   }
 * }
 */