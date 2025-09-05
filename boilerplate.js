const MatchmakingClient = require('./client-lite.js');

// Create a client instance
const client = new MatchmakingClient('ws://localhost:3000', {
    autoReconnect: true,
    debug: true,
    logLevel: 'INFO'
});

// Handle connection
client.on('connected', () => {
    console.log('Connected to matchmaking server');
    // Join the queue for 'default' game type
    client.joinQueue('default', { region: 'eu-west' });
});

// Handle queue joined
client.on('queue_joined', ({ gameType, preferences }) => {
    console.log(`Joined queue: ${gameType}`, preferences);
});

// Handle match found
client.on('match_found', (data) => {
    console.log('Match found!', data);
    // Request session details
    client.ready();
});

// Handle session details
client.on('session_details', (session) => {
    console.log('Session details:', session);
});

// Handle errors
client.on('error', (error) => {
    console.error('Error:', error);
});

// Handle disconnects
client.on('disconnected', ({ reason }) => {
    console.log('Disconnected:', reason);
});