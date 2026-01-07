const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = 3000;

// Lobbies storage: { lobbyId: { users: Map<odByUserId, {ws, odByUserId, preKeyBundle}>, messageQueue: Map<odByUserId, []> } }
const lobbies = new Map();

// User sessions for reconnection: { odByUserId: { lobbyId, odByUserId } }
const userSessions = new Map();

// Generate random lobby ID
function generateLobbyId() {
  return Math.random().toString(36).substring(2, 8).toUpperCase();
}

// Generate persistent user ID
function generateUserId() {
  return 'u_' + Math.random().toString(36).substring(2, 12) + '_' + Date.now().toString(36);
}

// MIME types
const mimeTypes = {
  '.html': 'text/html',
  '.js': 'application/javascript',
  '.css': 'text/css',
  '.json': 'application/json'
};

// HTTP Server
const server = http.createServer((req, res) => {
  let filePath;
  
  if (req.url === '/' || req.url === '/index.html') {
    filePath = path.join(__dirname, 'index.html');
  } else if (req.url.startsWith('/public/')) {
    filePath = path.join(__dirname, req.url);
  } else {
    res.writeHead(404);
    res.end('Not found');
    return;
  }

  const ext = path.extname(filePath);
  const contentType = mimeTypes[ext] || 'application/octet-stream';

  fs.readFile(filePath, (err, data) => {
    if (err) {
      res.writeHead(500);
      res.end('Error loading file');
      return;
    }
    res.writeHead(200, { 'Content-Type': contentType });
    res.end(data);
  });
});

// WebSocket Server
const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.odByUserId = null;
  ws.lobbyId = null;
  ws.isAlive = true;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data);
      handleMessage(ws, msg);
    } catch (e) {
      console.error('Invalid message:', e);
    }
  });

  ws.on('close', () => {
    handleDisconnect(ws);
  });
});

// Heartbeat to detect dead connections
const heartbeatInterval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (!ws.isAlive) {
      return ws.terminate();
    }
    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

wss.on('close', () => {
  clearInterval(heartbeatInterval);
});

function handleMessage(ws, msg) {
  switch (msg.type) {
    case 'create_lobby':
      createLobby(ws);
      break;
    case 'join_lobby':
      joinLobby(ws, msg.lobbyId);
      break;
    case 'rejoin_lobby':
      rejoinLobby(ws, msg.lobbyId, msg.odByUserId);
      break;
    case 'prekey_bundle':
      sharePreKeyBundle(ws, msg.bundle);
      break;
    case 'signal_message':
      relaySignalMessage(ws, msg.ciphertext);
      break;
    case 'chat_message':
      relayChatMessage(ws, msg.ciphertext, msg.messageType);
      break;
    case 'go_offline':
      simulateOffline(ws);
      break;
  }
}

function handleDisconnect(ws) {
  if (!ws.lobbyId || !lobbies.has(ws.lobbyId)) return;
  
  const lobby = lobbies.get(ws.lobbyId);
  const user = lobby.users.get(ws.odByUserId);
  
  if (user) {
    // Mark user as offline but keep their data
    user.ws = null;
    user.online = false;
    
    console.log(`User ${ws.odByUserId} went offline in lobby ${ws.lobbyId}`);
    
    // Notify other user
    lobby.users.forEach((u, odByUserId) => {
      if (odByUserId !== ws.odByUserId && u.ws && u.online) {
        u.ws.send(JSON.stringify({ 
          type: 'peer_offline',
          odByUserId: ws.odByUserId
        }));
      }
    });
  }
  
  // Clean up empty lobbies after 10 minutes
  setTimeout(() => {
    if (lobbies.has(ws.lobbyId)) {
      const lobby = lobbies.get(ws.lobbyId);
      let hasOnlineUsers = false;
      lobby.users.forEach(u => {
        if (u.online) hasOnlineUsers = true;
      });
      if (!hasOnlineUsers) {
        lobbies.delete(ws.lobbyId);
        console.log(`Lobby ${ws.lobbyId} cleaned up`);
      }
    }
  }, 10 * 60 * 1000);
}

function createLobby(ws) {
  const lobbyId = generateLobbyId();
  const odByUserId = generateUserId();
  
  const lobby = { 
    users: new Map(),
    messageQueue: new Map(),
    preKeyBundles: new Map()
  };
  
  lobby.users.set(odByUserId, {
    ws,
    odByUserId,
    online: true,
    preKeyBundle: null
  });
  
  lobby.messageQueue.set(odByUserId, []);
  
  lobbies.set(lobbyId, lobby);
  
  ws.lobbyId = lobbyId;
  ws.odByUserId = odByUserId;
  
  userSessions.set(odByUserId, { lobbyId, odByUserId });
  
  ws.send(JSON.stringify({ 
    type: 'lobby_created', 
    lobbyId,
    odByUserId
  }));
  
  console.log(`Lobby ${lobbyId} created by ${odByUserId}`);
}

function joinLobby(ws, lobbyId) {
  const lobby = lobbies.get(lobbyId);
  
  if (!lobby) {
    ws.send(JSON.stringify({ type: 'error', message: 'Lobby non trouvé' }));
    return;
  }
  
  // Count online users
  let userCount = 0;
  lobby.users.forEach(u => userCount++);
  
  if (userCount >= 2) {
    ws.send(JSON.stringify({ type: 'error', message: 'Lobby plein' }));
    return;
  }

  const odByUserId = generateUserId();
  
  lobby.users.set(odByUserId, {
    ws,
    odByUserId,
    online: true,
    preKeyBundle: null
  });
  
  lobby.messageQueue.set(odByUserId, []);
  
  ws.lobbyId = lobbyId;
  ws.odByUserId = odByUserId;
  
  userSessions.set(odByUserId, { lobbyId, odByUserId });

  ws.send(JSON.stringify({ 
    type: 'lobby_joined', 
    lobbyId,
    odByUserId
  }));

  console.log(`User ${odByUserId} joined lobby ${lobbyId}`);

  // Notify all users that peer is connected
  const userIds = Array.from(lobby.users.keys());
  lobby.users.forEach((user, odByUserId) => {
    if (user.ws && user.online) {
      user.ws.send(JSON.stringify({ 
        type: 'peer_connected',
        isInitiator: odByUserId === userIds[0],
        odByUserId: odByUserId,
        peerOdByUserId: odByUserId === userIds[0] ? userIds[1] : userIds[0]
      }));
    }
  });
}

function rejoinLobby(ws, lobbyId, odByUserId) {
  const lobby = lobbies.get(lobbyId);
  
  if (!lobby) {
    ws.send(JSON.stringify({ type: 'error', message: 'Lobby expiré' }));
    return;
  }
  
  const user = lobby.users.get(odByUserId);
  
  if (!user) {
    ws.send(JSON.stringify({ type: 'error', message: 'Session expirée' }));
    return;
  }
  
  // Reconnect user
  user.ws = ws;
  user.online = true;
  
  ws.lobbyId = lobbyId;
  ws.odByUserId = odByUserId;
  
  console.log(`User ${odByUserId} rejoined lobby ${lobbyId}`);
  
  // Notify peer that user is back online
  lobby.users.forEach((u, odByUserIdIter) => {
    if (odByUserIdIter !== odByUserId && u.ws && u.online) {
      u.ws.send(JSON.stringify({ 
        type: 'peer_online',
        odByUserId: odByUserId
      }));
    }
  });
  
  // Send rejoined confirmation
  ws.send(JSON.stringify({
    type: 'rejoined',
    lobbyId,
    odByUserId
  }));
  
  // Deliver queued messages
  const queue = lobby.messageQueue.get(odByUserId) || [];
  if (queue.length > 0) {
    console.log(`Delivering ${queue.length} queued messages to ${odByUserId}`);
    
    ws.send(JSON.stringify({
      type: 'queued_messages',
      messages: queue
    }));
    
    // Clear the queue
    lobby.messageQueue.set(odByUserId, []);
  }
}

function sharePreKeyBundle(ws, bundle) {
  const lobby = lobbies.get(ws.lobbyId);
  if (!lobby) return;

  const user = lobby.users.get(ws.odByUserId);
  if (user) {
    user.preKeyBundle = bundle;
  }
  
  lobby.preKeyBundles.set(ws.odByUserId, bundle);

  // Send bundle to other users
  lobby.users.forEach((user, odByUserId) => {
    if (odByUserId !== ws.odByUserId && user.ws && user.online) {
      user.ws.send(JSON.stringify({
        type: 'prekey_bundle',
        bundle,
        fromUserId: ws.odByUserId
      }));
    }
  });
}

function relaySignalMessage(ws, ciphertext) {
  const lobby = lobbies.get(ws.lobbyId);
  if (!lobby) return;

  lobby.users.forEach((user, odByUserId) => {
    if (odByUserId !== ws.odByUserId && user.ws && user.online) {
      user.ws.send(JSON.stringify({
        type: 'signal_message',
        ciphertext
      }));
    }
  });
}

function relayChatMessage(ws, ciphertext, messageType) {
  const lobby = lobbies.get(ws.lobbyId);
  if (!lobby) return;

  const timestamp = Date.now();

  lobby.users.forEach((user, odByUserId) => {
    if (odByUserId !== ws.odByUserId) {
      const message = {
        type: 'chat_message',
        ciphertext,
        messageType,
        timestamp,
        fromUserId: ws.odByUserId
      };
      
      if (user.ws && user.online) {
        // User is online - deliver immediately
        user.ws.send(JSON.stringify(message));
        console.log(`Message delivered to ${odByUserId}`);
      } else {
        // User is offline - queue the message
        const queue = lobby.messageQueue.get(odByUserId) || [];
        queue.push(message);
        lobby.messageQueue.set(odByUserId, queue);
        console.log(`Message queued for ${odByUserId} (queue size: ${queue.length})`);
        
        // Notify sender that message was queued
        ws.send(JSON.stringify({
          type: 'message_queued',
          timestamp
        }));
      }
    }
  });
}

function simulateOffline(ws) {
  console.log(`User ${ws.odByUserId} simulating offline`);
  handleDisconnect(ws);
  ws.send(JSON.stringify({ type: 'offline_ack' }));
}

server.listen(PORT, () => {
  console.log(`🔐 SecChat server running at http://localhost:${PORT}`);
  console.log(`   Offline message support: ✓ enabled`);
});
