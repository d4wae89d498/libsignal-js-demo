const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = 3000;

// Lobbies storage: { lobbyId: { users: [ws1, ws2], preKeyBundles: {} } }
const lobbies = new Map();

// Generate random lobby ID
function generateLobbyId() {
  return Math.random().toString(36).substring(2, 8).toUpperCase();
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
  ws.userId = Math.random().toString(36).substring(2, 10);
  ws.lobbyId = null;

  ws.on('message', (data) => {
    try {
      const msg = JSON.parse(data);
      handleMessage(ws, msg);
    } catch (e) {
      console.error('Invalid message:', e);
    }
  });

  ws.on('close', () => {
    if (ws.lobbyId && lobbies.has(ws.lobbyId)) {
      const lobby = lobbies.get(ws.lobbyId);
      lobby.users = lobby.users.filter(u => u !== ws);
      
      // Notify other user
      lobby.users.forEach(user => {
        user.send(JSON.stringify({ type: 'peer_left' }));
      });

      if (lobby.users.length === 0) {
        lobbies.delete(ws.lobbyId);
      }
    }
  });
});

function handleMessage(ws, msg) {
  switch (msg.type) {
    case 'create_lobby':
      createLobby(ws);
      break;
    case 'join_lobby':
      joinLobby(ws, msg.lobbyId);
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
  }
}

function createLobby(ws) {
  const lobbyId = generateLobbyId();
  lobbies.set(lobbyId, { 
    users: [ws], 
    preKeyBundles: {} 
  });
  ws.lobbyId = lobbyId;
  
  ws.send(JSON.stringify({ 
    type: 'lobby_created', 
    lobbyId,
    userId: ws.userId
  }));
}

function joinLobby(ws, lobbyId) {
  const lobby = lobbies.get(lobbyId);
  
  if (!lobby) {
    ws.send(JSON.stringify({ type: 'error', message: 'Lobby non trouvé' }));
    return;
  }
  
  if (lobby.users.length >= 2) {
    ws.send(JSON.stringify({ type: 'error', message: 'Lobby plein' }));
    return;
  }

  lobby.users.push(ws);
  ws.lobbyId = lobbyId;

  ws.send(JSON.stringify({ 
    type: 'lobby_joined', 
    lobbyId,
    userId: ws.userId
  }));

  // Notify both users that peer is connected
  lobby.users.forEach(user => {
    user.send(JSON.stringify({ 
      type: 'peer_connected',
      isInitiator: user === lobby.users[0]
    }));
  });
}

function sharePreKeyBundle(ws, bundle) {
  const lobby = lobbies.get(ws.lobbyId);
  if (!lobby) return;

  lobby.preKeyBundles[ws.userId] = bundle;

  // Send bundle to the other user
  lobby.users.forEach(user => {
    if (user !== ws) {
      user.send(JSON.stringify({
        type: 'prekey_bundle',
        bundle,
        fromUserId: ws.userId
      }));
    }
  });
}

function relaySignalMessage(ws, ciphertext) {
  const lobby = lobbies.get(ws.lobbyId);
  if (!lobby) return;

  lobby.users.forEach(user => {
    if (user !== ws) {
      user.send(JSON.stringify({
        type: 'signal_message',
        ciphertext
      }));
    }
  });
}

function relayChatMessage(ws, ciphertext, messageType) {
  const lobby = lobbies.get(ws.lobbyId);
  if (!lobby) return;

  lobby.users.forEach(user => {
    if (user !== ws) {
      user.send(JSON.stringify({
        type: 'chat_message',
        ciphertext,
        messageType
      }));
    }
  });
}

server.listen(PORT, () => {
  console.log(`🔐 SecChat server running at http://localhost:${PORT}`);
});

