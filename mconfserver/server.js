const WebSocket = require('ws');

// Чтение аргументов командной строки
const args = process.argv.slice(2);
const PORT       = parseInt(args[0]) || 8080;
const HOST_IP    = args[1] || '0.0.0.0';
let   MAX_CLIENTS = parseInt(args[2]) || 10;

// Защита от некорректных значений
if (isNaN(MAX_CLIENTS) || MAX_CLIENTS < 1) {
  MAX_CLIENTS = 10;
  console.warn(`Некорректное значение max clients → установлено 10`);
} else if (MAX_CLIENTS > 200) {
  MAX_CLIENTS = 200;
  console.warn(`Слишком большое значение max clients → ограничено до 200`);
}

const HOST_TOKEN = "host";

// Инициализация сервера
const wss = new WebSocket.Server({ 
  port: PORT,
  host: HOST_IP
});

// Состояние сервера
let host = null;
const clients = new Map();
let availableIds = Array.from({ length: MAX_CLIENTS }, (_, i) => i + 1);

// Перемешиваем ID один раз при старте
function shuffleArray(array) {
  for (let i = array.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [array[i], array[j]] = [array[j], array[i]];
  }
}
shuffleArray(availableIds);

function log(message) {
  console.log(`[${new Date().toLocaleTimeString()}] ${message}`);
}

function sendClientList() {
  if (!host) return;
  const list = [...clients.keys()].sort((a,b) => a - b).join(',');
  host.send(`list@${list}`);
  log(`Sent client list to host: ${list}`);
}

function broadcastToClients(message) {
  clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });
}

// Обработка подключений
wss.on('connection', (ws, req) => {
  const ip = req.socket.remoteAddress;
  const params = new URLSearchParams(req.url.slice(1));
  const token = params.get('token');

  log(`New connection from ${ip}`);

  // Подключение хоста
  if (token === HOST_TOKEN) {
    if (host) {
      ws.close(4001, 'Host already connected');
      log(`Host connection attempt from ${ip} (already exists)`);
      return;
    }
    
    host = ws;
    ws.send('host@You are host');
    log(`Host connected from ${ip}`);
    sendClientList();
    
    ws.on('message', (message) => {
      const msg = message.toString();
      log(`Host message: ${msg}`);
      
      // Широковещательное сообщение
      if (msg.startsWith('@')) {
        const broadcastMsg = msg.slice(1);
        broadcastToClients(`host@${broadcastMsg}`);
        log(`Broadcast to all: ${broadcastMsg}`);
      }
      // Приватное сообщение
      else if (msg.includes('@')) {
        const [targetId, ...messageParts] = msg.split('@');
        const targetClient = clients.get(parseInt(targetId));
        if (targetClient) {
          targetClient.send(`host@${messageParts.join('@')}`);
          log(`Private to ${targetId}: ${messageParts.join('@')}`);
        }
      }
    });
    
    ws.on('close', () => {
      log('Host disconnected');
      broadcastToClients('host@Host disconnected');
      host = null;
    });
    return;
  }

  // Обычные клиенты
  if (availableIds.length === 0) {
    ws.close(4002, 'Server full');
    log(`Connection rejected (server full) from ${ip}`);
    if (host) host.send('ready');
    return;
  }

  const id = availableIds.pop();
  clients.set(id, ws);
  ws.send(`id@${id}`);
  log(`Client ${id} connected (${availableIds.length} slots left)`);

  if (host) {
    host.send(`+@${id}`);
    sendClientList();
    if (availableIds.length === 0) {
      host.send('ready');
      log("Server is now full");
    }
  }

  ws.on('message', (message) => {
    const msg = message.toString();
    log(`Message from ${id}: ${msg}`);
    
    if (host) {
      host.send(`client@${id}@${msg}`);
      log(`Forwarded to host from ${id}`);
    }
  });

  ws.on('close', () => {
    clients.delete(id);
    availableIds.push(id);
    shuffleArray(availableIds);           // можно убрать, если не нужна рандомизация после каждого ухода
    log(`Client ${id} disconnected (${availableIds.length} slots available)`);
    
    if (host) {
      host.send(`-@${id}`);
      sendClientList();
    }
  });
});

// Запуск сервера
log(`Server started on ws://${HOST_IP}:${PORT}`);
log(`Host token: "${HOST_TOKEN}"`);
log(`Max clients: ${MAX_CLIENTS}`);

// Обработка ошибок
wss.on('error', (error) => {
  log(`Server error: ${error.message}`);
});