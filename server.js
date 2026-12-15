const WebSocket = require('ws');
const port = process.env.PORT || 8080;
const wss = new WebSocket.Server({ port });

// Хранилище комнат: { "код_комнаты": Set(клиенты) }
const rooms = new Map();

wss.on('connection', (ws) => {
  ws.roomCode = null;

  ws.on('message', (message) => {
    try {
      const data = JSON.parse(message);

      // Игрок заходит в комнату: { "type": "join", "room": "1234" }
      if (data.type === 'join' && data.room) {
        const room = String(data.room);
        if (!rooms.has(room)) rooms.set(room, new Set());
        
        const clients = rooms.get(room);
        if (clients.size >= 20) {
          ws.send(JSON.stringify({ type: 'error', msg: 'Комната заполнена (макс. 20)' }));
          return;
        }

        clients.add(ws);
        ws.roomCode = room;
        ws.send(JSON.stringify({ type: 'joined', room, count: clients.size }));
        return;
      }

      // Пересылка любых игровых данных (координаты, действия) всем остальным в комнате
      if (ws.roomCode && rooms.has(ws.roomCode)) {
        for (const client of rooms.get(ws.roomCode)) {
          if (client !== ws && client.readyState === WebSocket.OPEN) {
            client.send(message.toString());
          }
        }
      }
    } catch (e) {
      // Игнорируем битые пакеты
    }
  });

  ws.on('close', () => {
    if (ws.roomCode && rooms.has(ws.roomCode)) {
      const clients = rooms.get(ws.roomCode);
      clients.delete(ws);
      if (clients.size === 0) rooms.delete(ws.roomCode);
    }
  });
});

console.log(`Релей-сервер запущен на порту ${port}`);
