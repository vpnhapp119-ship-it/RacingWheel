const crypto = require('node:crypto');
const express = require('express');
const cors = require('cors');
const http = require('node:http');
const { Server } = require('socket.io');

const CODE_MIN = 100000;
const CODE_MAX = 1000000;
const CODE_TTL_MS = 5 * 60_000;
const JOIN_ATTEMPT_WINDOW_MS = 60_000;
const MAX_JOIN_ATTEMPTS = 8;
const RATE_LIMIT_CLEANUP_INTERVAL_MS = 60_000;

function neutralControls() {
  return {
    steering: 0,
    throttle: 0,
    brake: 0,
    handbrake: false,
    nitro: false,
    gearUp: false,
    gearDown: false,
  };
}

function clampNumber(value, minimum, maximum) {
  return Number.isFinite(value) ? Math.min(maximum, Math.max(minimum, value)) : null;
}

function normalizeControls(payload) {
  if (!payload || typeof payload !== 'object' || Array.isArray(payload)) return null;

  const steering = clampNumber(payload.steering, -1, 1);
  const throttle = clampNumber(payload.throttle, 0, 1);
  const brake = clampNumber(payload.brake, 0, 1);
  if (steering === null || throttle === null || brake === null) return null;

  return {
    steering,
    throttle,
    brake,
    handbrake: payload.handbrake === true,
    nitro: payload.nitro === true,
    gearUp: payload.gearUp === true,
    gearDown: payload.gearDown === true,
  };
}

function parsePort(value = process.env.PORT) {
  if (value === undefined || value === '') return 3000;
  const port = Number(value);
  if (!Number.isInteger(port) || port < 0 || port > 65535) {
    throw new RangeError('PORT must be an integer between 0 and 65535');
  }
  return port;
}

function createRacingServer(options = {}) {
  const app = express();
  const server = http.createServer(app);
  const allowedOrigins = (options.allowedOrigins ?? process.env.ALLOWED_ORIGINS ?? '')
    .split(',')
    .map((origin) => origin.trim())
    .filter(Boolean);
  const corsOptions = { origin: allowedOrigins };
  const io = new Server(server, { cors: corsOptions });
  const rooms = new Map();
  const joinAttemptsByAddress = new Map();
  const codeTtlMs = options.codeTtlMs ?? CODE_TTL_MS;
  const trustProxy = options.trustProxy ?? process.env.TRUST_PROXY === 'true';

  app.use(cors(corsOptions));
  app.get('/health', (_request, response) => {
    response.json({ status: 'ok', service: 'racing-wheel-relay', rooms: rooms.size });
  });

  function createCode() {
    let code;
    do {
      code = String(crypto.randomInt(CODE_MIN, CODE_MAX));
    } while (rooms.has(code));
    return code;
  }

  function sendStatus(room) {
    const status = {
      phoneConnected: Boolean(room.phoneSocketId),
      pairingExpired: room.pairingExpired,
    };
    io.to(room.pcSocketId).emit('phone:status', status);
    if (room.phoneSocketId) io.to(room.phoneSocketId).emit('pc:status', { connected: true });
  }

  function resetRoomControls(room) {
    room.controls = neutralControls();
    io.to(room.pcSocketId).emit('controls:update', room.controls);
  }

  function removeRoomFromCodeIndex(room) {
    if (rooms.get(room.code) === room) rooms.delete(room.code);
  }

  function expirePairingCode(room) {
    if (room.closed || room.pairingExpired) return;
    removeRoomFromCodeIndex(room);
    room.pairingExpired = true;
    sendStatus(room);
  }

  function createRoom(socket) {
    const code = createCode();
    const expiresAt = Date.now() + codeTtlMs;
    const room = {
      code,
      expiresAt,
      pcSocketId: socket.id,
      phoneSocketId: null,
      controls: neutralControls(),
      pairingExpired: false,
      closed: false,
      expiryTimer: null,
    };
    room.expiryTimer = setTimeout(() => expirePairingCode(room), codeTtlMs);
    room.expiryTimer.unref?.();
    rooms.set(code, room);
    socket.data.role = 'pc';
    socket.data.room = room;
    return room;
  }

  function closeRoom(room) {
    if (room.closed) return;
    room.closed = true;
    clearTimeout(room.expiryTimer);
    removeRoomFromCodeIndex(room);
    room.controls = neutralControls();
  }

  function clientAddress(socket) {
    if (trustProxy) {
      const proxyClientAddress = socket.handshake.headers['x-racing-client-ip'];
      if (typeof proxyClientAddress === 'string' && proxyClientAddress.trim()) {
        return proxyClientAddress.trim();
      }
    }
    return socket.handshake.address;
  }

  const rateLimitCleanupTimer = setInterval(() => {
    const now = Date.now();
    for (const [address, attempts] of joinAttemptsByAddress) {
      const recentAttempts = attempts.filter((time) => now - time < JOIN_ATTEMPT_WINDOW_MS);
      if (recentAttempts.length) joinAttemptsByAddress.set(address, recentAttempts);
      else joinAttemptsByAddress.delete(address);
    }
  }, RATE_LIMIT_CLEANUP_INTERVAL_MS);
  rateLimitCleanupTimer.unref?.();

  io.on('connection', (socket) => {
    socket.on('pc:create', (_payload, acknowledge) => {
      if (socket.data.role && socket.data.role !== 'pc') {
        acknowledge?.({ ok: false, error: 'Сокет уже используется телефоном' });
        return;
      }

      const previousRoom = socket.data.room;
      if (previousRoom?.phoneSocketId) {
        acknowledge?.({ ok: false, error: 'Сначала отключите текущий телефон' });
        return;
      }
      if (previousRoom && !previousRoom.pairingExpired && rooms.get(previousRoom.code) === previousRoom) {
        acknowledge?.({ ok: true, code: previousRoom.code, expiresAt: previousRoom.expiresAt });
        return;
      }

      const room = createRoom(socket);
      acknowledge?.({ ok: true, code: room.code, expiresAt: room.expiresAt });
      sendStatus(room);
    });

    socket.on('phone:join', (payload, acknowledge) => {
      if (socket.data.role && socket.data.role !== 'phone') {
        acknowledge?.({ ok: false, error: 'Сокет уже используется компьютером' });
        return;
      }

      const now = Date.now();
      const address = clientAddress(socket);
      const attempts = (joinAttemptsByAddress.get(address) ?? []).filter((time) => now - time < JOIN_ATTEMPT_WINDOW_MS);
      if (attempts.length >= MAX_JOIN_ATTEMPTS) {
        joinAttemptsByAddress.set(address, attempts);
        acknowledge?.({ ok: false, error: 'Слишком много попыток. Подождите минуту.' });
        return;
      }
      attempts.push(now);
      joinAttemptsByAddress.set(address, attempts);

      const code = typeof payload?.code === 'string' ? payload.code.trim() : '';
      if (!/^\d{6}$/.test(code)) {
        acknowledge?.({ ok: false, error: 'Введите шестизначный код' });
        return;
      }

      const room = rooms.get(code);
      if (!room || room.pairingExpired || room.closed) {
        acknowledge?.({ ok: false, error: 'Код не найден или компьютер отключён' });
        return;
      }
      if (room.phoneSocketId && room.phoneSocketId !== socket.id) {
        acknowledge?.({ ok: false, error: 'К этой комнате уже подключён телефон' });
        return;
      }

      room.phoneSocketId = socket.id;
      room.controls = neutralControls();
      socket.data.role = 'phone';
      socket.data.room = room;
      acknowledge?.({ ok: true });
      io.to(room.pcSocketId).emit('controls:update', room.controls);
      sendStatus(room);
    });

    socket.on('controls:update', (payload, acknowledge) => {
      const room = socket.data.room;
      if (!room || socket.data.role !== 'phone' || room.phoneSocketId !== socket.id) {
        acknowledge?.({ ok: false, error: 'Телефон не подключён к комнате' });
        return;
      }

      const controls = normalizeControls(payload);
      if (!controls) {
        acknowledge?.({ ok: false, error: 'Некорректные данные управления' });
        return;
      }

      room.controls = controls;
      io.to(room.pcSocketId).emit('controls:update', controls);
      acknowledge?.({ ok: true });
    });

    socket.on('disconnect', () => {
      const room = socket.data.room;
      if (!room || room.closed) return;

      if (socket.data.role === 'phone' && room.phoneSocketId === socket.id) {
        room.phoneSocketId = null;
        resetRoomControls(room);
        sendStatus(room);
      } else if (socket.data.role === 'pc' && room.pcSocketId === socket.id) {
        if (room.phoneSocketId) {
          io.to(room.phoneSocketId).emit('pc:status', { connected: false });
        }
        closeRoom(room);
      }
    });
  });

  return {
    app,
    server,
    io,
    rooms,
    dispose() {
      clearInterval(rateLimitCleanupTimer);
      for (const room of rooms.values()) clearTimeout(room.expiryTimer);
      rooms.clear();
    },
  };
}

if (require.main === module) {
  const port = parsePort();
  const racingServer = createRacingServer();
  const { server, io } = racingServer;
  server.listen(port, '0.0.0.0', () => {
    const address = server.address();
    console.log(`Racing Wheel relay listening on 0.0.0.0:${address.port}`);
  });

  let shuttingDown = false;
  const shutdown = () => {
    if (shuttingDown) return;
    shuttingDown = true;
    racingServer.dispose();
    io.close(() => process.exit(0));
  };
  process.on('SIGINT', shutdown);
  process.on('SIGTERM', shutdown);
}

module.exports = { createRacingServer, neutralControls, normalizeControls, parsePort };