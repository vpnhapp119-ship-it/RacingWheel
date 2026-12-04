const test = require('node:test');
const assert = require('node:assert/strict');
const { io: connect } = require('socket.io-client');
const { createRacingServer, neutralControls, normalizeControls, parsePort } = require('./server');

function waitForEvent(socket, event, predicate = () => true, timeoutMs = 2_000) {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(() => {
      socket.off(event, listener);
      reject(new Error(`Timed out waiting for ${event}`));
    }, timeoutMs);
    const listener = (payload) => {
      if (!predicate(payload)) return;
      clearTimeout(timeout);
      socket.off(event, listener);
      resolve(payload);
    };
    socket.on(event, listener);
  });
}

function emitAck(socket, event, payload) {
  return new Promise((resolve) => socket.emit(event, payload, resolve));
}

async function startTestServer(t, options) {
  const instance = createRacingServer(options);
  await new Promise((resolve) => instance.server.listen(0, '127.0.0.1', resolve));
  const address = instance.server.address();
  const clients = [];
  t.after(async () => {
    for (const client of clients) client.disconnect();
    instance.dispose();
    await new Promise((resolve) => instance.io.close(resolve));
  });
  return {
    ...instance,
    connectClient(headers = {}) {
      const client = connect(`http://127.0.0.1:${address.port}`, {
        transports: ['websocket'],
        reconnection: false,
        extraHeaders: headers,
      });
      clients.push(client);
      return client;
    },
  };
}

test('neutral controls release every axis and button', () => {
  assert.deepEqual(neutralControls(), {
    steering: 0,
    throttle: 0,
    brake: 0,
    handbrake: false,
    nitro: false,
    gearUp: false,
    gearDown: false,
  });
});

test('normalizes valid controls and clamps axis values', () => {
  assert.deepEqual(normalizeControls({
    steering: -2,
    throttle: 0.6,
    brake: 3,
    handbrake: true,
    nitro: 1,
    gearUp: true,
  }), {
    steering: -1,
    throttle: 0.6,
    brake: 1,
    handbrake: true,
    nitro: false,
    gearUp: true,
    gearDown: false,
  });
});

test('rejects missing, non-numeric and non-finite axes', () => {
  assert.equal(normalizeControls(null), null);
  assert.equal(normalizeControls({ steering: 0, throttle: '1', brake: 0 }), null);
  assert.equal(normalizeControls({ steering: Infinity, throttle: 0, brake: 0 }), null);
});

test('parses PORT and rejects invalid values', () => {
  assert.equal(parsePort(undefined), 3000);
  assert.equal(parsePort('0'), 0);
  assert.equal(parsePort('443'), 443);
  assert.throws(() => parsePort('abc'), RangeError);
  assert.throws(() => parsePort('65536'), RangeError);
});

test('exposes the health endpoint', async (t) => {
  const relay = await startTestServer(t, {});
  const response = await fetch(`http://127.0.0.1:${relay.server.address().port}/health`);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), {
    status: 'ok',
    service: 'racing-wheel-relay',
    rooms: 0,
  });
});

test('expires the pairing code after its TTL and cleans an unpaired room', async (t) => {
  const relay = await startTestServer(t, { codeTtlMs: 80 });
  const pc = relay.connectClient();
  await waitForEvent(pc, 'connect');
  const expiryStatus = waitForEvent(pc, 'phone:status', (status) => status.pairingExpired);
  const created = await emitAck(pc, 'pc:create', {});

  assert.equal(created.ok, true);
  assert.equal(created.expiresAt > Date.now(), true);
  await expiryStatus;
  assert.equal(relay.rooms.has(created.code), false);

  const phone = relay.connectClient();
  await waitForEvent(phone, 'connect');
  const joined = await emitAck(phone, 'phone:join', { code: created.code });
  assert.equal(joined.ok, false);
});

test('keeps an active session after code expiry, resets on phone disconnect, and allows a new code', async (t) => {
  const relay = await startTestServer(t, { codeTtlMs: 100 });
  const pc = relay.connectClient();
  await waitForEvent(pc, 'connect');
  const created = await emitAck(pc, 'pc:create', {});
  const expiredStatus = waitForEvent(pc, 'phone:status', (status) => status.pairingExpired && status.phoneConnected);
  const phone = relay.connectClient();
  await waitForEvent(phone, 'connect');
  assert.equal((await emitAck(phone, 'phone:join', { code: created.code })).ok, true);

  await expiredStatus;
  assert.equal(relay.rooms.has(created.code), false);

  const controlsReceived = waitForEvent(pc, 'controls:update', (controls) => controls.throttle === 0.75);
  assert.equal((await emitAck(phone, 'controls:update', {
    steering: 0,
    throttle: 0.75,
    brake: 0,
  })).ok, true);
  await controlsReceived;

  const resetPromise = waitForEvent(pc, 'controls:update', (controls) => controls.throttle === 0);
  const disconnectedStatusPromise = waitForEvent(pc, 'phone:status', (status) => status.pairingExpired && !status.phoneConnected);
  phone.disconnect();
  const reset = await resetPromise;
  assert.deepEqual(reset, neutralControls());
  const disconnectedStatus = await disconnectedStatusPromise;
  assert.equal(disconnectedStatus.pairingExpired, true);

  const renewed = await emitAck(pc, 'pc:create', {});
  assert.equal(renewed.ok, true);
  assert.notEqual(renewed.code, created.code);
  assert.equal(relay.rooms.has(renewed.code), true);
});

test('removes the room and notifies the phone when the PC disconnects', async (t) => {
  const relay = await startTestServer(t, {});
  const pc = relay.connectClient();
  await waitForEvent(pc, 'connect');
  const created = await emitAck(pc, 'pc:create', {});
  const phone = relay.connectClient();
  await waitForEvent(phone, 'connect');
  assert.equal((await emitAck(phone, 'phone:join', { code: created.code })).ok, true);

  const pcDisconnected = waitForEvent(phone, 'pc:status', (status) => !status.connected);
  pc.disconnect();
  await pcDisconnected;
  assert.equal(relay.rooms.has(created.code), false);
});

test('limits code attempts to eight per client address in one minute', async (t) => {
  const relay = await startTestServer(t, {});
  const phone = relay.connectClient();
  await waitForEvent(phone, 'connect');

  for (let attempt = 0; attempt < 8; attempt += 1) {
    const result = await emitAck(phone, 'phone:join', { code: '000000' });
    assert.equal(result.ok, false);
    assert.match(result.error, /Код не найден/);
  }
  const limited = await emitAck(phone, 'phone:join', { code: '000000' });
  assert.equal(limited.ok, false);
  assert.match(limited.error, /Слишком много попыток/);
});

test('does not trust client-supplied X-Forwarded-For when proxy trust is enabled', async (t) => {
  const relay = await startTestServer(t, { trustProxy: true });
  let finalResult;

  for (let attempt = 0; attempt < 9; attempt += 1) {
    const phone = relay.connectClient({ 'X-Forwarded-For': `198.51.100.${attempt + 1}` });
    await waitForEvent(phone, 'connect');
    finalResult = await emitAck(phone, 'phone:join', { code: '000000' });
    phone.disconnect();
  }

  assert.equal(finalResult.ok, false);
  assert.match(finalResult.error, /Слишком много попыток/);
});