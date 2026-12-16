const assert = require('node:assert/strict');
const {io} = require('socket.io-client');
assert.equal(require('socket.io-client/package.json').version, '4.8.1');
const url = new URL(process.argv[2]);
assert.equal(url.hostname, '127.0.0.1');

const sockets = [];
const client = (options, namespace = '/secured') => {
  const socket = io(url.origin + namespace, {
    autoConnect: false, forceNew: true, reconnection: false,
    transports: ['websocket'], timeout: 2000, ...options,
  });
  sockets.push(socket);
  return socket;
};
const connected = socket => new Promise((resolve, reject) => {
  socket.once('connect', resolve);
  socket.once('connect_error', reject);
  socket.connect();
});
const denied = async options => {
  const socket = client(options);
  await assert.rejects(connected(socket), error => {
    assert.ok(['Authentication token is missing', 'Invalid token'].includes(error.message));
    return true;
  });
  assert.equal(socket.connected, false);
};
const ack = (socket, event, data) => socket.timeout(2000).emitWithAck(event, data);
(async () => {
  try {
    await denied({});
    await denied({auth: {token: 'fixture-rejected'}, extraHeaders: {Authorization: 'Bearer fixture-a'}});
    const a = client({auth: {token: 'fixture-a'}});
    const b = client({extraHeaders: {Authorization: 'Bearer fixture-b'}});
    const open = client({}, '/open');
    await Promise.all([connected(a), connected(b), connected(open)]);
    assert.deepEqual(await ack(open, 'probe', {}), {open: true});
    assert.deepEqual(await ack(a, 'subscribe', {room: 'group-b'}), {status: 'ok', room: 'group-a'});
    assert.deepEqual(await ack(b, 'subscribe', {room: 'group-a'}), {status: 'ok', room: 'group-b'});
    let bReceived = 0;
    b.on('notice', () => bReceived++);
    const notice = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error("room event timed out")), 2000);
      a.once("notice", data => { clearTimeout(timer); resolve(data); });
    });
    assert.deepEqual(await ack(a, 'publish', {}), {status: 'ok'});
    assert.deepEqual(await notice, {data: 'for-verified-room'});
    await new Promise(resolve => setTimeout(resolve, 150));
    assert.equal(bReceived, 0);
    console.log('PASS official Socket.IO client 4.8.1: namespace handshake denial, header/token auth, scoped rooms, implicit ack, and open namespace compatibility');
  } finally { for (const socket of sockets) socket.disconnect(); }
})().catch(error => { console.error(error); process.exitCode = 1; });
