const test = require('node:test');
const assert = require('node:assert');
const { createServer } = require('../server');

async function start(t) {
  const server = createServer();
  await new Promise((r) => server.listen(0, r));
  t.after(() => { server.closeAllConnections(); server.close(); });
  const base = `http://localhost:${server.address().port}`;
  return (path, body) => fetch(base + path, { method: 'POST', body: JSON.stringify(body ?? {}) });
}

test('קוד בן 4 ספרות, ורק מכשיר אחד יכול להצטרף', async (t) => {
  const post = await start(t);
  const { code } = await (await post('/api/rooms')).json();
  assert.match(code, /^\d{4}$/);
  assert.strictEqual((await post('/api/join', { code })).status, 200);
  assert.strictEqual((await post('/api/join', { code })).status, 404);
});

test('חסימה אחרי ניחושים רבים', async (t) => {
  const post = await start(t);
  for (let i = 0; i < 10; i++) await post('/api/join', { code: 'xxxx' });
  assert.strictEqual((await post('/api/join', { code: 'xxxx' })).status, 429);
});

test('אי אפשר לשלוח הודעה בלי אסימון', async (t) => {
  const post = await start(t);
  const { code } = await (await post('/api/rooms')).json();
  assert.strictEqual((await post('/api/signal', { code, token: 'no', data: {} })).status, 404);
});
