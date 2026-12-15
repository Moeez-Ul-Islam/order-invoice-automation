const assert = require('assert');
const { Engine, computeTotals, backoffDelayMs } = require('./engine.js');
let passed = 0;
function test(name, fn) { fn(); passed++; console.log('ok -', name); }
const order = { customer: 'Acme Ltd', email: 'billing@acme.example', items: [{ name: 'Pro Plan', qty: 2, unitPrice: 50 }] };

test('totals: subtotal, discount, tax recomputed server side', () => {
  const t = computeTotals({ discountPct: 10, items: order.items }, 0.05);
  assert.deepStrictEqual(t, { subtotal: 100, discount: 10, tax: 4.5, total: 94.5 });
});

test('idempotency: same key + same payload returns same invoice, no duplicate', () => {
  const e = new Engine();
  const a = e.submit(order, 'order-key-0001');
  const b = e.submit(order, 'order-key-0001');
  assert.strictEqual(b.duplicate, true);
  assert.strictEqual(a.invoice.number, b.invoice.number);
  assert.strictEqual(e.invoices.length, 1);
  assert.strictEqual(e.stats.duplicatesBlocked, 1);
});

test('idempotency: same key + different payload is a 409 conflict', () => {
  const e = new Engine();
  e.submit(order, 'order-key-0002');
  assert.throws(
    () => e.submit({ ...order, items: [{ name: 'Pro Plan', qty: 9, unitPrice: 50 }] }, 'order-key-0002'),
    (err) => err.code === 409
  );
});

test('validation: bad email and empty items rejected with 422', () => {
  const e = new Engine();
  assert.throws(() => e.submit({ customer: 'X', email: 'nope', items: [] }, 'order-key-0003'),
    (err) => err.code === 422);
  assert.throws(() => e.submit(order, 'short'), (err) => err.code === 422);
});

test('batching: 7 orders flush as batches of 5 and 2', () => {
  const e = new Engine({ batchSize: 5 });
  for (let i = 0; i < 7; i++) e.submit(order, 'batch-key-000' + i);
  const res = e.flush('batch full');
  assert.strictEqual(res.length, 7);
  assert.strictEqual(e.stats.batches, 2);
  assert.strictEqual(e.invoices.filter(i => i.batchId === 'BATCH-1').length, 5);
  assert.strictEqual(e.invoices.filter(i => i.batchId === 'BATCH-2').length, 2);
  assert.ok(e.invoices.every(i => i.status === 'SENT'));
});

test('retries: fails twice, succeeds on third attempt with growing backoff', () => {
  const e = new Engine({ sender: (inv, attempt) => attempt >= 3 });
  e.submit(order, 'retry-key-0001');
  e.flush('test');
  const inv = e.invoices[0];
  assert.strictEqual(inv.status, 'SENT');
  assert.strictEqual(inv.attempts.length, 3);
  assert.ok(inv.attempts[1].retryInMs > inv.attempts[0].retryInMs);
  assert.strictEqual(e.stats.retries, 2);
});

test('dead letter queue: always failing provider parks invoice, replay recovers it', () => {
  let fail = true;
  const e = new Engine({ sender: () => !fail });
  e.submit(order, 'dlq-key-00001');
  e.flush('test');
  assert.strictEqual(e.invoices[0].status, 'FAILED_DLQ');
  assert.strictEqual(e.dlq.length, 1);
  fail = false;
  e.replayDlq();
  assert.strictEqual(e.invoices[0].status, 'SENT');
  assert.strictEqual(e.dlq.length, 0);
});

test('backoff is exponential and capped', () => {
  const d1 = backoffDelayMs(1, 500, 8000, 'k');
  const d3 = backoffDelayMs(3, 500, 8000, 'k');
  const d9 = backoffDelayMs(9, 500, 8000, 'k');
  assert.ok(d3 > d1);
  assert.ok(d9 <= 8000 + 250);
});

test('invoice number is deterministic from idempotency key', () => {
  const a = new Engine().submit(order, 'same-key-12345').invoice.number;
  const b = new Engine().submit(order, 'same-key-12345').invoice.number;
  assert.strictEqual(a, b);
});

console.log('\n' + passed + '/' + passed + ' tests passed');
