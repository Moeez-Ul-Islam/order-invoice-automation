# Order to Invoice Automation (n8n)

A customer places an order. The workflow validates it, generates an invoice
and delivers it. Built to survive the three things that break naive
automations: duplicate submits, traffic spikes and flaky providers.

**Live demo:** https://moeez-ul-islam.github.io/order-invoice-automation/

## Techniques used

### 1. Idempotency
Every order carries an `Idempotency-Key`. The workflow stores the key with a
hash of the order payload.

- Same key + same payload: the existing invoice is returned. No second
  invoice, no double charge. This makes client retries and double clicks safe.
- Same key + different payload: rejected with `409 Conflict`. A key can
  never be reused to change an order.
- Invoice number is derived deterministically from the key, so the same
  order always maps to the same invoice number.

### 2. Batching
Invoices are queued and flushed in batches of 5, or every minute by a
schedule trigger when the batch is not full. The provider receives steady
batches instead of one request per order, which keeps rate limits and costs
under control during spikes. Delivery still runs per invoice, so one bad
invoice never blocks the rest of the batch.

### 3. Retries with exponential backoff
Delivery retries up to 3 times with a growing wait (500 ms, 1 s, 2 s) plus
jitter, so a recovering provider is not hit by every retry at the same
moment. In the n8n workflow this is the node retry setting
(`retryOnFail`, `maxTries`, `waitBetweenTries`) on the delivery node.

### 4. Dead letter queue (DLQ)
An invoice that still fails after all retries is parked in a dead letter
queue with the error and timestamp. Nothing is silently lost. It can be
inspected and replayed once the provider is healthy.

### 5. Server-side totals
Subtotal, discount and tax are recomputed inside the workflow. A total sent
by the client is never trusted.

## Files

| File | What it is |
|---|---|
| `n8n-workflow.json` | Importable n8n workflow (23 nodes, webhook + schedule trigger) |
| `build_workflow.py` | Generator that builds the workflow JSON |
| `engine.js` | Same logic as a tested JavaScript engine (browser + Node) |
| `engine.test.js` | 9 tests: idempotency, conflict, batching, retries, DLQ, backoff |
| `index.html` | Interactive dashboard demo using `engine.js` |

## Run the tests

```bash
node engine.test.js
# 9/9 tests passed
```

## Import into n8n

1. In n8n: **Workflows → Import from File** and pick `n8n-workflow.json`.
2. Activate the workflow. The webhook path is `order-invoice`.
3. Send an order:

```bash
curl -X POST https://your-n8n.example/webhook/order-invoice \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: ord-2026-0001" \
  -d '{
    "customer": "Acme Ltd",
    "email": "billing@acme.example",
    "discountPct": 10,
    "items": [{ "name": "Pro Plan", "qty": 2, "unitPrice": 49 }]
  }'
```

Send the exact same request again and you get the same invoice back with
`Duplicate blocked`. Change the quantity but keep the key and you get `409`.

## Honest limits of this demo

- The delivery provider is simulated. In production the delivery Code node
  is replaced with a real HTTP Request or email node, keeping the same
  retry settings.
- The idempotency store and queue use n8n workflow static data, which is
  fine for a demo. In production they move to Postgres, where a
  `UNIQUE` constraint on `idempotency_key` makes the check race-proof
  under concurrent requests, and the queue becomes a table claimed with
  `SELECT ... FOR UPDATE SKIP LOCKED`.
- Tax rate is a flat 5% in the demo. Real tax rules plug into the
  validation node.

## Stack

n8n, JavaScript, webhooks, schedule triggers, GitHub Pages.
