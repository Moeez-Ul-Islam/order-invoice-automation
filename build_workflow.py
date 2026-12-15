import json, uuid

def node(name, ntype, version, pos, params=None, **extra):
    n = {"parameters": params or {}, "id": str(uuid.uuid4()), "name": name,
         "type": ntype, "typeVersion": version, "position": pos}
    n.update(extra)
    return n

def code(js): return {"jsCode": js}

VALIDATE = r"""
// 1) Validate the order and recompute totals on the server.
// Never trust a total sent by the client.
const body = $input.first().json.body || $input.first().json;
const headers = $input.first().json.headers || {};
const key = headers['idempotency-key'] || body.idempotencyKey || '';
const errors = [];
if (!key || key.length < 8) errors.push('Idempotency-Key header required (min 8 chars)');
if (!body.customer) errors.push('customer required');
if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(body.email || '')) errors.push('valid email required');
if (!Array.isArray(body.items) || body.items.length === 0) errors.push('at least one item required');
(body.items || []).forEach((it, i) => {
  if (!it.name) errors.push(`items[${i}].name required`);
  if (!Number.isInteger(it.qty) || it.qty <= 0) errors.push(`items[${i}].qty must be a positive integer`);
  if (typeof it.unitPrice !== 'number' || it.unitPrice < 0) errors.push(`items[${i}].unitPrice must be >= 0`);
});
const round2 = n => Math.round(n * 100) / 100;
const subtotal = (body.items || []).reduce((s, it) => s + it.qty * it.unitPrice, 0);
const discount = subtotal * (body.discountPct || 0) / 100;
const tax = (subtotal - discount) * 0.05;
return [{ json: {
  valid: errors.length === 0, errors, idempotencyKey: key,
  order: { customer: body.customer, email: body.email, currency: body.currency || 'USD',
           discountPct: body.discountPct || 0, items: body.items || [] },
  totals: { subtotal: round2(subtotal), discount: round2(discount),
            tax: round2(tax), total: round2(subtotal - discount + tax) }
}}];
"""

IDEMPOTENCY = r"""
// 2) Idempotency check.
// Same key + same payload  -> return the existing invoice (no duplicate).
// Same key + other payload -> 409 conflict.
// Demo store is workflow static data. In production use Postgres with a
// UNIQUE constraint on idempotency_key so concurrent requests cannot race.
const store = $getWorkflowStaticData('global');
store.invoices = store.invoices || {};
store.queue = store.queue || [];
const { order, totals, idempotencyKey } = $input.first().json;

function hash(str) {
  let h = 0x811c9dc5;
  for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 0x01000193) >>> 0; }
  return ('0000000' + h.toString(16)).slice(-8);
}
const canonical = JSON.stringify({
  customer: String(order.customer).trim().toLowerCase(),
  email: String(order.email).trim().toLowerCase(),
  currency: order.currency, discountPct: order.discountPct,
  items: [...order.items].sort((a, b) => a.name.localeCompare(b.name))
});
const payloadHash = hash(canonical);
const existing = store.invoices[idempotencyKey];

if (existing && existing.payloadHash !== payloadHash) {
  return [{ json: { conflict: true, duplicate: false, statusCode: 409,
    error: 'Idempotency-Key already used with a different payload' } }];
}
if (existing) {
  return [{ json: { conflict: false, duplicate: true, statusCode: 200,
    message: 'Duplicate blocked. Existing invoice returned.',
    invoice: existing.invoice } }];
}
const invoice = {
  number: 'INV-' + hash(idempotencyKey).toUpperCase(),
  idempotencyKey, payloadHash,
  customer: order.customer, email: order.email, currency: order.currency,
  items: order.items, discountPct: order.discountPct, totals,
  status: 'QUEUED', createdAt: new Date().toISOString()
};
store.invoices[idempotencyKey] = { payloadHash, invoice };
return [{ json: { conflict: false, duplicate: false, invoice } }];
"""

ENQUEUE = r"""
// 3) Batching: queue the invoice. Flush when 5 are waiting,
// otherwise the schedule trigger flushes the partial batch every minute.
const store = $getWorkflowStaticData('global');
store.queue = store.queue || [];
const { invoice } = $input.first().json;
store.queue.push(invoice);
return [{ json: { invoice, queued: store.queue.length, batchReady: store.queue.length >= 5 } }];
"""

FLUSH = r"""
// 4) Flush one batch (max 5 here, raise for production throughput).
// Returns one item per invoice so delivery retries run per invoice,
// not for the whole batch.
const store = $getWorkflowStaticData('global');
store.queue = store.queue || [];
store.batchSeq = (store.batchSeq || 0) + 1;
const batch = store.queue.splice(0, 5);
if (batch.length === 0) return [{ json: { empty: true } }];
return batch.map(invoice => ({ json: {
  invoice: { ...invoice, status: 'GENERATED', batchId: 'BATCH-' + store.batchSeq }
}}));
"""

DELIVER = r"""
// 5) Deliver the invoice.
// Demo provider is simulated. In production replace this Code node with an
// HTTP Request / email node and KEEP the retry settings on the node:
// retryOnFail = true, maxTries = 3, waitBetweenTries = 2000 ms.
// n8n then retries transient provider failures with a growing wait.
const { invoice } = $input.first().json;
if (!invoice) return [{ json: { empty: true } }];
// Simulated provider call. Swap for a real API request.
const delivered = true;
if (!delivered) throw new Error('Invoice provider returned 503');
return [{ json: { invoice: { ...invoice, status: 'SENT', sentAt: new Date().toISOString() } } }];
"""

MARK_SENT = r"""
// 6) Persist final status back into the idempotency store,
// so a later duplicate submit returns the SENT invoice.
const store = $getWorkflowStaticData('global');
store.invoices = store.invoices || {};
const { invoice } = $input.first().json;
if (invoice && store.invoices[invoice.idempotencyKey]) {
  store.invoices[invoice.idempotencyKey].invoice = invoice;
}
return [{ json: { statusCode: 201, message: 'Invoice generated and delivered', invoice } }];
"""

DLQ = r"""
// 7) Dead letter queue: delivery failed after all retries.
// Park the invoice for inspection and manual replay instead of losing it.
const store = $getWorkflowStaticData('global');
store.dlq = store.dlq || [];
const item = $input.first().json;
const invoice = item.invoice || null;
if (invoice) {
  invoice.status = 'FAILED_DLQ';
  store.dlq.push({ invoice, failedAt: new Date().toISOString(), error: item.error?.message || 'delivery failed' });
  if (store.invoices?.[invoice.idempotencyKey]) store.invoices[invoice.idempotencyKey].invoice = invoice;
}
return [{ json: { statusCode: 202, message: 'Invoice parked in dead letter queue for replay', invoice } }];
"""

def if_node(name, pos, field):
    return node(name, "n8n-nodes-base.if", 2.2, pos, {
        "conditions": {
            "options": {"caseSensitive": True, "leftValue": "", "typeValidation": "strict", "version": 2},
            "conditions": [{
                "id": str(uuid.uuid4()),
                "leftValue": "={{ $json." + field + " }}",
                "rightValue": True,
                "operator": {"type": "boolean", "operation": "true", "singleValue": True}
            }],
            "combinator": "and"
        },
        "options": {}
    })

def respond(name, pos):
    return node(name, "n8n-nodes-base.respondToWebhook", 1.1, pos, {
        "respondWith": "json",
        "responseBody": "={{ JSON.stringify($json) }}",
        "options": {"responseCode": "={{ $json.statusCode || 200 }}"}
    })

nodes = [
    node("Webhook Order Intake", "n8n-nodes-base.webhook", 2, [0, 300], {
        "httpMethod": "POST", "path": "order-invoice", "responseMode": "responseNode", "options": {}
    }, webhookId=str(uuid.uuid4())),
    node("Validate Order", "n8n-nodes-base.code", 2, [220, 300], code(VALIDATE)),
    if_node("Valid?", [440, 300], "valid"),
    node("Idempotency Check", "n8n-nodes-base.code", 2, [660, 220], code(IDEMPOTENCY)),
    if_node("Duplicate?", [880, 220], "duplicate"),
    if_node("Conflict?", [880, 380], "conflict"),
    node("Enqueue For Batch", "n8n-nodes-base.code", 2, [1100, 460], code(ENQUEUE)),
    if_node("Batch Full?", [1320, 460], "batchReady"),
    node("Flush Batch", "n8n-nodes-base.code", 2, [1540, 380], code(FLUSH)),
    node("Deliver Invoice", "n8n-nodes-base.code", 2, [1760, 380], code(DELIVER),
         retryOnFail=True, maxTries=3, waitBetweenTries=2000, onError="continueErrorOutput"),
    node("Mark Sent", "n8n-nodes-base.code", 2, [1980, 300], code(MARK_SENT)),
    node("Dead Letter Queue", "n8n-nodes-base.code", 2, [1980, 480], code(DLQ)),
    node("Schedule Batch Flush", "n8n-nodes-base.scheduleTrigger", 1.2, [1540, 640], {
        "rule": {"interval": [{"field": "minutes", "minutesInterval": 1}]}
    }),
    node("Flush Partial Batch", "n8n-nodes-base.code", 2, [1760, 640], code(FLUSH)),
    node("Deliver Invoice (Scheduled)", "n8n-nodes-base.code", 2, [1980, 640], code(DELIVER),
         retryOnFail=True, maxTries=3, waitBetweenTries=2000, onError="continueErrorOutput"),
    node("Mark Sent (Scheduled)", "n8n-nodes-base.code", 2, [2200, 580], code(MARK_SENT)),
    node("Dead Letter Queue (Scheduled)", "n8n-nodes-base.code", 2, [2200, 720], code(DLQ)),
    respond("Respond Invalid 422", [660, 520]),
    respond("Respond Duplicate Invoice", [1100, 120]),
    respond("Respond Conflict 409", [1100, 300]),
    respond("Respond Accepted 202", [1540, 560]),
    respond("Respond Invoice Created", [2200, 300]),
    respond("Respond Parked In DLQ", [2200, 480]),
]

def conn(*targets):
    return {"main": [[{"node": t, "type": "main", "index": 0} for t in targets]]}

def conn2(true_t, false_t):
    return {"main": [
        [{"node": true_t, "type": "main", "index": 0}],
        [{"node": false_t, "type": "main", "index": 0}],
    ]}

connections = {
    "Webhook Order Intake": conn("Validate Order"),
    "Validate Order": conn("Valid?"),
    "Valid?": conn2("Idempotency Check", "Respond Invalid 422"),
    "Idempotency Check": conn("Duplicate?"),
    "Duplicate?": conn2("Respond Duplicate Invoice", "Conflict?"),
    "Conflict?": conn2("Respond Conflict 409", "Enqueue For Batch"),
    "Enqueue For Batch": conn("Batch Full?"),
    "Batch Full?": conn2("Flush Batch", "Respond Accepted 202"),
    "Flush Batch": conn("Deliver Invoice"),
    "Deliver Invoice": {"main": [
        [{"node": "Mark Sent", "type": "main", "index": 0}],
        [{"node": "Dead Letter Queue", "type": "main", "index": 0}],
    ]},
    "Mark Sent": conn("Respond Invoice Created"),
    "Dead Letter Queue": conn("Respond Parked In DLQ"),
    "Schedule Batch Flush": conn("Flush Partial Batch"),
    "Flush Partial Batch": conn("Deliver Invoice (Scheduled)"),
    "Deliver Invoice (Scheduled)": {"main": [
        [{"node": "Mark Sent (Scheduled)", "type": "main", "index": 0}],
        [{"node": "Dead Letter Queue (Scheduled)", "type": "main", "index": 0}],
    ]},
}

workflow = {
    "name": "Order to Invoice — Idempotency, Batching, Retries, DLQ",
    "nodes": nodes,
    "connections": connections,
    "active": False,
    "settings": {"executionOrder": "v1"},
    "pinData": {},
    "meta": {"templateCredsSetupCompleted": True}
}

with open("n8n-workflow.json", "w") as f:
    json.dump(workflow, f, indent=2)
print(f"nodes={len(nodes)} connections={len(connections)}")
