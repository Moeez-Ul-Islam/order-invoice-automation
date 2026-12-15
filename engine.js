/* Order to Invoice engine.
   Same logic runs in the browser dashboard, in Node tests,
   and mirrored inside the n8n Code nodes. */
(function (root, factory) {
  if (typeof module === 'object' && module.exports) module.exports = factory();
  else root.InvoiceEngine = factory();
})(typeof self !== 'undefined' ? self : this, function () {
  'use strict';

  function hashString(str) {
    var h1 = 0x811c9dc5, h2 = 0x01000193;
    for (var i = 0; i < str.length; i++) {
      h1 ^= str.charCodeAt(i);
      h1 = Math.imul(h1, 0x01000193) >>> 0;
      h2 = Math.imul(h2 ^ str.charCodeAt(i), 0x85ebca6b) >>> 0;
    }
    return ('0000000' + h1.toString(16)).slice(-8) + ('0000000' + h2.toString(16)).slice(-8);
  }

  function canonicalOrder(order) {
    var items = (order.items || []).map(function (it) {
      return { name: String(it.name), qty: Number(it.qty), unitPrice: Number(it.unitPrice) };
    }).sort(function (a, b) { return a.name.localeCompare(b.name); });
    return JSON.stringify({
      customer: String(order.customer || '').trim().toLowerCase(),
      email: String(order.email || '').trim().toLowerCase(),
      currency: order.currency || 'USD',
      discountPct: Number(order.discountPct || 0),
      items: items
    });
  }

  function round2(n) { return Math.round(n * 100) / 100; }

  function computeTotals(order, taxRate) {
    var subtotal = (order.items || []).reduce(function (s, it) {
      return s + Number(it.qty) * Number(it.unitPrice);
    }, 0);
    var discount = subtotal * Number(order.discountPct || 0) / 100;
    var taxable = subtotal - discount;
    var tax = taxable * taxRate;
    return {
      subtotal: round2(subtotal),
      discount: round2(discount),
      tax: round2(tax),
      total: round2(taxable + tax)
    };
  }

  function validateOrder(order, idempotencyKey) {
    var errors = [];
    if (!idempotencyKey || String(idempotencyKey).length < 8) errors.push('Idempotency-Key header is required (min 8 chars).');
    if (!order || !String(order.customer || '').trim()) errors.push('customer is required.');
    if (!order || !/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(String(order.email || ''))) errors.push('a valid email is required.');
    if (!order || !Array.isArray(order.items) || order.items.length === 0) errors.push('at least one item is required.');
    (order && order.items || []).forEach(function (it, i) {
      if (!String(it.name || '').trim()) errors.push('items[' + i + '].name is required.');
      if (!Number.isInteger(Number(it.qty)) || Number(it.qty) <= 0) errors.push('items[' + i + '].qty must be a positive integer.');
      if (isNaN(Number(it.unitPrice)) || Number(it.unitPrice) < 0) errors.push('items[' + i + '].unitPrice must be >= 0.');
    });
    return errors;
  }

  /* Exponential backoff with deterministic jitter, capped. */
  function backoffDelayMs(attempt, baseDelayMs, capMs, seedKey) {
    var exp = Math.min(baseDelayMs * Math.pow(2, attempt - 1), capMs);
    var jitter = parseInt(hashString(seedKey + ':' + attempt).slice(0, 4), 16) % 250;
    return exp + jitter;
  }

  function Engine(opts) {
    opts = opts || {};
    this.batchSize = opts.batchSize || 5;
    this.batchWindowMs = opts.batchWindowMs || 4000;
    this.maxRetries = opts.maxRetries || 3;
    this.baseDelayMs = opts.baseDelayMs || 500;
    this.capDelayMs = opts.capDelayMs || 8000;
    this.taxRate = opts.taxRate != null ? opts.taxRate : 0.05;
    this.sender = opts.sender || function () { return true; };
    this.store = new Map();      /* idempotencyKey -> record */
    this.queue = [];             /* invoices waiting for batch flush */
    this.invoices = [];
    this.dlq = [];               /* dead letter queue */
    this.events = [];
    this.stats = { orders: 0, duplicatesBlocked: 0, conflicts: 0, batches: 0, retries: 0 };
    this.batchSeq = 0;
  }

  Engine.prototype.log = function (type, message) {
    this.events.push({ type: type, message: message, at: new Date().toISOString() });
  };

  Engine.prototype.submit = function (order, idempotencyKey) {
    var errors = validateOrder(order, idempotencyKey);
    if (errors.length) {
      var e = new Error(errors.join(' ')); e.code = 422; e.errors = errors; throw e;
    }
    var payloadHash = hashString(canonicalOrder(order));
    var existing = this.store.get(idempotencyKey);
    if (existing) {
      if (existing.payloadHash !== payloadHash) {
        this.stats.conflicts++;
        this.log('conflict', 'Same Idempotency-Key with a different payload. Rejected with 409.');
        var c = new Error('Idempotency-Key already used with a different payload.');
        c.code = 409; throw c;
      }
      this.stats.duplicatesBlocked++;
      this.log('duplicate', 'Duplicate submit blocked. Returned existing ' + existing.invoice.number + '. No new invoice created.');
      return { duplicate: true, statusCode: 200, invoice: existing.invoice };
    }

    var totals = computeTotals(order, this.taxRate);
    var invoice = {
      number: 'INV-' + hashString(idempotencyKey).slice(0, 8).toUpperCase(),
      idempotencyKey: idempotencyKey,
      payloadHash: payloadHash,
      customer: order.customer,
      email: order.email,
      currency: order.currency || 'USD',
      items: order.items,
      discountPct: Number(order.discountPct || 0),
      totals: totals,
      status: 'QUEUED',
      attempts: [],
      batchId: null,
      createdAt: new Date().toISOString()
    };
    this.store.set(idempotencyKey, { payloadHash: payloadHash, invoice: invoice });
    this.invoices.push(invoice);
    this.queue.push(invoice);
    this.stats.orders++;
    this.log('queued', 'Order accepted. ' + invoice.number + ' queued (' + this.queue.length + '/' + this.batchSize + ' in batch).');
    return { duplicate: false, statusCode: 202, invoice: invoice, batchReady: this.queue.length >= this.batchSize };
  };

  Engine.prototype.deliver = function (invoice) {
    for (var attempt = 1; attempt <= this.maxRetries; attempt++) {
      var ok = false, err = null;
      try { ok = this.sender(invoice, attempt) !== false; }
      catch (ex) { err = ex.message; }
      if (ok) {
        invoice.attempts.push({ attempt: attempt, result: 'sent' });
        invoice.status = 'SENT';
        this.log('sent', invoice.number + ' delivered to ' + invoice.email + ' on attempt ' + attempt + '.');
        return true;
      }
      var delay = attempt < this.maxRetries
        ? backoffDelayMs(attempt, this.baseDelayMs, this.capDelayMs, invoice.idempotencyKey) : 0;
      invoice.attempts.push({ attempt: attempt, result: 'failed', error: err || 'provider error', retryInMs: delay });
      if (attempt < this.maxRetries) {
        this.stats.retries++;
        this.log('retry', invoice.number + ' delivery failed (attempt ' + attempt + '). Retrying in ' + delay + ' ms (exponential backoff + jitter).');
      }
    }
    invoice.status = 'FAILED_DLQ';
    this.dlq.push(invoice);
    this.log('dlq', invoice.number + ' failed after ' + this.maxRetries + ' attempts. Moved to dead letter queue for manual replay.');
    return false;
  };

  /* Flush queued invoices in batches of batchSize.
     Called when a batch fills, or by the schedule trigger when the window expires. */
  Engine.prototype.flush = function (reason) {
    var results = [];
    while (this.queue.length) {
      var batch = this.queue.splice(0, this.batchSize);
      this.batchSeq++;
      this.stats.batches++;
      var batchId = 'BATCH-' + this.batchSeq;
      this.log('batch', 'Flushing ' + batchId + ' with ' + batch.length + ' invoice(s). Reason: ' + (reason || 'manual') + '.');
      for (var i = 0; i < batch.length; i++) {
        batch[i].batchId = batchId;
        batch[i].status = 'GENERATED';
        this.log('generated', batch[i].number + ' generated. Total ' + batch[i].currency + ' ' + batch[i].totals.total.toFixed(2) + '.');
        results.push({ invoice: batch[i], delivered: this.deliver(batch[i]) });
      }
    }
    return results;
  };

  Engine.prototype.replayDlq = function () {
    var items = this.dlq.splice(0, this.dlq.length);
    var self = this;
    return items.map(function (inv) {
      inv.attempts = [];
      self.log('replay', 'Replaying ' + inv.number + ' from dead letter queue.');
      return { invoice: inv, delivered: self.deliver(inv) };
    });
  };

  return {
    Engine: Engine,
    validateOrder: validateOrder,
    computeTotals: computeTotals,
    canonicalOrder: canonicalOrder,
    hashString: hashString,
    backoffDelayMs: backoffDelayMs
  };
});
