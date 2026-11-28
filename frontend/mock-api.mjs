import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';

const PORT = Number(process.env.PORT ?? 3000);
const DELAY_MS = 600;
const force409 = process.argv.includes('--409');

// Mirrors the development seeder in Payments.Api so the offline mock tells the same story.
const balances = new Map([
  ['11111111-1111-1111-1111-111111111111', 5_000_000],
  ['22222222-2222-2222-2222-222222222222', 5_000_000],
]);
const sagas = new Map();
const claims = new Map();

const server = createServer((req, res) => {
  const sendJson = (status, payload) => {
    res.writeHead(status, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify(payload));
  };

  const path = (req.url ?? '/').split('?')[0];

  if (req.method === 'OPTIONS') {
    res.writeHead(204, {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, X-Mock-Status',
    });
    res.end();
    return;
  }

  if (req.method === 'GET') {
    const balanceMatch = /^\/api\/payers\/([^/]+)\/balance$/.exec(path);
    if (balanceMatch) {
      const payerId = balanceMatch[1];
      sendJson(200, { payerId, availableBalance: balances.get(payerId) ?? 0 });
      return;
    }

    const sagaMatch = /^\/api\/sagas\/([^/]+)$/.exec(path);
    if (sagaMatch) {
      const saga = sagas.get(sagaMatch[1]);
      if (!saga) {
        sendJson(404, { title: 'Not found' });
        return;
      }
      sendJson(200, saga);
      return;
    }
  }

  if (req.method !== 'POST' || path !== '/api/claims/settle') {
    sendJson(404, { title: 'Not found' });
    return;
  }

  let raw = '';
  req.setEncoding('utf8');
  req.on('data', (chunk) => {
    raw += chunk;
  });
  req.on('end', () => {
    let body = {};
    try {
      body = raw ? JSON.parse(raw) : {};
    } catch {
      sendJson(400, { title: 'Invalid JSON body' });
      return;
    }

    // Idempotent replay of an already-settled claim, exactly like the real ledger.
    const existing = claims.get(body.claimId);
    if (existing && existing.state === 2) {
      sendJson(200, existing);
      return;
    }

    const wants409 =
      force409 ||
      req.headers['x-mock-status'] === '409' ||
      String(body.providerNpi ?? '').startsWith('999');
    const amount = Number(body.amount ?? 0);
    const traceId = randomUUID().replaceAll('-', '');

    setTimeout(() => {
      if (wants409) {
        const saga = {
          sagaId: randomUUID(),
          claimId: body.claimId,
          amount,
          state: 3,
          traceId,
          failureReason: 'Mock clearinghouse rejected ACH settlement; reservation compensated.',
          isTransient: false,
        };
        sagas.set(saga.sagaId, saga);
        claims.set(body.claimId, saga);
        sendJson(409, {
          type: 'https://httpstatuses.io/409',
          title: 'Saga compensated',
          status: 409,
          detail: saga.failureReason,
          failureReason: saga.failureReason,
          state: 3,
          isTransient: false,
          sagaId: saga.sagaId,
          claimId: saga.claimId,
          amount,
          traceId,
          saga,
        });
        return;
      }

      if (balances.has(body.payerId)) {
        balances.set(body.payerId, balances.get(body.payerId) - amount);
      }

      const saga = {
        sagaId: randomUUID(),
        claimId: body.claimId,
        amount,
        state: 2,
        traceId,
        failureReason: null,
        isTransient: false,
      };
      sagas.set(saga.sagaId, saga);
      claims.set(body.claimId, saga);
      sendJson(200, saga);
    }, DELAY_MS);
  });
});

server.listen(PORT, () => {
  console.log(
    `[mock-api] listening on http://localhost:${PORT} (delay ${DELAY_MS}ms${force409 ? ', forcing 409' : ''})`
  );
});
