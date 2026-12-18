import { afterEach, beforeEach, describe, expect, test, vi } from 'vitest';
import { GET as cron } from '@/app/internal/umami/cron/route';
import { GET, POST } from '@/app/internal/umami/flush/route';
import { canBatchPageview, flushPageviews, queuePageview } from './pageview-queue';

const mocks = vi.hoisted(() => ({
  website: { findMany: vi.fn() },
  session: { createMany: vi.fn() },
  websiteEvent: { createMany: vi.fn() },
  transaction: vi.fn(),
  $queryRaw: vi.fn(),
}));

vi.mock('@/lib/prisma', () => ({ default: { transaction: mocks.transaction } }));
vi.mock('@/lib/clickhouse', () => ({ default: { enabled: false } }));
vi.mock('@/lib/kafka', () => ({ default: { enabled: false } }));

const website = '11111111-1111-4111-8111-111111111111';
const createdAt = new Date('2026-12-15T15:30:01Z');
const token = 'secret'.repeat(8);
const session = { websiteId: website, id: 'session', city: 'Secret City', createdAt };
const pageview = {
  websiteId: website,
  sessionId: session.id,
  visitId: 'visit',
  urlPath: '/sensitive-path',
  urlQuery: 'source=test',
  createdAt,
  eventType: 1,
};
const receive = () => queuePageview(session, pageview);
const request = (auth = token) =>
  new Request('https://test.invalid/internal/umami/flush', {
    headers: { authorization: `Bearer ${auth}` },
  });

const members = new Set<string>();
let fail: string;
let calls: string[];

beforeEach(() => {
  vi.clearAllMocks();
  vi.stubEnv('UMAMI_BATCH_WEBSITES', website);
  vi.stubEnv('UMAMI_BATCH_KEY', 'ab'.repeat(32));
  vi.stubEnv('UMAMI_BATCH_KV_REST_API_URL', 'https://test.upstash.io');
  vi.stubEnv('UMAMI_BATCH_KV_REST_API_TOKEN', 'redis-test-token');
  vi.stubEnv('CRON_SECRET', token);
  vi.stubEnv('UMAMI_BATCH_NEON_PROJECT', 'test-project');
  mocks.$queryRaw.mockResolvedValue([{ project: 'test-project' }]);
  vi.stubEnv('CLOUD_MODE', '');
  vi.stubEnv('CLICKHOUSE_URL', '');
  vi.spyOn(console, 'error').mockImplementation(() => {});
  mocks.website.findMany.mockResolvedValue([{ id: website, resetAt: null }]);
  mocks.transaction.mockImplementation(fn => fn(mocks));
  calls = [];
  fail = '';
  members.clear();
  vi.stubGlobal('fetch', async (url: string, options: RequestInit) => {
    expect(url).toBe('https://test.upstash.io');
    expect(options.redirect).toBe('error');
    expect(options.method).toBe('POST');
    expect(new Headers(options.headers).get('authorization')).toBe('Bearer redis-test-token');
    const [cmd, key, ...args] = JSON.parse(String(options.body));
    calls.push(cmd);
    expect(key).toBe(`umami:pageviews:v1:${process.env.VERCEL_ENV || 'local'}`);
    if (cmd === 'ZADD') members.add(args[1]);
    if (cmd === fail) return Response.json({ error: 'offline' }, { status: 503 });
    if (cmd === 'ZADD') return Response.json({ result: 1 });
    if (cmd === 'ZCARD') return Response.json({ result: members.size });
    if (cmd === 'ZRANGE') return Response.json({ result: [...members].slice(0, +args[1] + 1) });
    if (cmd === 'ZREM')
      return Response.json({ result: args.filter(id => members.delete(id)).length });
    throw new Error('Unexpected command');
  });
});

afterEach(() => {
  vi.unstubAllGlobals();
  vi.unstubAllEnvs();
});

describe('Opt-in pageview batching', () => {
  test('preview and production read different queues', async () => {
    const fetch = vi.fn(async () => Response.json({ result: 0 }));
    vi.stubGlobal('fetch', fetch);
    for (const environment of ['preview', 'production']) {
      vi.stubEnv('VERCEL_ENV', environment);
      vi.resetModules();
      const { queueDepth } = await import('./pageview-queue');
      await queueDepth();
      expect(fetch).toHaveBeenLastCalledWith(
        'https://test.upstash.io',
        expect.objectContaining({
          body: JSON.stringify(['ZCARD', `umami:pageviews:v1:${environment}`]),
        }),
      );
    }
    vi.resetModules();
  });

  test('only ordinary anonymous events for enrolled sites are eligible', () => {
    expect(canBatchPageview('event', { website })).toBe(true);
    for (const item of [
      { website: 'other' },
      { id: 'user' },
      { name: 'pay' },
      { data: {} },
      { timestamp: 0 },
    ]) {
      expect(canBatchPageview('event', { website, ...item })).toBe(false);
    }
    expect(canBatchPageview('identify', { website })).toBe(false);
    expect(canBatchPageview('performance', { website })).toBe(false);
    vi.stubEnv('UMAMI_BATCH_KEY', '');
    expect(canBatchPageview('event', { website })).toBe(false);
  });

  test('encrypts, normalizes and stores original timestamps without waking Postgres', async () => {
    await receive();
    await receive();
    expect(members.size).toBe(2);
    expect(mocks.transaction).not.toHaveBeenCalled();
    expect(calls).toEqual(['ZADD', 'ZADD']);
    for (const value of members) {
      expect(value).toMatch(/^[A-Za-z0-9_-]+$/);
      expect(Buffer.from(value, 'base64url').toString()).not.toContain(pageview.urlPath);
    }
    expect(await flushPageviews()).toEqual({ processed: 2, excluded: 0, pending: 0 });
    expect(mocks.transaction).toHaveBeenCalledTimes(1);
    const insert = mocks.websiteEvent.createMany.mock.calls[0][0];
    expect(insert.skipDuplicates).toBe(true);
    expect(insert.data[0]).toMatchObject({ ...pageview, createdAt: createdAt.toISOString() });
    expect(insert.data[0].id).not.toBe(insert.data[1].id);
    expect(mocks.session.createMany.mock.calls[0][0].skipDuplicates).toBe(true);
  });

  test('rejects unauthorized flushes and leaves an empty database asleep', async () => {
    expect((await GET(request('wrong'))).status).toBe(401);
    expect((await POST(request('x'.repeat(token.length)))).status).toBe(401);
    expect(calls).toEqual([]);
    expect(await (await GET(request())).json()).toEqual({ pending: 0 });
    expect((await POST(request())).status).toBe(200);
    expect(mocks.transaction).not.toHaveBeenCalled();
  });

  test('retains the full batch when Postgres rejects an insert', async () => {
    await receive();
    mocks.websiteEvent.createMany.mockRejectedValueOnce(new Error('suspended'));
    expect((await POST(request())).status).toBe(503);
    expect(members.size).toBe(1);
    expect(calls).not.toContain('ZREM');
    await flushPageviews();
    expect(members.size).toBe(0);
  });

  test('requires a pinned destination in production', () => {
    vi.stubEnv('VERCEL_ENV', 'production');
    vi.stubEnv('UMAMI_BATCH_NEON_PROJECT', '');
    expect(canBatchPageview('event', { website })).toBe(false);
  });

  test('authenticated cron leaves a batch intact on the wrong database and retries safely', async () => {
    await receive();
    expect((await cron(request('wrong'))).status).toBe(401);
    expect(await (await GET(request())).json()).toEqual({ pending: 1 });
    expect(mocks.transaction).not.toHaveBeenCalled();
    mocks.$queryRaw.mockResolvedValueOnce([{ project: 'wrong-project' }]);
    expect((await cron(request())).status).toBe(503);
    expect(mocks.website.findMany).not.toHaveBeenCalled();
    expect(members.size).toBe(1);
    expect(await (await cron(request())).json()).toEqual({ processed: 1, excluded: 0, pending: 0 });
    expect(await (await cron(request())).json()).toEqual({ processed: 0, excluded: 0, pending: 0 });
    expect(mocks.websiteEvent.createMany).toHaveBeenCalledTimes(1);
  });

  test.each(['ZADD', 'ZREM'])('reuses one event ID after an ambiguous %s result', async cmd => {
    fail = cmd;
    await receive();
    if (cmd === 'ZREM') await expect(flushPageviews()).rejects.toThrow();
    expect(members.size).toBe(1);
    fail = '';
    await flushPageviews();
    const writes = mocks.websiteEvent.createMany.mock.calls;
    expect(writes.length).toBe(2);
    expect(writes[0][0].data[0].id).toBe(writes[1][0].data[0].id);
    expect(members.size).toBe(0);
  });

  test('reports failure when neither destination confirms a write', async () => {
    fail = 'ZADD';
    mocks.transaction.mockRejectedValueOnce(new Error('suspended'));
    await expect(receive()).rejects.toThrow('Unable to record pageview');
  });

  test('a wrong encryption key cannot destroy or import a queued pageview', async () => {
    await receive();
    vi.stubEnv('UMAMI_BATCH_KEY', 'cd'.repeat(32));
    expect((await POST(request())).status).toBe(503);
    expect(members.size).toBe(1);
    expect(mocks.transaction).not.toHaveBeenCalled();
  });

  test('ignores deleted sites and visits from before the latest site reset', async () => {
    mocks.website.findMany.mockResolvedValueOnce([]);
    await receive();
    expect((await flushPageviews()).excluded).toBe(1);
    mocks.website.findMany.mockResolvedValueOnce([{ id: website, resetAt: createdAt }]);
    await receive();
    expect((await flushPageviews()).excluded).toBe(1);
    expect(mocks.websiteEvent.createMany).not.toHaveBeenCalled();
    expect(mocks.session.createMany).not.toHaveBeenCalled();
  });

  test('flushes multiple pages and preserves visits accepted during a commit', async () => {
    for (let i = 0; i < 101; i++) await receive();
    mocks.websiteEvent.createMany.mockImplementationOnce(async () => {
      await receive();
    });
    expect(await flushPageviews()).toEqual({ processed: 102, excluded: 0, pending: 0 });
    expect(mocks.transaction).toHaveBeenCalledTimes(2);
  });
});
