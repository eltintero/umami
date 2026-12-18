import { createCipheriv, createDecipheriv, randomBytes } from 'node:crypto';
import type { Prisma } from '@/generated/prisma/client';
import type { SaveEventArgs } from '@/queries/sql/events/saveEvent';
import { COLLECTION_TYPE } from './constants';

// A preview worker must never acknowledge production events, even on shared free Redis.
const QUEUE = `umami:pageviews:v1:${process.env.VERCEL_ENV || 'local'}`;
const PAGE_SIZE = 100;
const MAX_PAGES = 10;

type Pageview = {
  session: Prisma.SessionCreateManyInput;
  event: Prisma.WebsiteEventCreateManyInput;
};

function credentials() {
  const url = process.env.UMAMI_BATCH_KV_REST_API_URL;
  const token = process.env.UMAMI_BATCH_KV_REST_API_TOKEN;
  const key = process.env.UMAMI_BATCH_KEY;
  if (
    !url ||
    !/^https:\/\/[a-z0-9-]+\.upstash\.io\/?$/i.test(url) ||
    !token ||
    !/^[0-9a-f]{64}$/i.test(key || '') ||
    (process.env.CRON_SECRET?.length || 0) < 32 ||
    (process.env.VERCEL_ENV === 'production' && !process.env.UMAMI_BATCH_NEON_PROJECT)
  ) {
    return null;
  }
  return { url, token, key: Buffer.from(key, 'hex') };
}

export function canBatchPageview(
  type: string,
  payload: { website?: string; name?: string; id?: string; timestamp?: number; data?: unknown },
) {
  return (
    type === COLLECTION_TYPE.event &&
    !process.env.CLOUD_MODE &&
    !process.env.CLICKHOUSE_URL &&
    !payload.name &&
    !payload.id &&
    payload.data === undefined &&
    payload.timestamp === undefined &&
    !!payload.website &&
    !!process.env.UMAMI_BATCH_WEBSITES?.split(',').some(id => id.trim() === payload.website) &&
    !!credentials()
  );
}

async function redis(command: (string | number)[]) {
  const config = credentials();
  if (!config) throw new Error('Pageview queue configuration incomplete');
  const response = await fetch(config.url, {
    method: 'POST',
    cache: 'no-store',
    redirect: 'error',
    signal: AbortSignal.timeout(5000),
    headers: { Authorization: `Bearer ${config.token}`, 'Content-Type': 'application/json' },
    body: JSON.stringify(command),
  });
  if (!response.ok) throw new Error('Queue unavailable');
  const body = await response.json();
  if (body.error || body.result == null) throw new Error('Queue command failed');
  return body.result;
}

// Encrypt only the bounded Postgres rows. The original request, IP, headers and UA stay out.
function seal(value: string) {
  const nonce = randomBytes(12);
  const cipher = createCipheriv('aes-256-gcm', credentials().key, nonce);
  cipher.setAAD(Buffer.from(QUEUE));
  const ciphertext = Buffer.concat([cipher.update(value, 'utf8'), cipher.final()]);
  return Buffer.concat([nonce, cipher.getAuthTag(), ciphertext]).toString('base64url');
}

function open(member: string): Pageview {
  const data = Buffer.from(member, 'base64url');
  const decipher = createDecipheriv('aes-256-gcm', credentials().key, data.subarray(0, 12));
  decipher.setAAD(Buffer.from(QUEUE));
  decipher.setAuthTag(data.subarray(12, 28));
  return JSON.parse(
    Buffer.concat([decipher.update(data.subarray(28)), decipher.final()]).toString(),
  );
}

async function persist(items: Pageview[]) {
  const { default: prisma } = await import('./prisma');
  let excluded = 0;
  await prisma.transaction(async (tx: Prisma.TransactionClient) => {
    // A misconfigured database would make real sites look deleted. Never drain into it.
    const expected = process.env.UMAMI_BATCH_NEON_PROJECT;
    if (expected) {
      const [db] = await tx.$queryRaw<Array<{ project: string | null }>>`
        SELECT current_setting('neon.project_id', true) AS project
      `;
      if (db?.project !== expected) throw new Error('Unexpected pageview database');
    }
    const sites = await tx.website.findMany({
      where: { id: { in: [...new Set(items.map(item => item.event.websiteId))] }, deletedAt: null },
      select: { id: true, resetAt: true },
    });
    const resets = new Map(sites.map(site => [site.id, site.resetAt?.getTime() ?? 0]));
    // Never re-create analytics that an admin deleted or reset while a batch was waiting.
    const active = items.filter(
      ({ event }) =>
        new Date(event.createdAt).getTime() > (resets.get(event.websiteId) ?? Infinity),
    );
    if (active.length) {
      await tx.session.createMany({ data: active.map(row => row.session), skipDuplicates: true });
      await tx.websiteEvent.createMany({
        data: active.map(row => row.event),
        skipDuplicates: true,
      });
    }
    excluded = items.length - active.length;
  });
  return excluded;
}

export async function queuePageview(session: Prisma.SessionCreateInput, event: SaveEventArgs) {
  const { buildEventRow } = await import('@/queries/sql/events/saveEvent');
  const { buildSessionRow } = await import('@/queries/sql/sessions/createSession');
  // Allocate the event ID once, before any I/O. A lost Redis reply or a worker crash
  // after COMMIT can replay this exact ID safely against the existing primary key.
  const json = JSON.stringify(
    { session: buildSessionRow(session), event: buildEventRow(event) },
    (_, value) => (typeof value === 'string' ? value.replaceAll('\0', '').toWellFormed() : value),
  );
  try {
    const added = await redis(['ZADD', QUEUE, Date.now(), seal(json)]);
    if (added !== 1 && added !== 0) throw new Error('Queue did not acknowledge write');
  } catch {
    console.error('Pageview queue unavailable. Attempting direct Postgres write.');
    try {
      if (await persist([JSON.parse(json)])) throw new Error('Invalid website');
    } catch {
      // Do not log the raw database exception or return success if both stores are down.
      throw new Error('Unable to record pageview');
    }
  }
}

export async function queueDepth(): Promise<number> {
  const size = await redis(['ZCARD', QUEUE]);
  if (!Number.isSafeInteger(size) || size < 0) throw new Error('Unexpected queue depth');
  return size;
}

export async function flushPageviews() {
  let processed = 0;
  let excluded = 0;
  const deadline = Date.now() + 35000;
  for (let i = 0; i < MAX_PAGES && Date.now() < deadline; i++) {
    const members = await redis(['ZRANGE', QUEUE, 0, PAGE_SIZE - 1]);
    if (!Array.isArray(members)) throw new Error('Invalid queue response');
    if (!members.length) break; // An empty queue must never wake Postgres.
    excluded += await persist(members.map(open));
    // Remove only the members we read, only after a successful database transaction.
    const removed = await redis(['ZREM', QUEUE, ...members]);
    if (!Number.isSafeInteger(removed) || removed < 0)
      throw new Error('Invalid queue acknowledgement');
    processed += removed;
    if (members.length < PAGE_SIZE) break;
  }
  return { processed, excluded, pending: await queueDepth() };
}
