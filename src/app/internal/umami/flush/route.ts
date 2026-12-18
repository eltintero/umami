import { timingSafeEqual } from 'node:crypto';
import { flushPageviews, queueDepth } from '@/lib/pageview-queue';

export const runtime = 'nodejs';
export const maxDuration = 60;

function authorized(request: Request) {
  const secret = process.env.CRON_SECRET;
  if (!secret || secret.length < 32) return false;
  const actual = Buffer.from(request.headers.get('authorization') || '');
  const expected = Buffer.from(`Bearer ${secret}`);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

const headers = { 'Cache-Control': 'private, no-store' };

export async function GET(request: Request) {
  if (!authorized(request)) return new Response(null, { status: 401, headers });
  try {
    return Response.json({ pending: await queueDepth() }, { headers });
  } catch {
    return new Response(null, { status: 503, headers });
  }
}

export async function POST(request: Request) {
  if (!authorized(request)) return new Response(null, { status: 401, headers });
  try {
    return Response.json(await flushPageviews(), { headers });
  } catch {
    console.error('Pageview flush failed. Unacknowledged records remain queued.');
    return new Response(null, { status: 503, headers });
  }
}
