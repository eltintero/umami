import { POST as flush } from '../flush/route';

export const runtime = 'nodejs';
export const maxDuration = 60;
export const dynamic = 'force-dynamic';

// Vercel Cron calls GET with CRON_SECRET. Keep the status endpoint read-only.
export async function GET(request: Request) {
  return flush(request);
}
