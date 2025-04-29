import { config } from '../config/env.js';

function apiUrl(path: string): string {
  const base = config.mailpitApiUrl.replace(/\/$/, '');
  return `${base}${path}`;
}

/** Total number of messages currently held by Mailpit. */
export async function getMailpitCount(): Promise<number> {
  const res = await fetch(apiUrl('/api/v1/messages'));
  if (!res.ok) throw new Error(`Mailpit messages API ${res.status}`);
  const body = (await res.json()) as { total?: number; messages_count?: number };
  return body.total ?? body.messages_count ?? 0;
}

/** Delete all messages from Mailpit. */
export async function clearMailpit(): Promise<void> {
  const res = await fetch(apiUrl('/api/v1/messages'), { method: 'DELETE' });
  if (!res.ok) throw new Error(`Mailpit delete ${res.status}`);
}

// CLI entrypoint (pnpm mailpit:count)
if (import.meta.url === `file://${process.argv[1]}`) {
  const cmd = process.argv[2];
  const fn = cmd === 'clear' ? clearMailpit : getMailpitCount;
  fn()
    .then((r) => { console.log(typeof r === 'number' ? String(r) : 'cleared'); process.exit(0); })
    .catch((e) => { console.error(e); process.exit(1); });
}
