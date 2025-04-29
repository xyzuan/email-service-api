import { describe, it, expect, beforeAll } from 'vitest';

describe('mailpit-count', () => {
  beforeAll(async () => {
    const { clearMailpit } = await import('../../src/admin/mailpit-count.js');
    await clearMailpit();
  });

  it('getMailpitCount returns the total field', async () => {
    const { getMailpitCount } = await import('../../src/admin/mailpit-count.js');
    const n = await getMailpitCount();
    expect(typeof n).toBe('number');
    expect(n).toBeGreaterThanOrEqual(0);
  });

  it('clearMailpit reduces total to 0', async () => {
    const { getMailpitCount, clearMailpit } = await import('../../src/admin/mailpit-count.js');
    await clearMailpit();
    expect(await getMailpitCount()).toBe(0);
  });
});
