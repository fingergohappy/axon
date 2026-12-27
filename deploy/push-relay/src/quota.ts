import { DurableObject } from "cloudflare:workers";

/** Pushes to one device token in one UTC day. */
export const DAILY_LIMIT = 1000;
export const DAY_MS = 86_400_000;

interface Count {
  day: number;
  pushes: number;
}

/**
 * Counts the pushes to one device token. The object is named after the SHA-256
 * of the token and stores nothing but a day and a number.
 */
export class DailyQuota extends DurableObject {
  /** Takes one push of the day of `now`, or returns false when none is left. */
  async take(now: number): Promise<boolean> {
    const { kv } = this.ctx.storage;
    const today = Math.floor(now / DAY_MS);
    const saved = kv.get<Count>("count");
    // No await between reading and writing, so that no other request gets in.
    // The clocks of two locations differ a little: a later day stays.
    if (saved && saved.day >= today) {
      if (saved.pushes >= DAILY_LIMIT) {
        return false;
      }
      kv.put("count", { day: saved.day, pushes: saved.pushes + 1 });
      return true;
    }
    kv.put("count", { day: today, pushes: 1 });
    await this.ctx.storage.setAlarm((today + 1) * DAY_MS);
    return true;
  }

  /** Leaves nothing behind for a token that is no longer used. */
  async alarm(): Promise<void> {
    const saved = this.ctx.storage.kv.get<Count>("count");
    const end = saved ? (saved.day + 1) * DAY_MS : 0;
    if (end > Date.now()) {
      await this.ctx.storage.setAlarm(end);
    } else {
      await this.ctx.storage.deleteAll();
    }
  }
}
