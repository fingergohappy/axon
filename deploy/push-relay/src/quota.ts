import { DurableObject } from "cloudflare:workers";
import type { Env } from "./index.ts";

/** Pushes to one device token in one UTC day. */
export const DAILY_LIMIT = 1000;
export const DAY_MS = 86_400_000;
/**
 * New tokens, those that APNs has not accepted lately, that one source may have
 * open. Enough for the first pushes to four phones with a Live Activity each.
 */
export const NEW_TOKENS_PER_SOURCE = 8;
/** How long one stays open if APNs refuses it, or if nobody says what became of it. */
export const NEW_TOKEN_PAUSE_MS = 10 * 60_000;
/** The part of the public limit that new tokens may use up without success. */
export const NEW_TOKEN_SHARE = 1 / 5;
/** Days without a push after which a token is new again, and its hash is gone. */
export const FORGET_AFTER_DAYS = 7;

/** Of the hash of a token. 128 bits do not collide by accident. */
const KEY_LENGTH = 32;
// These only bound the memory.
const MAX_UNCONFIRMED = 10_000;
const MAX_SOURCES = 10_000;

/** One stored row. There are 32, by the first bits of the hash. */
interface Bucket {
  day: number;
  /** Requests let through on this day, whatever became of them. */
  admitted: number;
  /** Those of them for new tokens that APNs has not accepted. */
  unaccepted: number;
  /** By hash, only tokens that APNs has accepted. */
  tokens: Map<string, { last: number; pushes: number }>;
}

export type Admission =
  | { verdict: "token_limit" | "public_limit" | "new_token_limit" | "source_limit" }
  /** With a ticket for a new token, to say what became of it. */
  | { verdict: "ok"; ticket: Ticket | null };

export interface Ticket {
  id: string;
  hash: string;
  source: string;
  day: number;
}

/**
 * Counts the pushes without a bearer token: those to each device token, and
 * all together. One object does it, because the total has to be exact, and a
 * free account gets no more than one or two requests a second over a day.
 *
 * Anybody can invent device tokens. So a push rewrites one of a fixed number of
 * rows, a token that APNs has not accepted leaves no trace in them, and each
 * source may only try a few at a time.
 */
export class DailyQuota extends DurableObject<Env> {
  #day = 0;
  #admitted = 0;
  #unaccepted = 0;
  #buckets = new Map<string, Bucket>();
  /** Requests of today for new tokens, by hash. */
  #unconfirmed = new Map<string, number>();
  /** By source, until when each of its new tokens stays open. */
  #open = new Map<string, Map<string, number>>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    for (const [name, bucket] of ctx.storage.kv.list<Bucket>()) {
      this.#buckets.set(name, bucket);
      this.#day = bucket.day;
      this.#admitted += bucket.admitted;
      this.#unaccepted += bucket.unaccepted;
    }
  }

  // The methods never wait between reading and writing, so that no other
  // request gets in between.

  /** Takes one push to the token with this hash, if there is one left. */
  admit(hash: string, source: string, now: number, publicLimit: number): Admission {
    // The clocks of two locations differ a little: a later day stays.
    const today = Math.floor(now / DAY_MS);
    if (today > this.#day) {
      this.#begin(today);
    }
    if (this.#admitted >= publicLimit) {
      return { verdict: "public_limit" };
    }
    const key = hash.slice(0, KEY_LENGTH);
    const [name, bucket] = this.#bucket(key);
    const token = bucket.tokens.get(key);
    const pushes = token?.pushes ?? this.#unconfirmed.get(key) ?? 0;
    if (pushes >= DAILY_LIMIT) {
      return { verdict: "token_limit" };
    }
    let ticket: Ticket | null = null;
    if (token) {
      token.pushes++;
      token.last = this.#day;
    } else {
      if (this.#unaccepted >= publicLimit * NEW_TOKEN_SHARE) {
        return { verdict: "new_token_limit" };
      }
      const id = this.#enter(source, now);
      if (id === null) {
        return { verdict: "source_limit" };
      }
      ticket = { id, hash, source, day: this.#day };
      setNewest(this.#unconfirmed, key, pushes + 1, MAX_UNCONFIRMED);
      this.#unaccepted++;
      bucket.unaccepted++;
    }
    this.#admitted++;
    bucket.admitted++;
    this.ctx.storage.kv.put(name, bucket);
    return { verdict: "ok", ticket };
  }

  /** APNs has accepted the token, so it gets a count that lasts. */
  confirm(ticket: Ticket): void {
    this.release(ticket);
    if (ticket.day !== this.#day) {
      return;
    }
    const key = ticket.hash.slice(0, KEY_LENGTH);
    const [name, bucket] = this.#bucket(key);
    this.#unaccepted--;
    bucket.unaccepted--;
    if (bucket.tokens.has(key)) {
      // Another request was faster. The next push writes the row.
      return;
    }
    // With the requests that are still on their way to APNs.
    bucket.tokens.set(key, { last: this.#day, pushes: this.#unconfirmed.get(key) ?? 1 });
    this.#unconfirmed.delete(key);
    this.ctx.storage.kv.put(name, bucket);
  }

  /** APNs has said nothing about the token, so its source may go on. */
  release({ source, id }: Ticket): void {
    const open = this.#open.get(source);
    open?.delete(id);
    if (open?.size === 0) {
      this.#open.delete(source);
    }
  }

  /** Opens a new token for the source, or returns null when it has too many. */
  #enter(source: string, now: number): string | null {
    const open = this.#open.get(source) ?? new Map<string, number>();
    for (const [id, until] of open) {
      if (until <= now) {
        open.delete(id);
      }
    }
    if (open.size >= NEW_TOKENS_PER_SOURCE) {
      return null;
    }
    const id = crypto.randomUUID();
    open.set(id, now + NEW_TOKEN_PAUSE_MS);
    setNewest(this.#open, source, open, MAX_SOURCES);
    return id;
  }

  #bucket(key: string): [string, Bucket] {
    const name = String(parseInt(key.slice(0, 2), 16) >> 3);
    let bucket = this.#buckets.get(name);
    if (!bucket) {
      bucket = { day: this.#day, admitted: 0, unaccepted: 0, tokens: new Map() };
      this.#buckets.set(name, bucket);
    }
    return [name, bucket];
  }

  #begin(day: number): void {
    this.#day = day;
    this.#admitted = 0;
    this.#unaccepted = 0;
    this.#unconfirmed.clear();
    for (const [name, bucket] of this.#buckets) {
      for (const [key, token] of bucket.tokens) {
        token.pushes = 0;
        if (day - token.last > FORGET_AFTER_DAYS) {
          bucket.tokens.delete(key);
        }
      }
      if (bucket.tokens.size === 0) {
        this.#buckets.delete(name);
        this.ctx.storage.kv.delete(name);
      } else {
        Object.assign(bucket, { day, admitted: 0, unaccepted: 0 });
        this.ctx.storage.kv.put(name, bucket);
      }
    }
  }
}

/** Sets the entry and makes it the last one. Drops the first one above `max`. */
function setNewest<V>(map: Map<string, V>, key: string, value: V, max: number): void {
  map.delete(key);
  map.set(key, value);
  if (map.size > max) {
    const [oldest] = map.keys();
    map.delete(oldest);
  }
}
