import { DurableObject } from "cloudflare:workers";
import type { Env } from "./index.ts";

/** Pushes to one device token in one UTC day. */
export const DAILY_LIMIT = 1000;
export const DAY_MS = 86_400_000;

/** Of the hash of a token. 128 bits do not collide by accident. */
const KEY_LENGTH = 32;
/** How many keys may wait for an answer of APNs. Only bounds the memory. */
const MAX_UNCONFIRMED = 10_000;

/** One stored row. There are 32, by the first bits of the hash. */
interface Bucket {
  day: number;
  /** Requests let through, whatever became of them. */
  admitted: number;
  /** Pushes by hash, only of tokens that APNs has accepted on this day. */
  tokens: Map<string, number>;
}

export interface Admission {
  verdict: "ok" | "token_limit" | "public_limit";
  /** To confirm when APNs accepts the token. Null if that is known already. */
  unconfirmed: number | null;
}

/**
 * Counts the pushes without a bearer token: those to each device token, and
 * all together. One object does it, because the total has to be exact, and a
 * free account gets no more than one or two requests a second over a day.
 *
 * Anybody can invent device tokens. So a push rewrites one of a fixed number of
 * rows, a token that APNs has not accepted leaves no trace in them, and a new
 * day begins with empty rows instead of an alarm for each token.
 */
export class DailyQuota extends DurableObject<Env> {
  #day = 0;
  #total = 0;
  #buckets = new Map<string, Bucket>();
  /** Requests for tokens that APNs has not accepted today, as far as known. */
  #unconfirmed = new Map<string, number>();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    for (const [name, bucket] of ctx.storage.kv.list<Bucket>()) {
      this.#buckets.set(name, bucket);
      this.#day = Math.max(this.#day, bucket.day);
    }
    for (const bucket of this.#buckets.values()) {
      this.#total += bucket.day === this.#day ? bucket.admitted : 0;
    }
  }

  // The methods never wait between reading and writing, so that no other
  // request gets in between.

  /** Takes one push to the token with this hash, if there is one left. */
  admit(hash: string, now: number, publicLimit: number): Admission {
    // The clocks of two locations differ a little: a later day stays.
    const today = Math.floor(now / DAY_MS);
    if (today > this.#day) {
      this.#begin(today);
    }
    const key = hash.slice(0, KEY_LENGTH);
    const [name, bucket] = this.#bucket(key);
    const known = bucket.tokens.get(key);
    const pushes = known ?? this.#unconfirmed.get(key) ?? 0;
    if (pushes >= DAILY_LIMIT) {
      return { verdict: "token_limit", unconfirmed: null };
    }
    if (this.#total >= publicLimit) {
      return { verdict: "public_limit", unconfirmed: null };
    }
    this.#total++;
    bucket.admitted++;
    if (known === undefined) {
      this.#expect(key, pushes + 1);
    } else {
      bucket.tokens.set(key, pushes + 1);
    }
    this.ctx.storage.kv.put(name, bucket);
    return { verdict: "ok", unconfirmed: known === undefined ? this.#day : null };
  }

  /** APNs has accepted the token on `day`, so it gets a count that lasts. */
  confirm(hash: string, day: number): void {
    if (day !== this.#day) {
      return;
    }
    const key = hash.slice(0, KEY_LENGTH);
    const [name, bucket] = this.#bucket(key);
    if (bucket.tokens.has(key)) {
      return;
    }
    // With the requests that are still on their way to APNs.
    bucket.tokens.set(key, this.#unconfirmed.get(key) ?? 1);
    this.#unconfirmed.delete(key);
    this.ctx.storage.kv.put(name, bucket);
  }

  #bucket(key: string): [string, Bucket] {
    const name = String(parseInt(key.slice(0, 2), 16) >> 3);
    let bucket = this.#buckets.get(name);
    if (!bucket || bucket.day !== this.#day) {
      bucket = { day: this.#day, admitted: 0, tokens: new Map() };
      this.#buckets.set(name, bucket);
    }
    return [name, bucket];
  }

  #begin(day: number): void {
    for (const name of this.#buckets.keys()) {
      this.ctx.storage.kv.delete(name);
    }
    this.#buckets.clear();
    this.#unconfirmed.clear();
    this.#total = 0;
    this.#day = day;
  }

  #expect(key: string, pushes: number): void {
    // Back to the end, so that the oldest one is the first.
    this.#unconfirmed.delete(key);
    this.#unconfirmed.set(key, pushes);
    if (this.#unconfirmed.size > MAX_UNCONFIRMED) {
      const [oldest] = this.#unconfirmed.keys();
      this.#unconfirmed.delete(oldest);
    }
  }
}
