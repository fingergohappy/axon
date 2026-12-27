import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { Response } from "miniflare";
import {
  alert,
  DAY_MS,
  live,
  NOON,
  type Options,
  refuseInvented,
  start,
  type Stored,
  token,
  withSecret,
} from "./relay.ts";

const at = (now: number) => ({ "x-test-now": String(now) });
const from = (ip: string) => ({ "cf-connecting-ip": ip });
const key = (value: string) => createHash("sha256").update(value).digest("hex").slice(0, 32);
const sum = (rows: [string, Stored][], count: (row: Stored) => number) =>
  rows.reduce((total, [, row]) => total + count(row), 0);
const tokensIn = (rows: [string, Stored][]) =>
  Object.fromEntries(rows.flatMap(([, row]) => [...row.tokens].map(([name, { pushes }]) => [name, pushes])));

type Relay = Awaited<ReturnType<typeof start>>;
function relayTest(name: string, options: Options, run: (relay: Relay) => Promise<void>) {
  test(name, async () => {
    const relay = await start(options);
    try {
      await run(relay);
    } finally {
      await relay.mf.dispose();
    }
  });
}

relayTest("a device token gets 1000 pushes a day, no more when they come at once", {}, async (relay) => {
  assert.equal((await relay.post(alert(token(1)), at(NOON))).status, 200);
  assert.deepEqual(await relay.many(1100, alert(token(1)), at(NOON)), { 200: 999, 429: 101 });
  assert.equal(relay.calls.length, 1000);

  const over = await relay.post(alert(token(1)), at(NOON));
  assert.equal(over.status, 429);
  assert.equal(over.json.error, "token_limit");
  assert.equal(over.json.invalidToken, undefined);
  assert.equal(over.retryAfter, String(DAY_MS / 2 / 1000));

  // The other spelling of the same bytes is the same phone.
  assert.equal((await relay.post(alert(token(1).toUpperCase()), at(NOON))).status, 429);
  // Another phone, and the relay's owner, are not affected.
  assert.equal((await relay.post(alert(token(2)), at(NOON))).status, 200);
  assert.equal((await relay.post(live(token(3)), at(NOON))).status, 200);
  assert.equal((await relay.post(alert(token(1)), { ...withSecret, ...at(NOON) })).status, 200);
  // The count outlives the object that made it.
  await relay.restart();
  assert.equal((await relay.post(alert(token(1)), at(NOON))).status, 429);

  // The last second of the UTC day, then the next day.
  const midnight = NOON + DAY_MS / 2;
  const last = await relay.post(alert(token(1)), at(midnight - 1000));
  assert.deepEqual([last.status, last.retryAfter], [429, "1"]);
  assert.deepEqual(await relay.many(1100, alert(token(1)), at(midnight)), { 200: 1000, 429: 100 });
  // A location whose clock is behind does not begin the old day again.
  assert.equal((await relay.post(alert(token(1)), at(midnight - 1))).status, 429);
});

relayTest("a new token gets no more than 1000 either when they come at once", {}, async (relay) => {
  // Slow enough that many are under way before the first one is accepted.
  relay.apns.reply = refuseInvented;
  let sent = 0;
  for (let i = 0; i < 4; i++) {
    sent += (await relay.many(500, alert(token(5)), at(NOON)))[200] ?? 0;
  }
  assert.equal(sent, 1000);
  assert.equal(relay.calls.length, 1000);
  assert.deepEqual(tokensIn(await relay.stored()), { [key(token(5))]: 1000 });
});

relayTest("the bearer token has no limit and counts nothing", {}, async (relay) => {
  assert.deepEqual(await relay.many(1100, alert(token(10)), withSecret), { 200: 1100 });
  assert.deepEqual(await relay.stored(), []);
});

relayTest("what is stored is numbers under hashes, and only of tokens in use", {}, async (relay) => {
  await relay.many(3, alert(token(20)), at(NOON));
  await relay.post(live(token(21)), at(NOON));
  assert.deepEqual(tokensIn(await relay.stored()), { [key(token(20))]: 3, [key(token(21))]: 1 });
  const text = JSON.stringify((await relay.stored()).map(([name, row]) => [name, ...row.tokens]));
  assert.doesNotMatch(text, /aaaaaaaa|preview|192\.0/);

  // Known for a week without a push, with a new count every day.
  await relay.post(live(token(21)), at(NOON + 3 * DAY_MS));
  await relay.post(alert(token(22)), at(NOON + 7 * DAY_MS));
  assert.deepEqual(tokensIn(await relay.stored()), {
    [key(token(20))]: 0,
    [key(token(21))]: 0,
    [key(token(22))]: 1,
  });
  assert.equal(sum(await relay.stored(), (row) => row.admitted), 1);
  await relay.post(alert(token(22)), at(NOON + 8 * DAY_MS));
  assert.deepEqual(tokensIn(await relay.stored()), { [key(token(21))]: 0, [key(token(22))]: 1 });
  await relay.post(alert(token(22)), at(NOON + 30 * DAY_MS));
  assert.deepEqual(tokensIn(await relay.stored()), { [key(token(22))]: 1 });
});

relayTest("200 invented tokens at once from one address: 8 reach APNs", { perMinute: 300 }, async (relay) => {
  const real = [token(30), token(31), token(32)];
  for (const each of real) {
    assert.equal((await relay.post(alert(each), { ...from("192.0.2.1"), ...at(NOON) })).status, 200);
  }
  relay.calls.length = 0;
  relay.apns.reply = refuseInvented;
  const attack = (now: number, ip = "192.0.2.1") =>
    relay.many(200, alert("random"), { ...from(ip), ...at(now), "x-test-lanes": "200" });
  const [invented, neighbours, others] = await Promise.all([
    attack(NOON),
    // Known phones behind the same address, then a new one from elsewhere.
    Promise.all(real.flatMap((each) => Array(5).fill(each)).map((each) =>
      relay.post(alert(each), { ...from("192.0.2.1"), ...at(NOON) }))),
    relay.post(alert(token(33)), { ...from("192.0.2.2"), ...at(NOON) }),
  ]);
  assert.deepEqual(invented, { 410: 8, 429: 192 });
  assert.deepEqual(new Set(neighbours.map(({ status }) => status)), new Set([200]));
  assert.equal(others.status, 200);
  const reached = () => relay.calls.filter(({ url }) => !url.includes("aaaaaaaa")).length;
  assert.equal(reached(), 8);

  // Not before ten minutes are over, and then eight again.
  const early = await relay.post(alert(token(34)), { ...from("192.0.2.1"), ...at(NOON + 599_000) });
  assert.deepEqual([early.status, early.json.error, early.retryAfter], [429, "source_limit", "10"]);
  await attack(NOON + 600_000);
  assert.equal(reached(), 16);
});

relayTest("a new token gives its place back unless APNs refuses it", {}, async (relay) => {
  let next = 100;
  const open = async (count: number, headers = {}) => {
    const answers = [];
    for (let i = 0; i < count; i++) {
      answers.push((await relay.post(alert(token(next++)), { ...at(NOON), ...headers })).status);
    }
    return answers;
  };
  const good = relay.apns.reply;
  // Accepted, one after the other.
  assert.deepEqual(new Set(await open(20)), new Set([200]));
  // APNs is down, or cannot be reached, or has too much to do.
  for (const [reply, status] of [
    [() => Response.json({ reason: "InternalServerError" }, { status: 500 }), 500],
    [() => Response.json({ reason: "TooManyRequests" }, { status: 429 }), 429],
    [() => Promise.reject(new Error("connection lost")), 500],
  ] as const) {
    relay.apns.reply = reply;
    assert.deepEqual(new Set(await open(20)), new Set([status]));
  }
  // The relay cannot sign.
  assert.deepEqual(new Set(await open(20, { "x-test-fault": "bad-key" })), new Set([500]));
  relay.apns.reply = good;
  assert.deepEqual(await open(1), [200]);

  // A Worker that dies says nothing. Its places come back by themselves.
  await open(8, { "x-test-fault": "confirm" });
  assert.deepEqual(await open(1), [429]);
  assert.deepEqual(await open(9, at(NOON + 600_000)), Array(9).fill(200));
});

relayTest("an answer that does not come gives the place back in time", {}, async (relay) => {
  const good = relay.apns.reply;
  relay.apns.reply = () => new Promise((resolve) => setTimeout(() => resolve(new Response(null)), 7500));
  const began = Date.now();
  assert.deepEqual(await relay.many(8, alert("random"), at(NOON)), { 502: 8 });
  assert.ok(Date.now() - began < 7400, "before Axon hangs up");
  relay.apns.reply = good;
  assert.equal((await relay.post(alert(token(150)), at(NOON))).status, 200);
});

relayTest("10,000 invented tokens leave no rows and do not stop known phones", {}, async (relay) => {
  await relay.post(alert(token(40)), at(NOON - DAY_MS));
  await relay.post(alert(token(41)), at(NOON));
  relay.apns.reply = () => Response.json({ reason: "BadDeviceToken" }, { status: 400 });
  const invented = { ...from("random"), ...at(NOON) };
  assert.deepEqual(await relay.many(10_000, alert("random"), invented), { 410: 10_000 });
  const rows = await relay.stored();
  assert.ok(rows.length <= 32, `${rows.length} rows`);
  assert.deepEqual(tokensIn(rows), { [key(token(40))]: 0, [key(token(41))]: 1 });
  assert.equal(sum(rows, (row) => row.admitted), 10_001);

  // That was the share of new tokens. It is over for them, also after a restart.
  await relay.restart();
  relay.calls.length = 0;
  relay.apns.reply = () => new Response(null, { status: 200 });
  const late = await relay.post(alert(token(42)), at(NOON));
  assert.deepEqual([late.status, late.json.error, late.retryAfter], [429, "new_token_limit", "43200"]);
  assert.deepEqual(await relay.many(1100, alert(token(40)), at(NOON)), { 200: 1000, 429: 100 });
  assert.equal((await relay.post(alert(token(41)), at(NOON))).status, 200);
  assert.equal((await relay.post(alert(token(42)), at(NOON + DAY_MS / 2))).status, 200);
});

relayTest("a new token that APNs accepts does not use up that share", { vars: { PUBLIC_DAILY_LIMIT: "50" } }, async (relay) => {
  for (let i = 0; i < 50; i++) {
    assert.equal((await relay.post(alert(token(200 + i)), at(NOON))).status, 200);
  }
  assert.equal((await relay.post(alert(token(200)), at(NOON))).json.error, "public_limit");
});

relayTest("the public total ends for the day, and the owner goes on", { vars: { PUBLIC_DAILY_LIMIT: "300" } }, async (relay) => {
  await relay.post(alert(token(50)), at(NOON));
  // Refused by APNs or not, each one was sent.
  relay.apns.reply = refuseInvented;
  assert.deepEqual(await relay.many(50, alert("random"), { ...from("random"), ...at(NOON) }), { 410: 50 });
  await relay.restart();
  assert.deepEqual(await relay.many(300, alert(token(50)), at(NOON)), { 200: 249, 429: 51 });
  assert.equal(relay.calls.length, 300);
  const over = await relay.post(alert(token(50)), at(NOON));
  assert.deepEqual([over.status, over.json.error, over.retryAfter], [429, "public_limit", "43200"]);
  assert.deepEqual(await relay.many(400, alert(token(51)), { ...withSecret, ...at(NOON) }), { 200: 400 });
  assert.equal((await relay.post(alert(token(51)), at(NOON + DAY_MS / 2))).status, 200);
});

relayTest("without a total nothing is public", { vars: { PUBLIC_DAILY_LIMIT: "many" } }, async (relay) => {
  assert.equal((await relay.post(alert(token(60)))).json.error, "public_limit");
  assert.equal((await relay.post(alert(token(60)), withSecret)).status, 200);
});
