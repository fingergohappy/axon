import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { test } from "node:test";
import { Response } from "miniflare";
import { alert, DAY_MS, live, NOON, type Options, start, token, withSecret } from "./relay.ts";

const at = (now: number) => ({ "x-test-now": String(now) });
const key = (value: string) => createHash("sha256").update(value).digest("hex").slice(0, 32);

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
  assert.deepEqual(await relay.many(1100, alert(token(1)), at(NOON)), { 200: 1000, 429: 100 });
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

relayTest("the bearer token has no limit and counts nothing", {}, async (relay) => {
  assert.deepEqual(await relay.many(1100, alert(token(10)), withSecret), { 200: 1100 });
  assert.deepEqual(await relay.stored(), []);
});

relayTest("what is stored is numbers under hashes, and only of this day", {}, async (relay) => {
  await relay.many(3, alert(token(20)), at(NOON));
  await relay.post(live(token(21)), at(NOON));
  const tokens = async () => new Map((await relay.stored()).flatMap(([, bucket]) => [...bucket.tokens]));
  assert.deepEqual(await tokens(), new Map([[key(token(20)), 3], [key(token(21)), 1]]));
  assert.doesNotMatch(JSON.stringify((await relay.stored()).map(([name, b]) => [name, ...b.tokens])), /aaaaaaaa|preview/);

  await relay.post(alert(token(22)), at(NOON + DAY_MS));
  assert.deepEqual(await tokens(), new Map([[key(token(22)), 1]]));
  assert.equal((await relay.stored()).length, 1);
});

relayTest("10,000 invented tokens leave no rows and do not stop a real phone", {}, async (relay) => {
  const good = relay.apns.reply;
  relay.apns.reply = () => Response.json({ reason: "BadDeviceToken" }, { status: 400 });
  // As from many addresses: the limit of one is out of the way here.
  assert.deepEqual(await relay.many(10_000, alert("random"), at(NOON)), { 410: 10_000 });
  const rows = await relay.stored();
  assert.ok(rows.length <= 32, `${rows.length} rows`);
  assert.equal(rows.reduce((sum, [, bucket]) => sum + bucket.tokens.size, 0), 0);
  assert.equal(rows.reduce((sum, [, bucket]) => sum + bucket.admitted, 0), 10_000);

  relay.apns.reply = good;
  assert.deepEqual(await relay.many(1100, alert(token(30)), at(NOON)), { 200: 1000, 429: 100 });
});

relayTest("a token that APNs has not accepted is limited as well", {}, async (relay) => {
  relay.apns.reply = () => Response.json({ reason: "InternalServerError" }, { status: 500 });
  assert.deepEqual(await relay.many(1100, alert(token(40)), at(NOON)), { 500: 1000, 429: 100 });
  assert.equal((await relay.stored())[0][1].tokens.size, 0);
});

relayTest("the public total ends for the day, and the owner goes on", { vars: { PUBLIC_DAILY_LIMIT: "300" } }, async (relay) => {
  // Refused by APNs or not, each one was sent.
  relay.apns.reply = () => Response.json({ reason: "BadDeviceToken" }, { status: 400 });
  assert.deepEqual(await relay.many(100, alert("random"), at(NOON)), { 410: 100 });
  relay.apns.reply = () => new Response(null, { status: 200 });
  await relay.restart();
  assert.deepEqual(await relay.many(250, alert(token(50)), at(NOON)), { 200: 200, 429: 50 });
  assert.equal(relay.calls.length, 300);
  const over = await relay.post(alert(token(51)), at(NOON));
  assert.deepEqual([over.status, over.json.error, over.retryAfter], [429, "public_limit", "43200"]);
  assert.deepEqual(await relay.many(400, alert(token(51)), { ...withSecret, ...at(NOON) }), { 200: 400 });
  assert.equal((await relay.post(alert(token(51)), at(NOON + DAY_MS / 2))).status, 200);
});

relayTest("without a total nothing is public", { vars: { PUBLIC_DAILY_LIMIT: "many" } }, async (relay) => {
  assert.equal((await relay.post(alert(token(60)))).json.error, "public_limit");
  assert.equal((await relay.post(alert(token(60)), withSecret)).status, 200);
});
