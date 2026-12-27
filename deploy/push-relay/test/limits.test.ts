import assert from "node:assert/strict";
import { after, before, test } from "node:test";
import { alert, DAY_MS, live, NOON, start, token, withSecret } from "./relay.ts";

let relay: Awaited<ReturnType<typeof start>>;
before(async () => {
  relay = await start();
});
after(() => relay.mf.dispose());

const at = (now: number) => ({ "x-test-now": String(now) });

test("a device token gets 1000 pushes a day, no more when they come at once", async () => {
  assert.deepEqual(await relay.many(1100, alert(token(1)), at(NOON)), { 200: 1000, 429: 100 });
  assert.equal(relay.calls.length, 1000);

  const over = await relay.post(alert(token(1)), at(NOON));
  assert.equal(over.status, 429);
  assert.equal(over.json.error, "daily_limit");
  assert.equal(over.json.invalidToken, undefined);
  assert.equal(over.retryAfter, String(DAY_MS / 2 / 1000));

  // The other spelling of the same bytes is the same phone.
  assert.equal((await relay.post(alert(token(1).toUpperCase()), at(NOON))).status, 429);
  // Another phone, and the relay's owner, are not affected.
  assert.equal((await relay.post(alert(token(2)), at(NOON))).status, 200);
  assert.equal((await relay.post(live(token(3)), at(NOON))).status, 200);
  assert.equal((await relay.post(alert(token(1)), { ...withSecret, ...at(NOON) })).status, 200);

  // The last second of the UTC day, then the next day.
  const midnight = NOON + DAY_MS / 2;
  const last = await relay.post(alert(token(1)), at(midnight - 1000));
  assert.deepEqual([last.status, last.retryAfter], [429, "1"]);
  assert.deepEqual(await relay.many(1001, alert(token(1)), at(midnight)), { 200: 1000, 429: 1 });
  // A location whose clock is behind does not begin the old day again.
  assert.equal((await relay.post(alert(token(1)), at(midnight - 1))).status, 429);
});

test("the bearer token has no limit", async () => {
  assert.deepEqual(await relay.many(1100, alert(token(10)), withSecret), { 200: 1100 });
  // And did not use up anything of the phone.
  assert.deepEqual(await relay.many(1001, alert(token(10)), at(NOON)), { 200: 1000, 429: 1 });
});

test("a count is a number under a hash, and is gone after its day", async () => {
  const quota = (await relay.mf.getDurableObjectNamespace("QUOTA")) as any;
  const hash = async (value: string) =>
    Buffer.from(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(value))).toString("hex");
  const stored = async (value: string) => {
    const name = await hash(value);
    const storage = await relay.mf.unsafeGetDurableObjectStorage("siligo-push-relay", "DailyQuota", { name } as any);
    return storage.exec("SELECT name FROM sqlite_master WHERE type = 'table'") as any;
  };
  assert.ok(quota.idFromName(await hash(token(20))));
  await relay.post(alert(token(20)), at(NOON));
  assert.match(JSON.stringify(await stored(token(20))), /_cf_KV/);
  // Its alarm is already due.
  await relay.post(alert(token(21)), at(NOON - DAY_MS));
  for (let i = 0; i < 100 && /_cf_KV/.test(JSON.stringify(await stored(token(21)))); i++) {
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  assert.doesNotMatch(JSON.stringify(await stored(token(21))), /_cf_KV/);
});
