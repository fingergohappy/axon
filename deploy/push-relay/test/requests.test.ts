import assert from "node:assert/strict";
import { after, before, beforeEach, test } from "node:test";
import { Response } from "miniflare";
import { alert, live, start, token, withSecret } from "./relay.ts";

let relay: Awaited<ReturnType<typeof start>>;
before(async () => {
  relay = await start();
});
beforeEach(() => {
  relay.calls.length = 0;
});
after(() => relay.mf.dispose());

const bundleId = "com.siligo.ios.SiliGo";

test("a request without a bearer token reaches APNs", async () => {
  const sent = await relay.post(alert(token(1), { permId: "p1" }));
  assert.deepEqual([sent.status, sent.json], [200, { ok: true, apnsId: "id" }]);
  await relay.post(live(token(2)));
  const [first, second] = relay.calls;
  assert.equal(first.url, `https://api.push.apple.com/3/device/${token(1)}`);
  assert.equal(first.headers["apns-topic"], bundleId);
  assert.equal(first.headers["apns-push-type"], "alert");
  assert.deepEqual(first.body, {
    aps: {
      alert: { title: "a title", body: "a preview" },
      category: "SILIGO_TURN_DONE",
      sound: "default",
      "interruption-level": "time-sensitive",
    },
    siligo: { event: "session.upsert", sessionId: "s1", machineId: "node", provider: "claude", seq: 7, permId: "p1" },
  });
  assert.equal(second.url, `https://api.sandbox.push.apple.com/3/device/${token(2)}`);
  assert.equal(second.headers["apns-topic"], `${bundleId}.push-type.liveactivity`);
  assert.equal(second.headers["apns-push-type"], "liveactivity");
  assert.equal(second.body.aps.event, "update");
  assert.deepEqual(second.body.aps["content-state"], {
    status: "running",
    stepText: "building",
    ctxPct: 31,
    elapsedSec: 11,
    pendingAction: null,
  });
});

test("both ways send the same payload", async () => {
  await relay.post(alert(token(1)));
  await relay.post(alert(token(1)), withSecret);
  assert.deepEqual(relay.calls[0], relay.calls[1]);
});

test("a wrong bearer token is refused, also with a good request", async () => {
  for (const authorization of ["Bearer wrong", "Bearer ", "Basic eDp5", withSecret.authorization + "x"]) {
    const refused = await relay.post(alert(token(1)), { authorization });
    assert.deepEqual([refused.status, refused.json.error], [401, "unauthorized"], authorization);
  }
  assert.equal(relay.calls.length, 0);
});

test("the request selects neither topic, priority nor payload", async () => {
  const extra = { topic: "com.other.app", "apns-topic": "com.other.app", priority: 5, aps: { badge: 9 } };
  const body = { ...alert(token(1), { ...extra, sound: "loud" }), ...extra };
  assert.equal((await relay.post(body, { "apns-topic": "com.other.app" })).status, 200);
  const [call] = relay.calls;
  assert.equal(call.headers["apns-topic"], bundleId);
  assert.equal(call.headers["apns-priority"], "10");
  assert.doesNotMatch(JSON.stringify(call), /com\.other\.app|badge|loud/);
});

test("anything unusual is refused before APNs", async () => {
  // Just small enough as a request, but APNs would get a little more.
  const padded = (permId: string) => ({
    kind: "alert",
    apnsToken: token(1),
    notification: {
      category: "SILIGO_ERROR",
      title: "\u0001".repeat(200),
      body: "\u0001".repeat(160),
      sessionId: "\u0001".repeat(256),
      permId,
    },
  });
  const largest = padded("x".repeat(4096 - JSON.stringify(padded("")).length));
  const cases: [number, string, unknown, Record<string, string>?][] = [
    [400, "invalid_json", "{"],
    [400, "invalid_json", "null"],
    [400, "unsupported kind", { ...alert(token(1)), kind: "voip" }],
    [400, "invalid_token_format", alert("../../other")],
    [400, "invalid_token_format", alert("ab".repeat(31))],
    [400, "invalid_token_format", alert(`${token(1)}a`)],
    [400, "invalid_token_format", { ...alert(token(1)), apnsToken: [token(1)] }],
    [400, "invalid_token_format", { ...alert(token(1)), kind: "liveactivity" }],
    [400, "invalid_environment", { ...alert(token(1)), environment: "staging" }],
    [400, "invalid_notification", { ...alert(token(1)), notification: "x" }],
    [400, "invalid_title", alert(token(1), { title: { a: 1 } })],
    [400, "invalid_title", alert(token(1), { title: "x".repeat(201) })],
    [400, "invalid_body", alert(token(1), { body: "字".repeat(161) })],
    [400, "invalid_category", alert(token(1), { category: "OTHER" })],
    [400, "invalid_seq", alert(token(1), { seq: "7" })],
    [400, "invalid_event", live(token(1), { event: "start" })],
    [400, "invalid_stepText", live(token(1), { stepText: "x".repeat(81) })],
    [413, "body_too_large", alert(token(1), { body: "x".repeat(100_000) })],
    [413, "body_too_large", { ...alert(token(1)), padding: "x".repeat(4096) }],
    [413, "payload_too_large", largest],
    [415, "json_required", alert(token(1)), { "content-type": "text/plain" }],
  ];
  for (const [status, error, body, headers] of cases) {
    const refused = await relay.post(body, headers);
    assert.deepEqual([refused.status, refused.json.error], [status, error]);
    assert.equal(refused.json.invalidToken, undefined);
  }
  assert.equal(relay.calls.length, 0);
});

test("a large body without a declared length is cut off", async () => {
  let sent = 0;
  const body = new ReadableStream({
    pull(controller) {
      controller.enqueue(new Uint8Array(1024).fill(32));
      if (++sent === 5) controller.close();
    },
  });
  const response = await relay.mf.dispatchFetch("http://relay/v1/notify", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body,
    duplex: "half",
  } as any);
  assert.equal(response.status, 413);
  await response.text();
});

test("the longest texts that Axon sends fit", async () => {
  const longest = alert("ab".repeat(100), {
    title: `${"😀".repeat(64)} · ${"n".repeat(64)}`,
    body: "😀".repeat(160),
    sessionId: "s".repeat(128),
    permId: "p".repeat(200),
  });
  assert.equal((await relay.post(longest)).status, 200);
});

test("APNs decides alone whether a token is dead", async () => {
  const good = relay.apns.reply;
  const answer = async (status: number, reason: string) => {
    relay.apns.reply = () => Response.json({ reason }, { status });
    const { status: out, json } = await relay.post(alert(token(1)));
    return [out, json.reason, json.invalidToken];
  };
  try {
    assert.deepEqual(await answer(410, "Unregistered"), [410, "Unregistered", true]);
    assert.deepEqual(await answer(400, "BadDeviceToken"), [410, "BadDeviceToken", true]);
    assert.deepEqual(await answer(429, "TooManyRequests"), [429, "TooManyRequests", undefined]);
    assert.deepEqual(await answer(503, "Shutdown"), [503, "Shutdown", undefined]);
  } finally {
    relay.apns.reply = good;
  }
});

test("the entry that is deployed serves both ways", async () => {
  const deployed = await start({}, "src/index.ts");
  try {
    assert.equal((await deployed.post(alert(token(1)))).status, 200);
    assert.equal((await deployed.post(alert(token(1)), withSecret)).status, 200);
    const health = await deployed.mf.dispatchFetch("http://relay/v1/health");
    assert.deepEqual(await health.json(), { ok: true, service: "siligo-push-relay" });
    assert.equal((await deployed.mf.dispatchFetch("http://relay/")).status, 404);
  } finally {
    await deployed.mf.dispose();
  }
});
