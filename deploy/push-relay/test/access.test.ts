import assert from "node:assert/strict";
import { test } from "node:test";
import { addressKey } from "../src/public.ts";
import { Response } from "miniflare";
import { alert, earlyInTheMinute, live, start, token, withSecret } from "./relay.ts";

test("wrangler.toml has the limits and the switch that the README states", async () => {
  const relay = await start();
  await relay.mf.dispose();
  assert.equal(relay.config.bindings.PUBLIC_ACCESS, "on");
  assert.equal(relay.config.bindings.PUBLIC_DAILY_LIMIT, "50000");
  assert.deepEqual({ ...relay.config.ratelimits.IP_LIMIT.simple }, { limit: 60, period: 60 });
  assert.equal(relay.config.durableObjects.QUOTA.useSQLite, true);
});

test("the switch refuses everybody without the bearer token", async () => {
  for (const PUBLIC_ACCESS of ["off", "", "true"]) {
    const relay = await start({ vars: { PUBLIC_ACCESS } });
    try {
      const refused = await relay.post(alert(token(1)));
      assert.deepEqual([refused.status, refused.json.error], [403, "public_access_off"]);
      assert.equal(relay.calls.length, 0);
      assert.equal((await relay.post(alert(token(1)), withSecret)).status, 200);
      assert.equal((await relay.post(alert(token(1)), { authorization: "Bearer x" })).status, 401);
    } finally {
      await relay.mf.dispose();
    }
  }
});

test("one address gets 60 requests a minute, whatever it sends", async () => {
  const relay = await start({ perMinute: 60 });
  try {
    await earlyInTheMinute();
    const from = (ip: string, body: unknown = alert(token(1))) => relay.post(body, { "cf-connecting-ip": ip });
    for (let i = 0; i < 60; i++) {
      assert.equal((await from("2001:db8:1:200::1", i % 2 ? "{" : alert(token(i)))).status, i % 2 ? 400 : 200);
    }
    const over = await from("2001:db8:1:2ff:ffff::9");
    assert.deepEqual([over.status, over.json.error, over.retryAfter], [429, "too_many_requests", "60"]);
    assert.equal((await from("2001:db8:1:300::1")).status, 200);
    assert.equal((await from("192.0.2.9")).status, 200);
    const own = await relay.post(alert(token(1)), { ...withSecret, "cf-connecting-ip": "2001:db8:1:200::1" });
    assert.equal(own.status, 200);
  } finally {
    await relay.mf.dispose();
  }
});

test("an address that sends invalid tokens gets four a minute", async () => {
  const relay = await start({ perMinute: 60 });
  try {
    for (const [ip, reason, answer] of [
      ["192.0.2.1", "BadDeviceToken", 410],
      ["192.0.2.2", "Unregistered", 410],
      ["192.0.2.3", "DeviceTokenNotForTopic", 400],
    ] as const) {
      await earlyInTheMinute();
      const good = relay.apns.reply;
      relay.apns.reply = () => Response.json({ reason }, { status: 400 });
      const statuses = [];
      for (let i = 0; i < 6; i++) {
        statuses.push((await relay.post(alert(token(i)), { "cf-connecting-ip": ip })).status);
      }
      relay.apns.reply = good;
      assert.deepEqual(statuses, [answer, answer, answer, answer, 429, 429], reason);
    }
    // Nobody else pays for it, and the owner has no such limit.
    assert.equal((await relay.post(alert(token(9)), { "cf-connecting-ip": "192.0.2.4" })).status, 200);
    assert.equal((await relay.post(alert(token(9)), { ...withSecret, "cf-connecting-ip": "192.0.2.1" })).status, 200);
  } finally {
    await relay.mf.dispose();
  }
});

test("an IPv6 address counts as its /56", () => {
  assert.equal(addressKey("192.0.2.1"), "192.0.2.1");
  assert.equal(addressKey("2001:db8::1"), "2001:db8:0:0::/56");
  assert.equal(addressKey("2001:0DB8:1:2ab:3:4:5:6"), "2001:db8:1:200::/56");
  assert.equal(addressKey("::1"), "0:0:0:0::/56");
  assert.equal(addressKey("2001:db8:1:ff::"), "2001:db8:1:0::/56");
});

test("without a count only the owner can send", async () => {
  const relay = await start();
  try {
    for (const fault of ["quota", "quota-hangs", "quota-fails-late", "ip-limit"]) {
      const refused = await relay.post(alert(token(1)), { "x-test-fault": fault });
      assert.deepEqual([refused.status, refused.json.error], [503, "quota_unavailable"], fault);
      assert.equal(relay.calls.length, 0);
      const own = await relay.post(alert(token(1)), { ...withSecret, "x-test-fault": fault });
      assert.equal(own.status, 200, fault);
      relay.calls.length = 0;
    }
  } finally {
    await relay.mf.dispose();
  }
});

test("a phone gets its push also when the count cannot be confirmed", async () => {
  const relay = await start();
  try {
    assert.equal((await relay.post(alert(token(1)), { "x-test-fault": "confirm" })).status, 200);
  } finally {
    await relay.mf.dispose();
  }
});

test("nothing is logged, not even when APNs or the count fails", async () => {
  const relay = await start();
  try {
    const secret = { title: "secret title", body: "secret body" };
    const requests = [alert(token(1), secret), live(token(2), { stepText: "secret step" })];
    const headers: Record<string, string>[] = [
      {},
      withSecret,
      { authorization: "Bearer wrong" },
      { "x-test-fault": "quota" },
      { "x-test-fault": "quota-fails-late" },
      { "x-test-fault": "confirm" },
      { ...withSecret, "x-test-fault": "bad-key" },
    ];
    const good = relay.apns.reply;
    for (const reply of [good, () => { throw new Error("connection lost"); }]) {
      relay.apns.reply = reply;
      for (const header of headers) {
        for (const request of requests) {
          const { json } = await relay.post(request, header);
          assert.doesNotMatch(JSON.stringify(json), /secret|aaaa|not a key/);
        }
      }
    }
    await relay.post({ ...alert(token(1), secret), environment: 5 }, withSecret);
    await relay.post("null", withSecret);
    await relay.post(alert(token(1), { title: ["secret title"] }));
    // The late failure comes after its answer.
    await new Promise((resolve) => setTimeout(resolve, 500));
    // Last, to see that a line would have been noticed.
    await relay.post("{", { "x-test-log": "the only line" });
    for (let i = 0; i < 100 && relay.logs.length === 0; i++) {
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    assert.equal(relay.logs.length, 1, relay.logs.join("\n"));
    assert.match(relay.logs[0], /the only line/);
  } finally {
    await relay.mf.dispose();
  }
});
