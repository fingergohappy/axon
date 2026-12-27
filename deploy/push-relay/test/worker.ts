// The Worker with a clock and faults that a test can set by header.
import { type Env, handle } from "../src/index.ts";

export { DailyQuota } from "../src/index.ts";

function broken(env: Env, fault: string): Env {
  const fail = (): never => {
    throw new Error("Exceeded allowed rows written in Durable Objects free tier.");
  };
  switch (fault) {
    case "quota":
      return { ...env, QUOTA: { idFromName: fail, get: fail } as unknown as Env["QUOTA"] };
    case "quota-hangs": {
      const get = () => ({ take: () => new Promise(() => {}) });
      return { ...env, QUOTA: { idFromName: () => "", get } as unknown as Env["QUOTA"] };
    }
    case "ip-limit":
      return { ...env, IP_LIMIT: { limit: fail } as unknown as Env["IP_LIMIT"] };
    case "bad-key":
      return { ...env, APNS_KEY_ID: "OTHER", APNS_PRIVATE_KEY: "not a key" };
    default:
      return env;
  }
}

export default {
  async fetch(request, env) {
    const now = Number(request.headers.get("x-test-now")) || Date.now();
    const fault = broken(env, request.headers.get("x-test-fault") ?? "");
    if (request.headers.has("x-test-log")) {
      console.log(request.headers.get("x-test-log"));
    }
    let left = Number(request.headers.get("x-test-repeat"));
    if (!left) {
      return handle(request, fault, now);
    }
    // The same request many times, 50 at once, without a trip through Node for each.
    const body = await request.text();
    const statuses: Record<number, number> = {};
    const lane = async () => {
      while (left-- > 0) {
        const copy = new Request(request.url, { method: "POST", headers: request.headers, body });
        const { status } = await handle(copy, fault, now);
        statuses[status] = (statuses[status] ?? 0) + 1;
      }
    };
    await Promise.all(Array.from({ length: 50 }, lane));
    return Response.json(statuses);
  },
} satisfies ExportedHandler<Env>;
