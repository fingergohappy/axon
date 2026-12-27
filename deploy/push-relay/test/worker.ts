// The Worker with a clock and faults that a test can set by header.
import { type Env, handle } from "../src/index.ts";
import { DailyQuota as Quota } from "../src/index.ts";

export class DailyQuota extends Quota {
  /** What is stored, to look into it. */
  dump() {
    return [...this.ctx.storage.kv.list()];
  }

  /** As after a deployment or a long pause. */
  restart() {
    this.ctx.abort("restart");
  }
}

function broken(env: Env, fault: string): Env {
  const fail = (): never => {
    throw new Error("Exceeded allowed rows written in Durable Objects free tier.");
  };
  switch (fault) {
    case "quota":
      return { ...env, QUOTA: { idFromName: fail, get: fail } as unknown as Env["QUOTA"] };
    case "quota-hangs": {
      const get = () => ({ admit: () => new Promise(() => {}) });
      return { ...env, QUOTA: { idFromName: () => "", get } as unknown as Env["QUOTA"] };
    }
    case "quota-fails-late": {
      const late = () => new Promise((_, reject) => setTimeout(() => reject(new Error("late")), 3200));
      return { ...env, QUOTA: { idFromName: () => "", get: () => ({ admit: late }) } as unknown as Env["QUOTA"] };
    }
    case "confirm": {
      const get = () => {
        const real = env.QUOTA.get(env.QUOTA.idFromName("public"));
        return { admit: (...args: Parameters<Quota["admit"]>) => real.admit(...args), confirm: fail, release: fail };
      };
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
  async fetch(request, env, ctx) {
    const now = Number(request.headers.get("x-test-now")) || Date.now();
    const fault = broken(env, request.headers.get("x-test-fault") ?? "");
    if (request.headers.has("x-test-log")) {
      console.log(request.headers.get("x-test-log"));
    }
    let left = Number(request.headers.get("x-test-repeat"));
    if (!left) {
      return handle(request, fault, ctx, now);
    }
    const lanes = Number(request.headers.get("x-test-lanes")) || 50;
    // The same request many times, 50 at once, without a trip through Node for each.
    // With "random" as the token, each one has a token of its own.
    const body = await request.text();
    const random = () => [...crypto.getRandomValues(new Uint8Array(32))].map((b) => b.toString(16).padStart(2, "0")).join("");
    const statuses: Record<number, number> = {};
    const lane = async () => {
      while (left-- > 0) {
        const headers = new Headers(request.headers);
        if (headers.get("cf-connecting-ip") === "random") {
          headers.set("cf-connecting-ip", `10.${[...crypto.getRandomValues(new Uint8Array(3))].join(".")}`);
        }
        const copy = new Request(request.url, { method: "POST", headers, body: body.replace('"random"', () => `"${random()}"`) });
        const { status } = await handle(copy, fault, ctx, now);
        statuses[status] = (statuses[status] ?? 0) + 1;
      }
    };
    await Promise.all(Array.from({ length: lanes }, lane));
    return Response.json(statuses);
  },
} satisfies ExportedHandler<Env>;
