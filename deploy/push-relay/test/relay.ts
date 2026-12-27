import { generateKeyPairSync } from "node:crypto";
import { existsSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { build } from "esbuild";
import { convertV4MiniflareOptions, Miniflare, Response } from "miniflare";
import { unstable_getMiniflareWorkerOptions } from "wrangler";

const root = fileURLToPath(new URL("..", import.meta.url));

// Every count is synced to the disk. In memory that takes seconds, not a minute.
if (existsSync("/dev/shm")) {
  process.env.TMPDIR = "/dev/shm";
}

export const SECRET = "relay-secret-for-tests";
export const DAY_MS = 86_400_000;
/** Noon, so that no test crosses the end of a day by itself. */
export const NOON = Math.floor(Date.now() / DAY_MS) * DAY_MS + DAY_MS / 2;

export interface ApnsCall {
  url: string;
  headers: Record<string, string>;
  body: any;
}

export interface Stored {
  day: number;
  admitted: number;
  unaccepted: number;
  tokens: Map<string, { last: number; pushes: number }>;
}

export interface Options {
  /** Other values for what wrangler.toml sets. */
  vars?: Record<string, string>;
  /** Requests per minute and address. High by default, for the other tests. */
  perMinute?: number;
}

const bundles: Record<string, Promise<string>> = {};
function bundle(entry: string): Promise<string> {
  return (bundles[entry] ??= build({
    entryPoints: [`${root}${entry}`],
    bundle: true,
    format: "esm",
    target: "es2024",
    external: ["cloudflare:workers"],
    write: false,
  }).then((out) => out.outputFiles[0].text));
}

/** The relay in workerd, with the bindings of wrangler.toml and a fake APNs. */
export async function start(options: Options = {}, entry = "test/worker.ts") {
  const { workerOptions } = unstable_getMiniflareWorkerOptions(`${root}wrangler.toml`);
  const { privateKey } = generateKeyPairSync("ec", { namedCurve: "P-256" });
  const config = workerOptions as any;
  const calls: ApnsCall[] = [];
  const logs: string[] = [];
  const apns: { reply: (call: ApnsCall) => Response | Promise<Response> } = {
    reply: () => new Response(null, { status: 200, headers: { "apns-id": "id" } }),
  };
  const perMinute = options.perMinute ?? 1_000_000;
  const mf = new Miniflare(
    convertV4MiniflareOptions({
      name: "siligo-push-relay",
      compatibilityDate: config.compatibilityDate,
      compatibilityFlags: config.compatibilityFlags,
      durableObjects: config.durableObjects,
      modules: true,
      script: await bundle(entry),
      bindings: {
        ...config.bindings,
        APNS_KEY_ID: "KEY",
        APNS_TEAM_ID: "TEAM",
        APNS_PRIVATE_KEY: privateKey.export({ type: "pkcs8", format: "pem" }),
        RELAY_AUTH_TOKEN: SECRET,
        ...options.vars,
      },
      ratelimits: { IP_LIMIT: { ...config.ratelimits.IP_LIMIT, simple: { limit: perMinute, period: 60 } } },
      // Everything that the Worker fetches ends here, never on the network.
      outboundService: async (request: any) => {
        const call = {
          url: request.url,
          headers: Object.fromEntries(request.headers),
          body: await request.json(),
        };
        calls.push(call);
        return apns.reply(call);
      },
      handleStructuredLogs: (log: unknown) => logs.push(JSON.stringify(log)),
      handleUncaughtError: (error: Error) => logs.push(`${error.stack}`),
    } as any)
  );
  await mf.ready;

  async function post(body: unknown, headers: Record<string, string> = {}) {
    const response = await mf.dispatchFetch("http://relay/v1/notify", {
      method: "POST",
      headers: { "content-type": "application/json", "cf-connecting-ip": "192.0.2.1", ...headers },
      body: typeof body === "string" ? body : JSON.stringify(body),
    });
    return {
      status: response.status,
      retryAfter: response.headers.get("retry-after"),
      json: (await response.json()) as any,
    };
  }

  /** Sends the same request `count` times and counts the answers by status. */
  async function many(count: number, body: unknown, headers: Record<string, string> = {}) {
    return (await post(body, { ...headers, "x-test-repeat": String(count) })).json;
  }

  /** What the counting object has stored. */
  async function stored(): Promise<[string, Stored][]> {
    return (await quota()).dump();
  }
  /** Forgets everything that is not stored. */
  async function restart() {
    await (await quota()).restart().catch(() => {});
  }
  async function quota() {
    const namespace = (await mf.getDurableObjectNamespace("QUOTA")) as any;
    return namespace.get(namespace.idFromName("public"));
  }

  return { mf, post, many, stored, restart, calls, logs, apns, config };
}

export const withSecret = { authorization: `Bearer ${SECRET}` };

/** The limits of an address begin again every minute. Not in the middle of a test. */
export async function earlyInTheMinute() {
  const left = 60_000 - (Date.now() % 60_000);
  if (left < 8000) {
    await new Promise((resolve) => setTimeout(resolve, left + 50));
  }
}

/** What APNs says to an invented token, 30 ms later. Real ones contain "aaaa". */
export async function refuseInvented(call: ApnsCall): Promise<Response> {
  await new Promise((resolve) => setTimeout(resolve, 30));
  return call.url.includes("aaaaaaaa")
    ? new Response(null, { status: 200 })
    : Response.json({ reason: "BadDeviceToken" }, { status: 400 });
}

/** A device token of its own for every number. */
export const token = (n: number) => n.toString(16).padStart(64, "a");

export function alert(apnsToken: string, notification: Record<string, unknown> = {}) {
  return {
    kind: "alert",
    environment: "production",
    apnsToken,
    notification: {
      category: "SILIGO_TURN_DONE",
      title: "a title",
      body: "a preview",
      event: "session.upsert",
      sessionId: "s1",
      machineId: "node",
      provider: "claude",
      seq: 7,
      ...notification,
    },
  };
}

export function live(liveActivityToken: string, update: Record<string, unknown> = {}) {
  return {
    kind: "liveactivity",
    environment: "sandbox",
    liveActivityToken,
    update: {
      sessionId: "s1",
      status: "running",
      stepText: "building",
      ctxPct: 31,
      elapsedSec: 11,
      pendingAction: null,
      event: "update",
      ...update,
    },
  };
}
