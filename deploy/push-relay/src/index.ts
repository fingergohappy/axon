import {
  buildAlertPayload,
  buildLiveActivityPayload,
  getAPNsJWT,
  type NotifyRequest,
  sha256Hex,
} from "./apns.ts";
import { addressKey, readPublicRequest, Refused } from "./public.ts";
import { type Admission, DAY_MS, type DailyQuota } from "./quota.ts";

export { DailyQuota } from "./quota.ts";

// Nothing here writes to the console, and no error leaves `handle`: the message
// of a failed request can contain its URL, which ends with the device token.

export interface Env {
  APNS_PRIVATE_KEY: string;
  APNS_KEY_ID: string;
  APNS_TEAM_ID: string;
  APNS_BUNDLE_ID?: string;
  RELAY_AUTH_TOKEN: string;
  /** Requests without the token are served only while this is "on". */
  PUBLIC_ACCESS?: string;
  /** Pushes without the token in one UTC day, all together. */
  PUBLIC_DAILY_LIMIT?: string;
  QUOTA: DurableObjectNamespace<DailyQuota>;
  IP_LIMIT: RateLimit;
}

/** The period of IP_LIMIT in wrangler.toml. */
const IP_PERIOD_SECONDS = 60;
const QUOTA_TIMEOUT_MS = 3000;
/**
 * What a device token that APNs refuses costs its sender, on top of the request
 * itself. Four of them use up the 60 requests of a minute.
 */
const INVALID_TOKEN_COST = 14;

/** The end of the day whose public limit is reached, to save asking again. */
let publicFullUntil = 0;

function jsonResponse(body: unknown, status = 200, headers: Record<string, string> = {}): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", ...headers },
  });
}

async function constantTimeBearerMatch(authHeader: string, expectedToken: string): Promise<boolean> {
  const prefix = "Bearer ";
  if (!authHeader.startsWith(prefix)) {
    return false;
  }
  const presented = authHeader.slice(prefix.length).trim();
  if (!presented) {
    return false;
  }
  const enc = new TextEncoder();
  const [a, b] = await Promise.all([
    crypto.subtle.digest("SHA-256", enc.encode(presented)),
    crypto.subtle.digest("SHA-256", enc.encode(expectedToken)),
  ]);
  const viewA = new Uint8Array(a);
  const viewB = new Uint8Array(b);
  let diff = 0;
  for (let i = 0; i < viewA.length; i++) {
    diff |= viewA[i] ^ viewB[i];
  }
  return diff === 0;
}

function limited(error: string, retryAfterSeconds: number): Response {
  return jsonResponse({ ok: false, error }, 429, { "retry-after": String(retryAfterSeconds) });
}

type Outcome = "accepted" | "invalid" | "failed";

interface Admitted {
  body: NotifyRequest;
  /** Hears what APNs said about the device token. */
  settle(outcome: Outcome): Promise<void>;
}

async function inTime<T>(work: Promise<T>): Promise<T> {
  let timer: number | null = null;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("quota timeout")), QUOTA_TIMEOUT_MS);
  });
  try {
    return await Promise.race([work, late]);
  } finally {
    clearTimeout(timer);
  }
}

/** Reads and counts a request without a bearer token. */
async function admitPublic(request: Request, env: Env, now: number): Promise<Admitted | Response> {
  if ((env.PUBLIC_ACCESS ?? "").trim() !== "on") {
    return jsonResponse({ ok: false, error: "public_access_off" }, 403);
  }
  const midnight = now - (now % DAY_MS) + DAY_MS;
  const untilMidnight = Math.ceil((midnight - now) / 1000);
  if (now < publicFullUntil) {
    return limited("public_limit", untilMidnight);
  }
  // Without a count nothing is sent. Otherwise whoever uses up what the account
  // may count in a day would get rid of the limits too.
  const uncounted = () => jsonResponse({ ok: false, error: "quota_unavailable" }, 503);
  const key = addressKey(request.headers.get("cf-connecting-ip") ?? "");
  try {
    if (!(await inTime(env.IP_LIMIT.limit({ key }))).success) {
      return limited("too_many_requests", IP_PERIOD_SECONDS);
    }
  } catch {
    return uncounted();
  }
  let body: NotifyRequest;
  try {
    body = await readPublicRequest(request);
  } catch (err) {
    return err instanceof Refused
      ? jsonResponse({ ok: false, error: err.code }, err.status)
      : jsonResponse({ ok: false, error: "invalid_body" }, 400);
  }
  const token = (body.kind === "alert" ? body.apnsToken : body.liveActivityToken) ?? "";
  // Anything but a number allows nothing.
  const publicLimit = Number(env.PUBLIC_DAILY_LIMIT) || 0;
  const hash = await sha256Hex(token);
  let admission: Admission;
  const quota = () => env.QUOTA.get(env.QUOTA.idFromName("public"));
  try {
    admission = await inTime(Promise.resolve(quota().admit(hash, now, publicLimit)));
  } catch {
    return uncounted();
  }
  if (admission.verdict !== "ok") {
    if (admission.verdict === "public_limit") {
      publicFullUntil = midnight;
    }
    return limited(admission.verdict, untilMidnight);
  }
  const { unconfirmed } = admission;
  return {
    body,
    settle: async (outcome) => {
      if (outcome === "invalid") {
        await env.IP_LIMIT.limit({ key, delta: INVALID_TOKEN_COST });
      } else if (outcome === "accepted" && unconfirmed !== null) {
        await quota().confirm(hash, unconfirmed);
      }
    },
  };
}

export async function handle(
  request: Request,
  env: Env,
  ctx: ExecutionContext,
  now: number
): Promise<Response> {
  try {
    return await respond(request, env, ctx, now);
  } catch {
    return jsonResponse({ ok: false, error: "internal_error" }, 500);
  }
}

async function respond(
  request: Request,
  env: Env,
  ctx: ExecutionContext,
  now: number
): Promise<Response> {
  const url = new URL(request.url);

  if (request.method === "GET" && url.pathname === "/v1/health") {
    return jsonResponse({ ok: true, service: "siligo-push-relay" }, 200);
  }

  if (request.method !== "POST" || url.pathname !== "/v1/notify") {
    return jsonResponse({ ok: false, error: "not_found" }, 404);
  }

  let body: NotifyRequest;
  let settle: Admitted["settle"] = async () => {};
  const authHeader = request.headers.get("authorization");
  if (authHeader === null) {
    const admitted = await admitPublic(request, env, now);
    if (admitted instanceof Response) {
      return admitted;
    }
    ({ body, settle } = admitted);
  } else {
    const expectedToken = (env.RELAY_AUTH_TOKEN ?? "").trim();
    if (!expectedToken) {
      return jsonResponse({ ok: false, error: "relay_auth_not_configured" }, 500);
    }
    if (!(await constantTimeBearerMatch(authHeader, expectedToken))) {
      return jsonResponse({ ok: false, error: "unauthorized" }, 401);
    }
    try {
      body = (await request.json()) as NotifyRequest;
    } catch {
      return jsonResponse({ ok: false, error: "invalid_json" }, 400);
    }
  }

  const baseBundleId = (env.APNS_BUNDLE_ID ?? "com.siligo.ios.SiliGo").trim() || "com.siligo.ios.SiliGo";
  const isSandbox = String(body.environment ?? "").trim().toLowerCase() === "sandbox";
  const apnsHost = isSandbox ? "https://api.sandbox.push.apple.com" : "https://api.push.apple.com";

  let deviceToken = "";
  let topic = baseBundleId;
  let pushType: "alert" | "liveactivity";
  let apnsPayload: Record<string, unknown>;

  if (body.kind === "alert") {
    deviceToken = String(body.apnsToken ?? "").trim();
    if (!deviceToken || !body.notification) {
      return jsonResponse({ ok: false, error: "apnsToken and notification are required" }, 400);
    }
    pushType = "alert";
    apnsPayload = buildAlertPayload(body.notification);
  } else if (body.kind === "liveactivity") {
    deviceToken = String(body.liveActivityToken ?? "").trim();
    if (!deviceToken || !body.update) {
      return jsonResponse({ ok: false, error: "liveActivityToken and update are required" }, 400);
    }
    pushType = "liveactivity";
    topic = `${baseBundleId}.push-type.liveactivity`;
    apnsPayload = buildLiveActivityPayload(body.update);
  } else {
    return jsonResponse({ ok: false, error: "unsupported kind" }, 400);
  }

  let jwt: string;
  try {
    jwt = await getAPNsJWT(env);
  } catch {
    return jsonResponse({ ok: false, error: "jwt_sign_failed" }, 500);
  }

  let apnsResp: Response;
  try {
    apnsResp = await fetch(`${apnsHost}/3/device/${encodeURIComponent(deviceToken)}`, {
      method: "POST",
      headers: {
        authorization: `bearer ${jwt}`,
        "apns-topic": topic,
        "apns-push-type": pushType,
        "apns-priority": "10",
        "content-type": "application/json",
      },
      body: JSON.stringify(apnsPayload),
    });
  } catch {
    return jsonResponse({ ok: false, error: "apns_unreachable" }, 502);
  }

  // The answer does not wait for it, and stays the same if it fails.
  const report = (outcome: Outcome) => ctx.waitUntil(settle(outcome).catch(() => {}));

  if (apnsResp.status === 200) {
    report("accepted");
    return jsonResponse({
      ok: true,
      apnsId: apnsResp.headers.get("apns-id") ?? "",
    }, 200);
  }

  let reason = "";
  try {
    const errJson = (await apnsResp.json()) as { reason?: string };
    reason = String(errJson?.reason ?? "");
  } catch {
    reason = "";
  }

  // The last one is a real token, but not one of this app.
  if (
    apnsResp.status === 410 ||
    ["Unregistered", "BadDeviceToken", "DeviceTokenNotForTopic"].includes(reason)
  ) {
    report("invalid");
  }

  if (apnsResp.status === 410 || reason === "Unregistered" || reason === "BadDeviceToken") {
    return jsonResponse(
      {
        ok: false,
        apnsStatus: apnsResp.status,
        reason: reason || "Unregistered",
        invalidToken: true,
      },
      410
    );
  }

  const outStatus = apnsResp.status >= 400 && apnsResp.status < 600 ? apnsResp.status : 502;
  return jsonResponse(
    {
      ok: false,
      apnsStatus: apnsResp.status,
      reason,
    },
    outStatus
  );
}

export default {
  fetch: (request, env, ctx) => handle(request, env, ctx, Date.now()),
} satisfies ExportedHandler<Env>;
