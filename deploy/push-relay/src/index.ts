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
/** Less than the 8 seconds that Axon waits, to hear what became of a new token. */
const PUBLIC_APNS_TIMEOUT_MS = 6000;
/** The tokens that are in the way are often accepted within a second. */
const SOURCE_RETRY_SECONDS = 10;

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

/** What APNs said about the device token. "failed" if it said nothing. */
type Outcome = "accepted" | "invalid" | "failed";

interface Admitted {
  body: NotifyRequest;
  /** Not for new tokens that APNs refuses: they stay open for a while. */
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
  const address = addressKey(request.headers.get("cf-connecting-ip") ?? "");
  try {
    if (!(await inTime(env.IP_LIMIT.limit({ key: address }))).success) {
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
  const [hash, source] = await Promise.all([sha256Hex(token), sha256Hex(address)]);
  const quota = () => env.QUOTA.get(env.QUOTA.idFromName("public"));
  let admission: Admission;
  try {
    admission = await inTime(Promise.resolve(quota().admit(hash, source, now, publicLimit)));
  } catch {
    return uncounted();
  }
  if (admission.verdict !== "ok") {
    if (admission.verdict === "public_limit") {
      publicFullUntil = midnight;
    }
    const wait = admission.verdict === "source_limit" ? SOURCE_RETRY_SECONDS : untilMidnight;
    return limited(admission.verdict, wait);
  }
  const { ticket } = admission;
  return {
    body,
    settle: async (outcome) => {
      if (ticket && outcome === "accepted") {
        await quota().confirm(ticket);
      } else if (ticket && outcome === "failed") {
        await quota().release(ticket);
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

  const authHeader = request.headers.get("authorization");
  if (authHeader === null) {
    const admitted = await admitPublic(request, env, now);
    if (admitted instanceof Response) {
      return admitted;
    }
    let outcome: Outcome = "failed";
    try {
      const signal = AbortSignal.timeout(PUBLIC_APNS_TIMEOUT_MS);
      return await send(admitted.body, env, (heard) => (outcome = heard), signal);
    } finally {
      // The answer does not wait for it, and stays the same if it fails.
      ctx.waitUntil(admitted.settle(outcome).catch(() => {}));
    }
  } else {
    const expectedToken = (env.RELAY_AUTH_TOKEN ?? "").trim();
    if (!expectedToken) {
      return jsonResponse({ ok: false, error: "relay_auth_not_configured" }, 500);
    }
    if (!(await constantTimeBearerMatch(authHeader, expectedToken))) {
      return jsonResponse({ ok: false, error: "unauthorized" }, 401);
    }
    let body: NotifyRequest;
    try {
      body = (await request.json()) as NotifyRequest;
    } catch {
      return jsonResponse({ ok: false, error: "invalid_json" }, 400);
    }
    return send(body, env, () => {});
  }
}

async function send(
  body: NotifyRequest,
  env: Env,
  report: (outcome: Outcome) => void,
  signal?: AbortSignal
): Promise<Response> {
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
      signal,
    });
  } catch {
    return jsonResponse({ ok: false, error: "apns_unreachable" }, 502);
  }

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

  // Except for these two, a 4xx is about the request. Whoever sends one that
  // APNs does not take should not be able to try the next one at once.
  if (apnsResp.status < 500 && apnsResp.status !== 403 && apnsResp.status !== 429) {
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
