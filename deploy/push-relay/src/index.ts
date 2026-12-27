import {
  buildAlertPayload,
  buildLiveActivityPayload,
  getAPNsJWT,
  type NotifyRequest,
  sha256Hex,
} from "./apns.ts";
import { addressKey, readPublicRequest, Refused } from "./public.ts";
import { DAY_MS, type DailyQuota } from "./quota.ts";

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
  QUOTA: DurableObjectNamespace<DailyQuota>;
  IP_LIMIT: RateLimit;
}

/** The period of IP_LIMIT in wrangler.toml. */
const IP_PERIOD_SECONDS = 60;
const QUOTA_TIMEOUT_MS = 3000;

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

/** The answer to a request over a limit, or null after it has been counted. */
async function overLimit(env: Env, token: string, now: number): Promise<Response | null> {
  const quota = env.QUOTA.get(env.QUOTA.idFromName(await sha256Hex(token)));
  let timer: number | null = null;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error("quota timeout")), QUOTA_TIMEOUT_MS);
  });
  try {
    if (await Promise.race([quota.take(now), late])) {
      return null;
    }
  } finally {
    clearTimeout(timer);
  }
  return limited("daily_limit", Math.ceil((DAY_MS - (now % DAY_MS)) / 1000));
}

/** Reads and counts a request without a bearer token. */
async function admitPublic(request: Request, env: Env, now: number): Promise<NotifyRequest | Response> {
  if ((env.PUBLIC_ACCESS ?? "").trim() !== "on") {
    return jsonResponse({ ok: false, error: "public_access_off" }, 403);
  }
  // Without a count nothing is sent. Otherwise whoever uses up what the account
  // may count in a day would get rid of the limits too.
  const uncounted = () => jsonResponse({ ok: false, error: "quota_unavailable" }, 503);
  try {
    const key = addressKey(request.headers.get("cf-connecting-ip") ?? "");
    if (!(await env.IP_LIMIT.limit({ key })).success) {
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
  try {
    const token = body.kind === "alert" ? body.apnsToken : body.liveActivityToken;
    return (await overLimit(env, token ?? "", now)) ?? body;
  } catch {
    return uncounted();
  }
}

export async function handle(request: Request, env: Env, now: number): Promise<Response> {
  try {
    return await respond(request, env, now);
  } catch {
    return jsonResponse({ ok: false, error: "internal_error" }, 500);
  }
}

async function respond(request: Request, env: Env, now: number): Promise<Response> {
  const url = new URL(request.url);

  if (request.method === "GET" && url.pathname === "/v1/health") {
    return jsonResponse({ ok: true, service: "siligo-push-relay" }, 200);
  }

  if (request.method !== "POST" || url.pathname !== "/v1/notify") {
    return jsonResponse({ ok: false, error: "not_found" }, 404);
  }

  let body: NotifyRequest;
  const authHeader = request.headers.get("authorization");
  if (authHeader === null) {
    const admitted = await admitPublic(request, env, now);
    if (admitted instanceof Response) {
      return admitted;
    }
    body = admitted;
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

  if (apnsResp.status === 200) {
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
  fetch: (request, env) => handle(request, env, Date.now()),
} satisfies ExportedHandler<Env>;
