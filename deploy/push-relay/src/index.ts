export interface Env {
  APNS_PRIVATE_KEY: string;
  APNS_KEY_ID: string;
  APNS_TEAM_ID: string;
  APNS_BUNDLE_ID?: string;
  RELAY_AUTH_TOKEN: string;
}

interface AlertNotification {
  category: string;
  title: string;
  body: string;
  event: string;
  sessionId: string;
  permId?: string;
  askId?: string;
  machineId?: string;
  provider?: string;
  seq?: number;
}

interface LiveActivityUpdate {
  sessionId: string;
  status: string;
  stepText: string;
  ctxPct: number;
  elapsedSec: number;
  pendingAction: string | null;
  event?: string;
}

interface NotifyRequest {
  kind: "alert" | "liveactivity";
  apnsToken?: string;
  liveActivityToken?: string;
  environment?: string;
  notification?: AlertNotification;
  update?: LiveActivityUpdate;
}

interface CachedJWT {
  cacheKey: string;
  token: string;
  issuedAtSec: number;
}

const JWT_TTL_SECONDS = 45 * 60; // 45 minutes (Apple expires at 60m)
let cachedJWT: CachedJWT | null = null;
let cachedCryptoKey: { pemHash: string; key: CryptoKey } | null = null;

function jsonResponse(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8" },
  });
}

function base64UrlEncode(bytes: Uint8Array): string {
  let binary = "";
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]);
  }
  return btoa(binary).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/g, "");
}

function base64UrlEncodeText(text: string): string {
  return base64UrlEncode(new TextEncoder().encode(text));
}

function decodePEMPrivateKey(pem: string): Uint8Array {
  const cleaned = pem
    .replace(/-----BEGIN PRIVATE KEY-----/g, "")
    .replace(/-----END PRIVATE KEY-----/g, "")
    .replace(/\s+/g, "");
  const binary = atob(cleaned);
  const bytes = new Uint8Array(binary.length);
  for (let i = 0; i < binary.length; i++) {
    bytes[i] = binary.charCodeAt(i);
  }
  return bytes;
}

async function sha256Hex(input: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(input));
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function constantTimeBearerMatch(authHeader: string | null, expectedToken: string): Promise<boolean> {
  if (!authHeader || !expectedToken) {
    return false;
  }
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

async function getSigningKey(pem: string): Promise<CryptoKey> {
  const pemHash = await sha256Hex(pem);
  if (cachedCryptoKey && cachedCryptoKey.pemHash === pemHash) {
    return cachedCryptoKey.key;
  }
  const pkcs8 = decodePEMPrivateKey(pem);
  const key = await crypto.subtle.importKey(
    "pkcs8",
    pkcs8,
    { name: "ECDSA", namedCurve: "P-256" },
    false,
    ["sign"]
  );
  cachedCryptoKey = { pemHash, key };
  return key;
}

async function getAPNsJWT(env: Env): Promise<string> {
  const teamId = (env.APNS_TEAM_ID ?? "").trim();
  const keyId = (env.APNS_KEY_ID ?? "").trim();
  const privateKey = (env.APNS_PRIVATE_KEY ?? "").trim();
  if (!teamId || !keyId || !privateKey) {
    throw new Error("missing APNs credentials in worker secrets");
  }

  const nowSec = Math.floor(Date.now() / 1000);
  const cacheKey = `${teamId}:${keyId}`;
  if (cachedJWT && cachedJWT.cacheKey === cacheKey && nowSec - cachedJWT.issuedAtSec < JWT_TTL_SECONDS) {
    return cachedJWT.token;
  }

  const headerB64 = base64UrlEncodeText(JSON.stringify({ alg: "ES256", kid: keyId }));
  const claimsB64 = base64UrlEncodeText(JSON.stringify({ iss: teamId, iat: nowSec }));
  const signingInput = `${headerB64}.${claimsB64}`;

  const key = await getSigningKey(privateKey);
  const signature = await crypto.subtle.sign(
    { name: "ECDSA", hash: "SHA-256" },
    key,
    new TextEncoder().encode(signingInput)
  );
  // Web Crypto ECDSA produces raw 64-byte IEEE P1363 (r || s) directly, which JWT ES256 expects.
  const sigB64 = base64UrlEncode(new Uint8Array(signature));
  const token = `${signingInput}.${sigB64}`;

  cachedJWT = { cacheKey, token, issuedAtSec: nowSec };
  return token;
}

function buildAlertPayload(n: AlertNotification): Record<string, unknown> {
  const siligoMeta: Record<string, unknown> = {
    event: n.event ?? "",
    sessionId: n.sessionId ?? "",
    machineId: n.machineId ?? "",
    provider: n.provider ?? "",
    seq: n.seq ?? 0,
  };
  if (n.permId) {
    siligoMeta.permId = n.permId;
  }
  if (n.askId) {
    siligoMeta.askId = n.askId;
  }
  return {
    aps: {
      alert: {
        title: n.title ?? "",
        body: n.body ?? "",
      },
      category: n.category ?? "",
      sound: "default",
      "interruption-level": "time-sensitive",
    },
    siligo: siligoMeta,
  };
}

function buildLiveActivityPayload(u: LiveActivityUpdate): Record<string, unknown> {
  return {
    aps: {
      timestamp: Math.floor(Date.now() / 1000),
      event: u.event && u.event.trim() ? u.event.trim() : "update",
      "content-state": {
        status: u.status ?? "running",
        stepText: u.stepText ?? "",
        ctxPct: u.ctxPct ?? 0,
        elapsedSec: u.elapsedSec ?? 0,
        pendingAction: u.pendingAction ?? null,
      },
    },
  };
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (request.method === "GET" && url.pathname === "/v1/health") {
      return jsonResponse({ ok: true, service: "siligo-push-relay" }, 200);
    }

    if (request.method !== "POST" || url.pathname !== "/v1/notify") {
      return jsonResponse({ ok: false, error: "not_found" }, 404);
    }

    const expectedToken = (env.RELAY_AUTH_TOKEN ?? "").trim();
    if (!expectedToken) {
      return jsonResponse({ ok: false, error: "relay_auth_not_configured" }, 500);
    }

    const authorized = await constantTimeBearerMatch(request.headers.get("authorization"), expectedToken);
    if (!authorized) {
      return jsonResponse({ ok: false, error: "unauthorized" }, 401);
    }

    let body: NotifyRequest;
    try {
      body = (await request.json()) as NotifyRequest;
    } catch {
      return jsonResponse({ ok: false, error: "invalid_json" }, 400);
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
    } catch (err) {
      return jsonResponse({ ok: false, error: err instanceof Error ? err.message : "jwt_sign_failed" }, 500);
    }

    const apnsResp = await fetch(`${apnsHost}/3/device/${encodeURIComponent(deviceToken)}`, {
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
  },
};
