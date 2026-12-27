import type { Env } from "./index.ts";

export interface AlertNotification {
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

export interface LiveActivityUpdate {
  sessionId: string;
  status: string;
  stepText: string;
  ctxPct: number;
  elapsedSec: number;
  pendingAction: string | null;
  event?: string;
}

export interface NotifyRequest {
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

export async function sha256Hex(input: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(input));
  return Array.from(new Uint8Array(digest))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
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

export async function getAPNsJWT(env: Env): Promise<string> {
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

export function buildAlertPayload(n: AlertNotification): Record<string, unknown> {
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

export function buildLiveActivityPayload(u: LiveActivityUpdate): Record<string, unknown> {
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
