import {
  type AlertNotification,
  buildAlertPayload,
  buildLiveActivityPayload,
  type LiveActivityUpdate,
  type NotifyRequest,
} from "./apns.ts";

/** Apple's own limit for a payload. What Axon sends stays well below it. */
export const MAX_BODY_BYTES = 4096;

export class Refused extends Error {
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string) {
    super(code);
    this.status = status;
    this.code = code;
  }
}

type Fields = Record<string, unknown>;

function fields(value: unknown, name: string): Fields {
  if (typeof value !== "object" || value === null || Array.isArray(value)) {
    throw new Refused(400, `invalid_${name}`);
  }
  return value as Fields;
}

/** A text of at most `max` characters, counted as Axon does. */
function text(from: Fields, name: string, max: number): string {
  const value = from[name] ?? "";
  if (typeof value !== "string" || [...value].length > max) {
    throw new Refused(400, `invalid_${name}`);
  }
  return value;
}

function matching(from: Fields, name: string, pattern: RegExp): string {
  const value = text(from, name, 64);
  if (!pattern.test(value)) {
    throw new Refused(400, `invalid_${name}`);
  }
  return value;
}

function integer(from: Fields, name: string): number {
  const value = from[name] ?? 0;
  if (!Number.isSafeInteger(value)) {
    throw new Refused(400, `invalid_${name}`);
  }
  return value as number;
}

/**
 * APNs tokens are bytes that the app writes as hexadecimal digits. Lower case,
 * because APNs may take both and each spelling would get a count of its own.
 */
function deviceToken(from: Fields, name: string): string {
  const value = from[name];
  if (typeof value !== "string" || !/^(?:[0-9a-f]{2}){32,256}$/i.test(value)) {
    throw new Refused(400, "invalid_token_format");
  }
  return value.toLowerCase();
}

function alert(from: Fields): AlertNotification {
  return {
    category: matching(from, "category", /^SILIGO_[A-Z_]+$/),
    title: text(from, "title", 200),
    body: text(from, "body", 160),
    event: matching(from, "event", /^[a-z._]*$/),
    sessionId: text(from, "sessionId", 256),
    permId: text(from, "permId", 256),
    askId: text(from, "askId", 256),
    machineId: text(from, "machineId", 128),
    provider: text(from, "provider", 32),
    seq: integer(from, "seq"),
  };
}

function liveActivity(from: Fields): LiveActivityUpdate {
  return {
    sessionId: text(from, "sessionId", 256),
    status: text(from, "status", 32),
    stepText: text(from, "stepText", 80),
    ctxPct: integer(from, "ctxPct"),
    elapsedSec: integer(from, "elapsedSec"),
    pendingAction: from.pendingAction == null ? null : text(from, "pendingAction", 64),
    event: matching(from, "event", /^(?:update|end)?$/),
  };
}

/** APNs could refuse a payload for its size before it looks at the token. */
function checkSize(payload: Record<string, unknown>): void {
  if (new TextEncoder().encode(JSON.stringify(payload)).byteLength > MAX_BODY_BYTES) {
    throw new Refused(413, "payload_too_large");
  }
}

async function readBody(request: Request): Promise<string> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  if (Number(request.headers.get("content-length") ?? 0) > MAX_BODY_BYTES) {
    throw new Refused(413, "body_too_large");
  }
  // The header can be missing.
  const reader = request.body?.getReader();
  while (reader) {
    const { done, value } = await reader.read();
    if (done) {
      break;
    }
    size += value.byteLength;
    if (size > MAX_BODY_BYTES) {
      await reader.cancel();
      throw new Refused(413, "body_too_large");
    }
    chunks.push(value);
  }
  return new Blob(chunks).text();
}

/**
 * Reads a request from somebody unknown. Only known fields come out of it, and
 * nothing in it selects the topic, the priority or the sound.
 */
export async function readPublicRequest(request: Request): Promise<NotifyRequest> {
  // Otherwise any web page could make its visitors send requests.
  const type = (request.headers.get("content-type") ?? "").split(";")[0].trim().toLowerCase();
  if (type !== "application/json") {
    throw new Refused(415, "json_required");
  }
  const raw = await readBody(request);
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Refused(400, "invalid_json");
  }
  const body = fields(parsed, "json");
  const environment = matching(body, "environment", /^(?:production|sandbox)?$/);
  switch (body.kind) {
    case "alert": {
      const apnsToken = deviceToken(body, "apnsToken");
      const notification = alert(fields(body.notification, "notification"));
      checkSize(buildAlertPayload(notification));
      return { kind: "alert", environment, apnsToken, notification };
    }
    case "liveactivity": {
      const liveActivityToken = deviceToken(body, "liveActivityToken");
      const update = liveActivity(fields(body.update, "update"));
      checkSize(buildLiveActivityPayload(update));
      return { kind: "liveactivity", environment, liveActivityToken, update };
    }
    default:
      throw new Refused(400, "unsupported kind");
  }
}

/**
 * What the limit for one minute counts. Providers usually give a home a /56, so
 * anything narrower would leave it 256 counts. A /48 would put many small
 * servers together, because hosters divide one among their customers.
 */
export function addressKey(ip: string): string {
  if (!ip.includes(":")) {
    return ip;
  }
  const [head, tail] = ip.split("::").map((part) => (part ? part.split(":") : []));
  const zeros = tail ? Array(Math.max(0, 8 - head.length - tail.length)).fill("0") : [];
  const [a, b, c, d] = [...head, ...zeros, ...(tail ?? [])].map((group) => parseInt(group, 16));
  return `${[a, b, c, d & 0xff00].map((group) => group.toString(16)).join(":")}::/56`;
}
