// axon managed pi extension
import { execFile } from "node:child_process";

const script = __AXON_SCRIPT__;
const questions = new Set(["ask_user_question", "AskUserQuestion", "ask_question", "ask_user"]);

const hasTerminal = (ctx: any) => (typeof ctx?.mode === "string" ? ctx.mode === "tui" : ctx?.hasUI !== false);

function emit(ctx: any, name: string, fields: Record<string, unknown> = {}, timeout = 2500) {
  return new Promise<void>((resolve) => {
    try {
      if (!hasTerminal(ctx)) {
        resolve();
        return;
      }
      // Serialize first. An invalid tool input must not leave a child waiting for stdin.
      const payload = JSON.stringify({
        provider: "pi",
        hook_event_name: name,
        paneId: process.env.AXON_PANE_ID,
        instanceId: process.env.AXON_INSTANCE_ID,
        cwd: ctx?.cwd || process.cwd(),
        session_id: ctx?.sessionManager?.getSessionId?.() || process.env.PI_SESSION_ID,
        transcript_path: ctx?.sessionManager?.getSessionFile?.() || process.env.PI_SESSION_FILE,
        ...fields,
      });
      const child = execFile(script, ["--provider", "pi"], { timeout }, () => resolve());
      child.stdin?.on("error", () => {});
      child.stdin?.end(payload);
    } catch {
      // Session metadata, tool inputs and the hook executable are all optional.
      resolve();
    }
  });
}

/// Waits for messages to this agent. They reach it past the editor, so what the user has typed stays.
/// Returns how to stop.
function listen(pi: any, wake: () => void) {
  let over = false;
  let child: ReturnType<typeof execFile> | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const next = () => {
    const options = { maxBuffer: 64 * 1024 * 1024 };
    child = execFile(script, ["--provider", "pi", "--wait", "--json"], options, (error, text) => {
      if (over) return;
      if (!error && text.trim()) {
        try {
          const message = JSON.parse(text);
          wake();
          if (message.user) {
            pi.sendUserMessage(message.text, { deliverAs: "steer" });
          } else {
            pi.sendMessage(
              { customType: "axon", content: message.text, display: true },
              { triggerTurn: true, deliverAs: "steer" },
            );
          }
        } catch (error) {
          console.error("axon:", error);
        }
        next();
        return;
      }
      // An axon that does not know the option. It will not learn it either.
      if (error?.code === 2) return;
      // Another process waits, or another program is in front for the moment.
      timer = setTimeout(next, 10_000);
      timer.unref?.();
    });
    child.on("error", () => {});
    child.stdin?.end();
  };
  next();
  return () => {
    over = true;
    clearTimeout(timer);
    child?.kill();
  };
}

export default function axonPiExtension(pi: any) {
  let stop = () => {};
  let woken = false;
  let said = "";
  pi.on("message_end", (e: any) => {
    const message = e?.message;
    if (message?.role !== "assistant") return;
    const parts = Array.isArray(message.content) ? message.content : [];
    const text = parts.filter((p: any) => p?.type === "text").map((p: any) => p.text).join("\n");
    // Whole characters only: half of one makes the payload invalid.
    const start = [...(text.trim() || message.errorMessage || "").slice(0, 8000)].slice(0, 4000).join("");
    if (start) said = start;
  });
  pi.on("session_start", (e: any, ctx: any) => {
    void emit(ctx, "session_start", { reason: e?.reason });
    stop();
    if (hasTerminal(ctx) && process.env.AXON_INSTANCE_ID) stop = listen(pi, () => (woken = true));
  });
  pi.on("before_agent_start", (e: any, ctx: any) => {
    said = "";
    // What the user has typed is still in the editor if a message from axon began the turn.
    if (woken) void emit(ctx, "user_prompt", { by_itself: true });
    else if (e?.messageType !== "custom") void emit(ctx, "user_prompt");
    woken = false;
  });
  pi.on("tool_call", (e: any, ctx: any) => {
    if (questions.has(e?.toolName)) {
      void emit(ctx, "tool_call", { tool_name: e?.toolName, tool_input: e?.input });
    }
  });
  pi.on("tool_execution_end", (e: any, ctx: any) => {
    if (!e?.parentToolCallId) {
      void emit(ctx, "tool_execution_end", { tool_name: e?.toolName, is_error: e?.isError });
    }
  });
  pi.on("agent_settled", (e: any, ctx: any) => {
    woken = false;
    void emit(ctx, "agent_settled", { aborted: e?.aborted, last_assistant_message: said });
    said = "";
  });
  pi.on("ui_prompt_start", (e: any, ctx: any) => {
    void emit(ctx, "ui_prompt_start", { kind: e?.kind, title: e?.title });
  });
  pi.on("session_shutdown", (e: any, ctx: any) => {
    stop();
    return emit(ctx, "session_shutdown", { reason: e?.reason }, 1500);
  });
}
