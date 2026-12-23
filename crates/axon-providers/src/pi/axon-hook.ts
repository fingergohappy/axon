// axon managed pi extension
import { execFile } from "node:child_process";

const script = __AXON_SCRIPT__;
const questions = new Set(["ask_user_question", "AskUserQuestion", "ask_question", "ask_user"]);

function emit(ctx: any, name: string, fields: Record<string, unknown> = {}, timeout = 2500) {
  return new Promise<void>((resolve) => {
    try {
      if (typeof ctx?.mode === "string" ? ctx.mode !== "tui" : ctx?.hasUI === false) {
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

export default function axonPiExtension(pi: any) {
  pi.on("session_start", (e: any, ctx: any) => {
    void emit(ctx, "session_start", { reason: e?.reason });
  });
  pi.on("before_agent_start", (e: any, ctx: any) => {
    if (e?.messageType !== "custom") void emit(ctx, "user_prompt");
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
    void emit(ctx, "agent_settled", { aborted: e?.aborted });
  });
  pi.on("ui_prompt_start", (e: any, ctx: any) => {
    void emit(ctx, "ui_prompt_start", { kind: e?.kind, title: e?.title });
  });
  pi.on("session_shutdown", (e: any, ctx: any) => {
    return emit(ctx, "session_shutdown", { reason: e?.reason }, 1500);
  });
}
