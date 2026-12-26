// axon managed Claude plugin
import type { EngineInterface, Register } from 'claude-code'

type Message = { text: string; user: boolean; interrupt: boolean }

const script = __AXON_SCRIPT__
let turn: string | undefined

/** Waits for one message. It reaches the model past the prompt box, so what the user has typed stays. */
async function receive($: EngineInterface) {
  const argv = [script, '--provider', 'claude', '--wait', '--json']
  let output = ''
  for await (const { stream, text } of $.process.spawn({ argv })) {
    if (stream === 'stdout') output += text
  }
  return output.trim() ? (JSON.parse(output) as Message) : undefined
}

async function submit($: EngineInterface, { text, user, interrupt }: Message) {
  if (interrupt && turn) await $.turn.abort({ turnId: turn }).catch(() => undefined)
  // It joins a running turn, or begins one.
  const sent = await $.prompt.submit(user ? { text, asUser: true, wait: false } : { text, wait: false })
  // Claude takes nothing from a plugin after Esc, until the user has sent something.
  if (sent.drop !== undefined) await $.prompt.fill({ text, mode: 'append' })
}

async function listen($: EngineInterface) {
  for (;;) {
    const message = await receive($).catch(() => undefined)
    if (message) {
      // The next one can come before this one has begun.
      void submit($, message).catch(error => $.ui.log(`axon: ${error}`))
    } else {
      // Another program is in front for the moment, or the daemon is not there.
      await $.clock.sleep(10_000)
    }
  }
}

export const register: Register = on => {
  let listening = false
  on('session.start', async ($, e, next) => {
    const started = await next(e)
    if (!listening && e.isInteractive && (await $.env.get('AXON_INSTANCE_ID'))) {
      listening = true
      void listen($)
    }
    return started
  })
  on('turn.start', ($, e, next) => {
    if (e.agentId === undefined) turn = e.turnId
    return next(e)
  })
  on('turn.complete', ($, e, next) => {
    if (e.turnId === turn) turn = undefined
    return next(e)
  })
}
