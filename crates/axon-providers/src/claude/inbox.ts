// axon managed Claude plugin
import type { EngineInterface, Register } from 'claude-code'

type Message = { text: string; user: boolean; interrupt: boolean }

const script = __AXON_SCRIPT__
let turn: string | undefined
/** What Claude has refused. */
const refused: Message[] = []
/** One at a time writes into the prompt box, or it would lose what another has added. */
let filling = Promise.resolve()

/** Waits for one message. It reaches the model past the prompt box, so what the user has typed stays. */
async function receive($: EngineInterface) {
  const argv = [script, '--provider', 'claude', '--wait', '--json']
  let output = ''
  for await (const { stream, text } of $.process.spawn({ argv })) {
    if (stream === 'stdout') output += text
  }
  return output.trim() ? (JSON.parse(output) as Message) : undefined
}

/** Claude takes nothing from a plugin after Esc, until the user has sent something. */
function keep($: EngineInterface, message: Message) {
  // What the user has written is best in their prompt box. The rest does not belong there.
  if (!message.user) {
    refused.push(message)
    return
  }
  filling = filling
    .then(async () => {
      const draft = (await $.prompt.read()).text
      await $.prompt.fill({ text: draft ? `${draft}\n${message.text}` : message.text })
    })
    .catch(error => $.ui.log(`axon: ${error}`))
}

async function submit($: EngineInterface, message: Message) {
  const { text, user } = message
  try {
    // It joins a running turn, or begins one.
    const sent = await $.prompt.submit(user ? { text, asUser: true, wait: false } : { text, wait: false })
    if (sent.drop !== undefined) keep($, message)
  } catch (error) {
    $.ui.log(`axon: ${error}`)
    keep($, message)
  }
}

async function listen($: EngineInterface) {
  for (;;) {
    const message = await receive($).catch(() => undefined)
    if (message) {
      if (message.interrupt && turn) await $.turn.abort({ turnId: turn }).catch(() => undefined)
      // The next one can come before this one has begun.
      void submit($, message)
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
    if (e.agentId === undefined) {
      turn = e.turnId
      for (const message of refused.splice(0)) void submit($, message)
    }
    return next(e)
  })
  on('turn.complete', ($, e, next) => {
    if (e.turnId === turn) turn = undefined
    return next(e)
  })
}
