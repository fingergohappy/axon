---
name: axon-name
description: Name the Axon pane this conversation runs in after its task, as shown in the Nekox sidebar. Only when the user calls it.
argument-hint: "[<name>]"
disable-model-invocation: true
---

# axon-name

1. `echo "$AXON_PANE_KEY"; axon panes | grep -F "${AXON_PANE_KEY#*:}"` shows this pane with its present WINDOW and NAME. An empty key means this is no Axon pane: say so and stop.
2. Take the name from the arguments. Without one, make it from what this conversation is about now: the thing and what happens to it, in the user's language, at most 12 Chinese characters or 4 English words, e.g. `登录过期修复`, `agy 投递`. When nothing has been worked on yet, ask for a name.
3. The present name is NAME, or WINDOW when NAME is `-`. If it is only a default (`shell`, a bare program name such as `claude`, `agy`, `zsh`), go on. Otherwise somebody chose it, and the new one replaces it: ask `<present> → <new>?` in one line, end the turn, and go on when the user agrees.
4. `axon rename "$AXON_PANE_KEY" "<name>"`. In a window with a single pane this renames the window too.
5. Answer with the new name, nothing else.
