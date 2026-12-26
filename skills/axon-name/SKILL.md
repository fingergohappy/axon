---
name: axon-name
description: MANDATORY first step when the user gives the first work to do in a conversation, however small, if $AXON_PANE_KEY is set. Names your own Axon pane after that work, so the user can tell it apart in the Nekox sidebar. Once per conversation, before any other tool; a greeting or a quick question is no work yet. Also when the user asks for a name or calls it.
argument-hint: "[<name>]"
---

# axon-name

1. `echo "$AXON_PANE_KEY"; axon panes | grep -F "${AXON_PANE_KEY#*:}"` shows this pane with its present WINDOW and NAME. No key or no line: there is nothing to name.
2. The present name is NAME, or WINDOW when NAME is `-`. It is a default if it is `shell` or a bare program name such as `claude`, `agy` or `zsh`. Anything else somebody chose.
3. Take the new name from the arguments. Without one, make it from the task: the thing and what happens to it, in the user's language, at most 12 Chinese characters or 4 English words, e.g. `登录过期修复`, `agy 投递`. Asked for a name with no task yet, ask which one.
4. Over a default, `axon rename "$AXON_PANE_KEY" "<name>"`. In a window with a single pane this renames the window too.
   Over a chosen name:
   - Nobody asked you: leave it as it is.
   - The user asked: write `<present> → <new>?` in one line, end the turn, and rename when the user agrees.
5. If you came here unasked, go on with the task without a word about the name. Otherwise answer with the new name, nothing else.
