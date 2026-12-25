# Agents are often started through aliases, which the process table does not show.
# Export the typed command name so that axon can read it from the agent's environment.
if [[ -n $AXON_PANE_ID ]]; then
  _axon_launch_command() {
    emulate -L zsh
    local word name=
    for word in ${(z)1}; do
      case $word in
        [A-Za-z_]*=*|command|exec|env|noglob|nocorrect) ;;
        *) name=${${(Q)word}:t}; break ;;
      esac
    done
    export AXON_LAUNCH_COMMAND=$name
  }
  autoload -Uz add-zsh-hook
  add-zsh-hook preexec _axon_launch_command
fi
