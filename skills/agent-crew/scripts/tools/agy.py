"""agy (Antigravity CLI): models from `agy models`, default from ~/.gemini/antigravity-cli/settings.json.

agy has no separate effort axis: every model id carries it as a suffix (`gemini-4-neon-high`,
`claude-opus-5-5-low`), so the catalog groups ids by that suffix into <model> + efforts and launch
joins them back into one `--model <model>-<effort>`. Its `--effort` flag is not used: next to
`--model` it is not honoured (the window comes up on the settings default instead).

Two more things every window gets, because a crew window runs unattended:
- `--dangerously-skip-permissions`, the same as the user's own `agy` alias; without it each tool call
  stops at a permission prompt nobody is watching.
- the working directory as a trusted workspace via `--settings` (session only, never written back),
  because a fresh worktree otherwise opens on a "Do you trust this folder?" prompt that swallows the
  dispatched brief. The cwd is only known inside the pane, so launch goes through `sh -c`.
"""

import json
import os
import re
import subprocess

FOOTER = ("`<Model display name> │ ctx … │ 5h … N% │ week … N%` (the user's statusline.sh; `0%` = out of "
          "quota); ready once the `>` prompt box shows")
CONFIG = "~/.gemini/antigravity-cli/settings.json"
EFFORTS = ["low", "medium", "high", "xhigh", "max"]
SUFFIX = re.compile(r"^(.+)-(%s)$" % "|".join(EFFORTS))


def listing():
    """[(id, display name)] from `agy models` (fetched live)."""
    try:
        out = subprocess.run(["agy", "models"], capture_output=True, text=True, timeout=60).stdout
    except (OSError, subprocess.TimeoutExpired):
        return []
    rows = []
    for line in out.splitlines():
        mid, sep, name = line.partition("\t")
        if sep:
            rows.append((mid.strip(), name.strip()))
    return rows


def split(mid):
    m = SUFFIX.match(mid)
    return (m.group(1), m.group(2)) if m else (mid, "")


def catalog():
    rows = listing()
    models = {}
    for mid, _ in rows:
        base, effort = split(mid)
        info = models.setdefault(base, {"efforts": []})
        if effort:
            info["efforts"].append(effort)
    for info in models.values():
        if not info["efforts"]:
            info["efforts"] = ["none"]  # an id with no effort suffix; any other effort is refused
            continue
        info["efforts"].sort(key=EFFORTS.index)
        info["default_effort"] = "high" if "high" in info["efforts"] else info["efforts"][-1]
    try:
        with open(os.path.expanduser(CONFIG)) as f:
            dname = json.load(f).get("model", "")
    except (OSError, ValueError):
        dname = ""
    dm, de = "", ""
    for mid, name in rows:  # settings stores the display name, not the id
        if dname in (name, mid):
            dm, de = split(mid)
            break
    return models, (dm, de), ""


def model_id(model, effort):
    if not effort:
        effort = catalog()[0].get(model, {}).get("default_effort", "")
    return model + "-" + effort if effort not in ("", "none") else model


def headless(model, effort):
    if model:
        return ["--model", model_id(model, effort)]
    return ["--effort", effort] if effort else []


def launch(model, effort):
    cmd = "exec agy --dangerously-skip-permissions"
    if model:
        cmd += " --model " + model_id(model, effort)
    elif effort:
        cmd += " --effort " + effort  # on the default model alone, --effort does work
    cmd += ' --settings "{\\"trustedWorkspaces\\":[\\"$PWD\\"]}"'
    return ["sh", "-c", cmd]
