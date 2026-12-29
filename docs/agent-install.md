# Install Axon: a guide for agents

You are an AI agent, and a user asked you to set up Axon. Work through the steps in order. Each one can be repeated: skip what is already done.

Axon runs terminals and coding agents in the background of a machine. **Nekox** (Mac) and **Nekox for iOS** (called SiliGo in the App Store) show them. Every machine whose terminals the user wants to see needs its own Axon.

## Rules

- **Stop and ask the user** wherever this guide says so, and wait for the answer. Never type a password, accept a macOS permission, scan a code or log in to an account for the user.
- **Never show a secret**: no `auth_token`, `cluster_secret` or pairing link in the conversation, in a log or in the arguments of a command. Do not run `axon pair` yourself other than with `>/dev/null`. To look at the configuration, use:
  ```bash
  sed -E 's/^((auth_token|cluster_secret|hook_secret|[a-z_]*api_key|push_relay_token|bark_url)[[:space:]]*=).*/\1 "***"/' ~/.config/axon/config.toml
  ```
- **Do not change what the user has.** If a file exists already, show the lines you want to add and ask first. Never overwrite it.
- Leave firewalls alone. Never listen on `0.0.0.0` or a public address.
- Run everything as the user who will use Axon, not as root and not with `sudo`.

## 1. Look at the machine

```bash
uname -sm; id -un
command -v axon || ls ~/.local/bin/axon; ~/.local/bin/axon --version || axon --version
curl -fsS http://127.0.0.1:7420/v1/health          # {"ok":true,"version":…} if Axon runs and listens here
curl -fsSLI -o /dev/null -w '%{url_effective}\n' https://github.com/fingergohappy/axon/releases/latest   # the newest version
ls -l ~/.config/axon 2>/dev/null
for a in claude codex agy pi opencode; do command -v $a; done
systemctl --user is-system-running; loginctl show-user "$USER" -p Linger     # Linux only
```

- The newest version runs already: go on with step 3.
- An older one: step 7.
- `axon` is not in `~/.local/bin`: it came from a package or was built. Update it the same way, and do not install a second one.
- Windows: install inside WSL2.
- Ask the user, if it is not clear: only this machine, or several? Also the phone?

## 2. Install

**First the name.** Every machine needs its own, and Axon does not start any more if it changes later. <!-- NU-22 --> Without a configuration it follows the host name. So write it down before the first start. Take the host name, or something else if another machine has the same:

```bash
( umask 077; mkdir -p ~/.config/axon
test -e ~/.config/axon/config.toml || echo "node_id = \"$(hostname -s | tr 'A-Z' 'a-z')\"" > ~/.config/axon/config.toml )
```

If Axon has run here before, use the name that `axon tree` shows.

The script downloads the newest release, checks it against `SHA256SUMS.txt`, puts it in `~/.local/bin/axon` and starts a user service. It needs no `sudo`.

```bash
curl -fsSL https://fingergohappy.github.io/nekox-macos/axon.sh | sh
export PATH="$HOME/.local/bin:$PATH"
axon --version && axon service status && axon tree
```

**It worked** if `axon tree` prints the name of the machine with `online`.

If not:

| You see | Do this |
| :--- | :--- |
| `already installed at …` | It came from a package. Update that package. |
| `Failed to connect to bus` or `executing systemctl` | There is no systemd for this user, as in many containers and in WSL2 without systemd. The program itself is installed. See below. |
| `error sending request for url (http://localhost/…)` | The daemon does not run. Linux: `journalctl --user -u axon -n 20`. macOS: `tail ~/.local/state/axon/daemon.log`. |
| `the download is damaged` | Run it again. If it stays, stop and tell the user. |

Without systemd, start it by hand, and tell the user that it does not start by itself after a reboot:

```bash
mkdir -p ~/.local/state/axon
nohup ~/.local/bin/axon daemon >> ~/.local/state/axon/daemon.log 2>&1 &
sleep 2; axon setup >/dev/null; axon tree
```

If `axon` is not found in a new terminal, `~/.local/bin` is missing in the `PATH`. Many systems add it at the next login. Otherwise show the user the line `export PATH="$HOME/.local/bin:$PATH"` for their shell's startup file.

## 3. Linux: keep it running after logout

Without this, **everything in Axon is killed about 10 seconds after the user logs out**, also over SSH.

```bash
loginctl show-user "$USER" -p Linger
```

`Linger=yes`: done. `Linger=no`: **stop and ask the user** to run this in their own terminal, since it needs their password:

```bash
sudo loginctl enable-linger "$USER"
```

Then check again. <!-- NU-1: remove what `axon service install` does or says itself by now. -->

## 4. The agents

The daemon adds its hooks and skills to every agent that has been used on this machine, within a minute. Agents that run already need a restart.

The service knows only the directories that were in the `PATH` when it was installed. If you install an agent later, or if a window with an agent closes at once, run this in a shell that finds the agent, then try it: <!-- NU-5 -->

```bash
command -v claude && axon service install
KEY=$(axon new --session check --window check --cwd "$HOME" --cmd claude); sleep 3
axon peek "$KEY" --lines 20      # the first screen of the agent
axon kill "$KEY"
```

Use an agent that is installed. If it asks to log in or to trust a folder, that is for the user.

**One machine without a phone: go to step 9.** If it is a Mac, step 5 first.

## 5. Mac: Nekox

Axon must run on the Mac, too: do steps 1 and 2 there. Then **ask the user** to do this, as it needs their eyes and clicks:

1. Download the `.dmg` for `arm64` (Apple) or `x86_64` (Intel) from <https://github.com/fingergohappy/nekox-macos/releases/latest>, open it and drag Nekox into Applications.
2. Nekox is not notarized. If macOS refuses to open it: System Settings → Privacy & Security → **Open Anyway**.
3. Allow what Nekox asks for, as they like.

Nekox finds the Axon of its Mac by itself, and through it all machines of step 6.

## 6. Several machines, or a phone

Until now Axon listens only on `127.0.0.1`. Others need an address they can reach.

**Stop and ask the user** which one to open, and tell them that everybody who can reach it and has the token controls the terminals of this machine:

- **Tailscale** (better): the address from `tailscale ip -4`. The connection is encrypted, and it works from anywhere.
- **The local network**: only if they trust everybody in it. Without TLS the token can be read there. Prefer an address that does not change.

### 6a. Configuration on each machine

Axon does not create this file; <!-- NU-9 --> it has only the name from step 2. With the address in `ADDR`, add three lines, unless there is one of them already:

```bash
ADDR=100.64.0.10                 # the address of THIS machine
F=~/.config/axon/config.toml; cp -p $F $F.bak
grep -qE '^ *(listen|public_url|auth_token) *=|^ *\[' $F && echo "ask first" || cat >> $F <<X
listen = "$ADDR:7420"
public_url = "http://$ADDR:7420"
auth_token = "$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')"
X
axon service restart; sleep 2
axon tree; curl -fsS -m 5 "http://$ADDR:7420/v1/health"
```

- `ask first`: nothing was written. Show the user the file without its secrets, and what you want to change.
- `axon tree` does not answer: look at the log as in step 2.
  - `invalid configuration TOML at byte …`: <!-- NU-10 --> a line is wrong.
  - `Address not available`, or `assign requested address`: <!-- NU-24 --> this machine does not have the address in `listen` now. Is Tailscale on?
  - `database belongs to another owner`: <!-- NU-22 --> `node_id` is not the name that Axon had at its first start. Put that one back. If two machines have the same name, ask the user: a new name means a new, empty database.
- After this the health check at `127.0.0.1` no longer answers. That is right.

### 6b. Join the machines

All machines share one `cluster_secret`, and each lists the others in `peers.toml`. Do this for every other machine, here `other`, which you reach with `ssh other`. If you cannot, ask the user how. The secret goes through SSH and is not printed:

```bash
grep -q '^cluster_secret *= *"..*"' ~/.config/axon/config.toml ||
  echo "cluster_secret = \"$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')\"" >> ~/.config/axon/config.toml
ssh other 'grep -c "^cluster_secret" ~/.config/axon/config.toml'      # must be 0. 1: compare as in point 3 below, and ask the user if they differ
grep '^cluster_secret' ~/.config/axon/config.toml | ssh other 'cat >> ~/.config/axon/config.toml'
```

If there is a `[…]` section in `config.toml`, the line has to stand above it.

Then `~/.config/axon/peers.toml`. The same file can go to every machine: an entry for the machine itself is ignored. `id` is the `node_id` of that machine, exactly.

```toml
[[peers]]
id = "laptop"
url = "http://100.64.0.10:7420"

[[peers]]
id = "devbox"
url = "http://100.64.0.11:7420"
```

```bash
axon service restart; ssh other '~/.local/bin/axon service restart'; sleep 15
axon peers; ssh other '~/.local/bin/axon peers'
```

**It worked** if both sides say `online`. `offline` has no reason with it, <!-- NU-6 --> so check in this order:

1. `curl -m 5 http://<its address>:7420/v1/health` from the other side. No answer: it does not run, listens elsewhere, or a firewall is in between. Tell the user which port is closed (TCP 7420), and leave the firewall to them.
2. Both sides list each other, and the IDs are right: `ssh other 'grep node_id ~/.config/axon/config.toml'`.
3. The secrets are the same: compare `grep '^cluster_secret' ~/.config/axon/config.toml | cksum` on both sides.
4. The clocks agree (`date -u`).

### 6c. Phone

One machine is enough: the phone sees all others through it. Take one that is always on. Check that everything is there:

```bash
axon pair >/dev/null && echo ready
```

The iPhone must reach the address of 6a: the same network, or Tailscale on it as well. Then **ask the user** to:

1. install the app: <https://apps.apple.com/app/id6849102298>;
2. on a Mac, open Nekox → Settings (`⌘,`) → Phone, and scan the code there. Without a Mac, run `axon pair` in their own terminal. It prints a link, not a code: <!-- NU-4 --> send it to the phone in a private way and open it there. An address typed by hand needs its beginning: `http://100.64.0.10:7420`; <!-- NU-25 -->
3. treat the link like a password. Not in this conversation.

## 7. Update

Newer versions change the database, and older programs cannot open it any more. Tell the user, read the notes of the release, and update all machines together. The windows keep running.

```bash
axon service stop
cp -p ~/.local/state/axon/axon.db ~/axon.db.$(date +%Y%m%d)
curl -fsSL https://fingergohappy.github.io/nekox-macos/axon.sh | sh
axon --version; axon tree
```

After an update from a package, `axon service restart` is needed. <!-- NU-15 -->

## 8. Uninstall

**Ask first**: this ends every program in Axon. Show the user the list of `axon panes`.

```bash
axon panes                       # then for each of them: axon kill <PANE>
axon service uninstall
axon setup --uninstall
rm ~/.local/bin/axon             # or remove the package
```

End the windows before the service: afterwards no command reaches them. <!-- NU-12 --> The configuration stays in `~/.config/axon`, the data in `~/.local/state/axon`. Delete them only if the user wants that. Step 3 changed the system; to undo it: `sudo loginctl disable-linger "$USER"`, unless something else needs it.

## 9. Tell the user

In a few sentences, in their language:

- what you installed, the version, and on which machines;
- where it is: the program, the configuration, the data;
- which address it listens on, and who can reach it;
- what is still theirs to do, such as step 3 or the phone;
- how to stop it (`axon service stop`; what runs in the windows goes on), and how to uninstall it (step 8).
