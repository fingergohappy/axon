# Install Axon: a guide for agents

You are an AI agent, and a user asked you to set up Axon. Work through the steps in order. Each one can be repeated: skip what is already done.

Axon runs terminals and coding agents in the background of a machine. **Nekox**, for Mac and for iPhone, shows them. Every machine whose terminals the user wants to see needs its own Axon.

## Rules

- **Stop and ask the user** wherever this guide says so, and wait for the answer. Never type a password, accept a macOS permission, scan a code or log in to an account for the user.
- **What is open to others is the user's decision.** Until they have chosen an address, Axon stays on `127.0.0.1`. Do not choose one for them, not even if there is only one. Never listen on `0.0.0.0` or a public address, and leave firewalls alone.
- **Never show a secret**: no `auth_token`, `cluster_secret` or pairing link in the conversation, in a log or in the arguments of a command. `axon pair` prints the link, so run it only with `>/dev/null`. To look at the configuration, use:
  ```bash
  sed -E 's/^((auth_token|cluster_secret|hook_secret|[a-z_]*api_key|push_relay_token|bark_url)[[:space:]]*=).*/\1 "***"/' ~/.config/axon/config.toml
  ```
- **Do not change what the user has.** Show the lines and ask before you change the startup file of a shell, or a setting that somebody has made. Never overwrite a file.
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
- An older one: step 7. This guide needs one whose `axon pair --help` knows `--address`.
- `axon` is not in `~/.local/bin`: it came from a package or was built. Update it the same way, and do not install a second one.
- Windows: install inside WSL2.
- Ask the user, if it is not clear: only this machine, or several? Also the phone?

## 2. Install

**Several machines: first the names.** At its first start Axon takes the host name (`hostname -s`) and keeps it. The name has to be different on every machine, and its data belongs to it, so Axon does not start with another one later. <!-- NU-22 --> If two have the same host name, or one says nothing, such as `localhost`, ask the user for a name, and write it down before the first start:

```bash
( umask 077; mkdir -p ~/.config/axon
test -e ~/.config/axon/config.toml || echo 'node_id = "devbox"' > ~/.config/axon/config.toml )
```

If Axon has run there before, keep the name that `axon tree` shows.

The script downloads the newest release, checks it against `SHA256SUMS.txt`, puts it in `~/.local/bin/axon` and starts a user service, which writes `~/.config/axon/config.toml` if there is none. It needs no `sudo`.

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
| `this system does not run systemd` | As in many containers and in WSL2 without systemd. The program itself is installed. See below. |
| `this shell has no systemd session` | You came here with `su` or `sudo`. Log in as the user itself, for example with `ssh`, and run `~/.local/bin/axon service install`. |
| `Axon is not running on this machine` | Linux: `journalctl --user -u axon -n 20`. macOS: `tail ~/.local/state/axon/daemon.log`. |
| `the download is damaged` | Run it again. If it stays, stop and tell the user. |

Without systemd, start it by hand, and tell the user that it does not start by itself after a reboot:

```bash
mkdir -p -m 700 ~/.local/state/axon      # Axon refuses it if others can read it
nohup ~/.local/bin/axon daemon >> ~/.local/state/axon/daemon.log 2>&1 &
sleep 2; axon tree
```

Where this guide says `axon service restart`, end the daemon with this, and then start it with the lines above. The windows go on running, because the pattern leaves their processes alone. `pkill axon` would end them, too.

```bash
pkill -u "$(id -u)" -xf '[^ ]*axon daemon'; sleep 2
```

If `axon` is not found in a new terminal, `~/.local/bin` is missing in the `PATH`. Many systems add it at the next login. Otherwise **ask the user** whether you may add `export PATH="$HOME/.local/bin:$PATH"` to the startup file of their shell.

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

### Codex

By default all Codex windows share one background server, which also runs their hooks. So Axon cannot tell which window works and which one waits, and messages from the phone stay in a queue. Without that server it can. If this prints `yes`:

```bash
command -v codex >/dev/null && codex --help | grep -q -- --no-daemon && echo yes
grep -n 'alias codex' ~/.zshrc ~/.bashrc ~/.config/fish/config.fish 2>/dev/null
```

then **stop and ask the user** whether you may add this line to the startup file of their shell (`echo $SHELL`), and tell them why:

```bash
alias codex="codex --no-daemon"
```

- There is an alias for `codex` already: show it, and ask how it should become.
- They do not want it: they can type `codex --no-daemon` in Axon.
- Nothing was printed, but there is a `codex`: this version has no such option. Skip this.

The alias counts in new windows, and Codex has to be started again. `axon new --cmd` does not read it, so write `--cmd "codex --no-daemon"` there.

**One machine without a phone: go to step 9.** If it is a Mac, step 5 first.

## 5. Mac: Nekox

Axon must run on the Mac, too: do steps 1 and 2 there. Then **ask the user** to do this, as it needs their eyes and clicks:

1. Download the `.dmg` for `arm64` (Apple) or `x86_64` (Intel) from <https://github.com/fingergohappy/nekox-macos/releases/latest>, open it and drag Nekox into Applications.
2. Open it. macOS asks once whether to open an app from the internet.
3. Allow what Nekox asks for, as they like.

Nekox finds the Axon of its Mac by itself, and through it all machines of step 6.

## 6. Several machines, or a phone

Until now only programs on this machine reach Axon. **Only a phone, and no second machine: go to 6c.** There the user chooses the address.

### 6a. An address for each machine

Look at what there is:

```bash
tailscale ip -4
ip -4 -br addr                   # macOS: ipconfig getifaddr en0
```

**Stop and ask the user** which one to open, and tell them that everybody who can reach it and has the token controls the terminals of this machine:

- **Tailscale** (better): the connection is encrypted, and it works from anywhere.
- **The local network**: only if they trust everybody in it. The token can be read there. Prefer an address that does not change.

Then, on each machine with its own address:

```bash
axon pair --address 100.64.0.10 >/dev/null      # saves the address, and a token if there is none
axon service restart; sleep 2
axon tree; axon service status; curl -fsS -m 5 http://100.64.0.10:7420/v1/health
```

- **It refuses the address**: it says why, and that is meant for the user. Show them the message, and do not get around it. If they know who else is in that network and want it anyway, they set `listen` as the message says. Then `axon pair` in their own terminal makes the token.
- `Axon is not listening on …`: the reason is next to it. If the machine does not have the address now, is Tailscale on?
- `database belongs to another owner` in the log: <!-- NU-22 --> `node_id` is not the name that Axon had at its first start. Put that one back. If two machines have the same name, ask the user: a new name means a new, empty database.
- After this the health check at `127.0.0.1` no longer answers. That is right.

### 6b. Join the machines

All machines share one `cluster_secret`, and each lists the others in `peers.toml`. Do this for every other machine, here `other`, which you reach with `ssh other`. If you cannot, ask the user how. The secret goes through SSH and is not printed:

```bash
F=~/.config/axon/config.toml
grep -q '^cluster_secret *= *"..*"' $F || {
  sed -i.bak '/^cluster_secret *=/d' $F && rm $F.bak      # the empty one
  echo "cluster_secret = \"$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')\"" >> $F; }
ssh other 'grep -c "^cluster_secret *= *\"..*\"" ~/.config/axon/config.toml'      # must be 0. 1: it has one already, so ask the user
grep '^cluster_secret' $F | ssh other 'cd ~/.config/axon && sed -i.bak "/^cluster_secret *=/d" config.toml && rm config.toml.bak && cat >> config.toml'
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

**It worked** if both sides say `online`. After `offline` comes the reason, such as another `cluster_secret`, a wrong name in `peers.toml` or a clock that is wrong. Correct it where it says, and restart Axon there. If there is `no answer` or no connection, and `curl -m 5 http://<its address>:7420/v1/health` works over there but not from here, a firewall is in between. Tell the user which port is closed (TCP 7420), and leave the firewall to them.

### 6c. Phone

One machine is enough: the phone sees all others through it. Take one that is always on. The phone must reach it: in the same network, or anywhere with Tailscale on both.

This part is for the user, as it shows the token. **Ask them** to:

1. install Nekox, 1.0.4 or later, on the iPhone: <https://apps.apple.com/app/id6849102298>;
2. run `axon pair` in their own terminal on that machine. From another one: `ssh -t other '~/.local/bin/axon pair'`. If Axon has no address yet, it asks for one, with the choice between Tailscale and the local network as in 6a. It saves what is missing, offers to restart Axon and draws a QR code;
3. scan the code in Nekox. The code and the link below it are like a password: not in this conversation. If an address has to be typed, then with its beginning: `http://100.64.0.10:7420`. <!-- NU-25 -->

Without systemd, `axon pair` cannot restart Axon. Do that when they have run it, as in step 2.

If the phone gets no answer: does the address answer from another machine (`curl -m 5 http://100.64.0.10:7420/v1/health`)? If not, a firewall may close TCP port 7420, which is for the user to open.

**Tell them** that notifications go through a relay of the project, which can read their title and text. With `push_relay_url = "off"` in `config.toml` on every machine there are none.

## 7. Update

Newer versions change the database, and older programs cannot open it any more. Tell the user, read the notes of the release, and update all machines together. The windows keep running.

```bash
axon update
axon --version; axon tree
```

It takes only a package with the signature of this project, and keeps the program and the database until the new version answers. If that does not happen, both come back as they were. For a `.deb` or `.rpm` it asks for the password of the user and nothing comes back by itself: copy `~/.local/state/axon/axon.db` first, with the service stopped. After an update from 0.3.0 or older, look at the part about Codex in step 4.

## 8. Uninstall

```bash
axon panes
```

**Stop and ask the user**, and show them this list: do they want to end these windows, with everything that runs in them? Then:

```bash
axon service uninstall --end-windows
axon setup --uninstall
rm ~/.local/bin/axon             # or remove the package
```

- Without `--end-windows` the programs go on running, but nothing can show them any more before Axon is installed again.
- Without systemd, end the daemon as in step 2 before this.
- The configuration stays in `~/.config/axon`, the data in `~/.local/state/axon`. Delete them only if the user wants that.
- If you have added lines to the startup file of a shell, ask whether they should go, too.
- Step 3 changed the system. To undo it: `sudo loginctl disable-linger "$USER"`, unless something else needs it.

## 9. Tell the user

In a few sentences, in their language:

- what you installed, the version, and on which machines;
- where it is: the program, the configuration, the data;
- which address it listens on, and who can reach it. Without step 6 that is only this machine;
- what is still theirs to do, such as step 3 or the phone;
- how to stop it (`axon service stop`, or without systemd the `pkill` line of step 2; what runs in the windows goes on), and how to uninstall it (step 8).
