---
title: Local runs
description: Run your CoderHelm tickets on your own machine with your own Claude Code, set up in one command.
order: 1
---

With local runs, the tickets assigned to you run on your own Mac or Linux machine, with your own Claude Code, instead of in CoderHelm's cloud. CoderHelm still plans the work, checks it again and opens the pull request. Your machine does the coding in between.

Why run on your machine:

- **Your real toolchain.** The languages, SDKs, licensed tools and caches you already have. No waiting for a cold build box.
- **Your network.** An internal package mirror or a private registry your team allows.
- **Your Claude plan pays for the coding.** CoderHelm's planner and reviewer still run on your team's model key.

## Set up in one command

```sh
curl -fsSL https://coderhelm.com/install | sh
```

The script downloads the runner for your system, checks that CoderHelm's release workflow built and signed it, installs it as `~/.coderhelm/bin/coderhelm`, makes `coderhelm` run by name in the same terminal and every new one, and runs `coderhelm setup`. Setup:

1. opens your browser to connect this machine to your CoderHelm team (one click if you are signed in; the page and the terminal show the same 4 digit code);
2. finds Claude Code and signs Claude in for CoderHelm runs, in your browser (see [Your Claude account](#your-claude-account));
3. shows one screen: the clones of your team's repositories it found on this machine (the folder you ran it in, and the usual code folders of your home folder; Documents, Desktop and Downloads only after you say yes or with `--scan-all`), ticked, and how runs use the machine, each choice with its default. Enter takes them all; `--yes`, or no terminal, takes them without asking. They are saved to the same settings Your machine shows; then it checks each repository is ready on this machine.

Later: `coderhelm add` in a clone's folder runs that repository here, `coderhelm remove owner/name` stops it, `coderhelm repos` lists them with the clones found, and `coderhelm settings` shows or changes the choices (`coderhelm settings set keep-awake off`). `coderhelm` on its own shows the machine's state and the next step. Tab completion for zsh, bash and fish is installed with the runner (`coderhelm completion --install` puts it back).

When it says **Ready**, tickets assigned to you with the CoderHelm label run on this machine. `coderhelm status` says the same at any time, with the Claude account runs use.

**PATH.** `coderhelm` works in the terminal you installed from as soon as the script ends, with nothing to paste or reload. A piped script can't change its terminal's PATH, so the script links `coderhelm` into the first ordinary bin folder already on that PATH that is yours to write (`/opt/homebrew/bin`, `/usr/local/bin` when it is yours, `~/.local/bin` or `~/bin`; the last two are made when PATH names them). It never uses `sudo` and never writes into a folder you don't own; someone else's `coderhelm` is left alone. For new terminals, like rustup, it adds one line to your shell's startup files (`~/.zshenv` for zsh, `~/.bashrc` and `~/.profile` for bash and other shells, and a file in `~/.config/fish/conf.d` for fish) that reads `~/.coderhelm/env`. It says what it changed and never adds anything twice. Only on a machine with no such folder on PATH does it print one line to paste in that terminal.

The runner keeps it so: each time it starts (which includes after a self-update) it checks the link, the env file and the startup lines and puts back what is missing, and logs `path_fixed` when it changed something, so an install made by an older script heals by itself. `coderhelm status` and `coderhelm diagnose` do the same from your terminal and say what they fixed. `coderhelm uninstall` takes out the lines and the link, and only a link that points at `~/.coderhelm/bin/coderhelm`. With `--no-modify-path` the script, and the runner after it, leave your PATH folders and startup files alone.

**Running it again** is safe: the same version is not downloaded again, a machine that is connected stays connected, and a Claude sign-in that is there is kept, so setup asks for nothing it already has.

You need:

- macOS or Linux, on an arm64 or x86_64 processor. On Windows, use WSL2 (`wsl --install`) and run the same command inside it.
- [Claude Code](https://docs.claude.com/en/docs/claude-code/setup).
- [cosign](https://docs.sigstore.dev/cosign/system_config/installation/), which the script uses to check the download (`brew install cosign` on a Mac). Without it, the script stops and installs nothing. Homebrew, below, does not need it.
- Your GitHub login linked in CoderHelm (Settings, then Link GitHub). CoderHelm only offers your machine work on repositories you can read on GitHub, so a machine can't be connected without it.

Run the script as yourself, not with `sudo`. The runner and everything it keeps belong to one person on one machine.

Options: `--version X.Y.Z` installs a given release, `--no-setup` installs without connecting, `--no-modify-path` leaves your shell's startup files alone, and `--server URL` is for your own CoderHelm install (below). The script never replaces a newer runner with an older one.

### With Homebrew

```sh
brew install coderhelm/tap/coderhelm && coderhelm setup
```

### Your own CoderHelm install

If your team runs CoderHelm on its own AWS account, your install serves the same script. Point it at your install:

```sh
curl -fsSL https://coderhelm.larkspur.dev/api/runner/install.sh | sh -s -- --server https://coderhelm.larkspur.dev
```

The runner still comes from CoderHelm's signed GitHub releases, never from your install, so nobody with access to an install can hand your machine a different program.

## Your Claude account

CoderHelm runs use a Claude settings folder of their own (`~/.coderhelm/claude`), so your own hooks, plugins, MCP servers and history stay out of them, and CoderHelm sessions stay out of your history.

That folder needs its own Claude sign-in. Claude Code keeps a sign-in per settings folder, and a sign-in can't be shared between two folders: each refresh replaces the sign-in's refresh token, so a copy in a second folder would sign one of them out, possibly your own Claude Code. So when you are already signed in to Claude Code, setup says so and asks for one approval in your browser; if you're signed in to claude.ai there, that is one click and no password. Your own Claude Code stays exactly as it was. Setup runs Claude's sign-in on your terminal even when the install command was piped into `sh`. CoderHelm never sees your Claude credentials.

If the sign-in is closed or fails, setup ends with the one command to try again: `coderhelm claude-login`. The same command switches the account runs use. `coderhelm status` shows which account that is (its plan, never the account's name).

Any Claude account your team allows works: a Team or Enterprise seat, an API key, a cloud provider account, or a personal Pro or Max plan. With a personal plan, turn off **Help improve Claude** in Claude's privacy settings; setup reminds you. With it on, Anthropic may keep what your runs send for up to five years and use it to train models; with it off, for 30 days.

Your runs share your Claude plan's limits with the rest of your Claude use.

## What the runner can and can't touch

The runner works only in a copy of each repository that CoderHelm keeps under `~/.coderhelm`, never in your own working copy. In that copy, Claude Code runs with a fixed safety profile built into the runner:

- It can read and change the repository's files, and run the repository's own build, test and lint commands.
- It can't push, open pull requests, use `gh`, `curl` or `wget`, or publish packages.
- It can't read your SSH keys, cloud credentials, `.env` files or anything else outside the repository copy.
- It reaches only the hosts the profile allows (package registries, GitHub for reading, and any your team adds), through Claude Code's sandbox.
- It loads no personal MCP servers or plugins, and no project hooks or settings from the repository.
- It can't approve its own denied actions, and nobody can approve them from the dashboard, email or chat. A command the profile refuses stays refused for that run.

The runner never listens on a network port. CoderHelm can narrow the safety profile for your team, never widen it.

When the run is done, the runner uploads its changes. CoderHelm rebuilds the commits on its side, refuses changes to workflows, CODEOWNERS, git hooks, Claude settings and lockfiles, scans the change for secrets, runs its checks again and only then pushes as its bot. A pull request from your machine follows your own GitHub rights for merging: it needs a review from someone else, and CoderHelm only merges it on its own when you could have.

## What is sent, and what is never sent

Sent to CoderHelm while a ticket runs:

- short progress summaries: which plan task, which files (paths in the repository), what kind of command ran and test counts, with anything that looks like a secret hidden;
- your answers to questions the run asks;
- the finished change, for CoderHelm to check and push;
- the machine's name, its readiness and the runner's version.

Never sent:

- Claude's transcript, your prompts or Claude's replies;
- command output or file contents, apart from the change itself;
- anything from outside the repository copy;
- your Claude credentials or your GitHub credentials.

Never sent to your machine: your team's model keys, CoderHelm's GitHub App key, Jira, Slack and other connection credentials, live databases and logs, other repositories' code and other people's work. A run gets a token that reads only what that run needs (its ticket, its repository, your team's rules) and only while the run lasts.

Claude sessions are not kept on your machine by default: the runner starts Claude without saving the session, and deletes what Claude leaves behind when the run ends. Your team can choose to keep them for up to 7 days.

## When your machine is away

A closed lid or a lost connection does not lose the ticket. Your team decides what happens: by default CoderHelm waits 10 minutes for your machine, then runs the ticket in its cloud. A run already in progress continues in the cloud from its last checkpoint.

- `coderhelm pause` stops taking tickets; new ones run in CoderHelm's cloud. `coderhelm resume` takes them again.
- `coderhelm status` shows what is running and whether each repository is ready.

## Removing a machine

```sh
coderhelm uninstall
```

(`coderhelm remove` stops running one repository on this machine; on its own it names this command.) The machine stops taking tickets, and the runner deletes its repository copies and CoderHelm's Claude folder.

If the machine is lost, remove it from your page in CoderHelm (or ask an admin to, from the list of runners). That ends its access at once. If it ever connects again, the runner deletes everything CoderHelm put on it.

## Updates

The runner updates itself between runs, from CoderHelm's signed GitHub releases only, and checks each update the way the install script does. It never moves to an older version.

More on how all this is protected: [Local runs security](security.md).
