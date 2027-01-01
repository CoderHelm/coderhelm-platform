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
brew tap coderhelm/tap && brew trust coderhelm/tap && brew install coderhelm && coderhelm setup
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

A run never works in your own checkout. It works in its own copy: a new git worktree of your clone, at the base branch, once you saved **How this repo runs on your Mac** on Your machine (or `coderhelm project use`), and otherwise a copy CoderHelm keeps under `~/.coderhelm`. Your branch, your uncommitted changes and your files are never touched. When you saved them, the runner also copies the gitignored files the app needs (such as `.env.local`, local config and a repo `.npmrc`) into the run's copy, runs your setup command once before Claude starts, uses your login shell's PATH and version managers, and checks the work with the repository's tests, lint and git hooks. Those local files never leave the machine.

A repository a run creates in its copy, such as a new project with its own git folder, is part of the change as plain files. What the copy's own `.gitignore` leaves out stays out. A repository the run cloned, and a submodule, are not part of the change. When one of them has work that is not on its remote, the whole copy stays where it is and the run's log says where and why. `coderhelm project clean` lists those copies with their size and reason, and `coderhelm project clean <folder>` deletes one with the work in it.

In that copy, Claude Code runs with a fixed safety profile built into the runner:

- It can read and change the repository's files, and run the repository's own scripts and your languages' common build, test, lint and format commands. Commands run as in CI, nothing waits for a keypress, and a command that never ends is stopped after 5 minutes.
- It can't push, open pull requests, use `gh`, `curl` or `wget`, or publish packages.
- It can't read your SSH keys, cloud credentials, `.env` files or anything else outside the repository copy. A `.env` file brought into the copy is for the app's own commands; Claude can't open it.
- It reaches only the hosts the profile allows (package registries, GitHub for reading, and any your team or you add), through Claude Code's sandbox.
- It loads no plugins, hooks or settings, yours or the repository's. **Your own MCP servers** are the exception you control: see below.
- **It asks you instead of failing quietly.** A command its rules don't allow becomes a question on the run page, in a notification and in `coderhelm asks`: **Allow once**, **Always in this repo** or **Deny**. Nobody keeps a command list first: **Always** saves the command for later runs, with the day and the ticket it came from. A team's list of commands people may allow only narrows that; then the ask says what the team allows, and anything else is allowed once. The run waits up to 10 minutes, then denies and goes on. A host the sandbox refused becomes a question for the next runs: **Allow in this repo** or **Keep blocked**; a host that looks like production is never allowed for good. The hard denials above, reads of credentials and anything outside the copy are never asked about. `coderhelm allow <ask> once|always|deny` answers from the terminal.
- **Production settings stop a run before it starts.** If a setting your setup brought, or the run's environment, looks like production (a database or service on a host named for production, a live Stripe key, a cloud profile named for production, `NODE_ENV=production` and the like), the run goes to CoderHelm's cloud before anything runs. `coderhelm safe <repo> <SETTING>` marks a setting as safe for runs of that repository on this machine.

### Use my setup

Runs on your machine use your own Claude Code setup: the skills in `~/.claude/skills`, the helper agents in `~/.claude/agents`, those of the plugins you turned on in Claude Code, your own CLAUDE.md and, when mise is installed, the tool versions a repository pins. They are on unless you or your team turn them off, in setup, on Your machine or for one repository. The runner copies them into the run's own files each time, after checking them: a skill that runs commands when it loads, has hooks, needs a tool runs don't have or needs its plugin's own files is left out, and the run page names it with the reason. When two have the same name, a plugin's is used with the plugin's name in front (`tools-lint`). A skill's scripts, private hosts and auto memory stay off until you pick them.

### Use my MCP servers

Runs on your machine can use the MCP servers you set up in Claude Code, so a ticket that needs, say, your read-only cloud or docs server can use it there. The runner finds them where Claude Code keeps them: user scope and local scope in `~/.claude.json`, project scope in your clone's `.mcp.json`, and the servers of the plugins you turned on in Claude Code. If you run Claude Code with `CLAUDE_CONFIG_DIR` set, Claude Code keeps `.claude.json`, its settings and its plugins in that folder instead, and so does the runner: `coderhelm setup` notes the folder your terminal uses, so the background service reads the same place without your shell's settings (run setup again from a terminal with the other folder to change it). 

The connectors on your Claude account (claude.ai) are used too. They aren't in any file on your machine: Claude Code fetches them from the account it is signed in with. So runs get the connectors of the account the runs' own Claude folder is signed in with (setup's Claude sign-in), and the runner learns their names, and whether each is connected, from `claude mcp list` in that folder, run from an empty folder of its own and kept for a few hours (refreshed when it is ten minutes old at a run's start). The list is made again when you open Your machine or run `coderhelm settings mcp`. Each is on by default once connected on claude.ai, and every one of its tools asks you first, since the runner can't see which only read. A connector claude.ai couldn't reach says so and stays on; one you haven't connected says that. Turn one off like any server (`coderhelm settings mcp off claude_ai_Notion`; a connector goes by the name Claude Code gives its tools). Plan rounds don't get connectors.

How a run gets them: `--strict-mcp-config` keeps out every server that isn't in a `--mcp-config` file, connectors included, and Claude Code has no flag that keeps one and not the other. So a round with a connector on goes without `--strict-mcp-config`, and its settings deny by name (`deniedMcpServers`) every connector that is off and any server or plugin someone added to the runs' own Claude folder. The repository's `.mcp.json` stays out either way, since rounds load only user settings (`--setting-sources user`). A round with no connector on keeps `--strict-mcp-config`.

Setup's "Your MCP servers" step first says what runs get in three groups (From your Claude account, On this Mac, From this repository, "none" when a group is empty), then lists each one with where it is and ticks the ones that are on; untick any you don't want. A repo's server you haven't approved in Claude Code here says "came with the repo" and isn't ticked: tick it to use it in runs. That choice is the approval runs need (the server goes in the run's own MCP file); your own Claude Code isn't changed. `coderhelm settings mcp` and Your machine show the defaults below with their reasons:

- **On by default:** every server you set up yourself (user, local and plugin servers), every connector connected on claude.ai, and a project server you approved for the repo. A server that signs in through Claude Code is on too, and says "needs a sign-in" until it is signed in for runs. Setup offers that sign-in, and `coderhelm settings mcp signin <server>` does it later: your browser opens once, and your own Claude Code's sign-ins aren't used or changed.
- **Off by default:** a connector not connected on claude.ai yet; a server whose settings look like production; and a project server you haven't approved yet, or turned off, in Claude Code. A server named like CoderHelm's own is never used.

Turn any one on or off on Your machine or with `coderhelm settings mcp on <server>` and `coderhelm settings mcp off <server>` (`reset` puts it back to its default). A server that came with a repo is on for that repo only: when more than one repo has one by that name, add `--repo owner/name`. Turning a name off without `--repo` covers every server of that name. What you turned off stays off; a server that was on before this default takes its default until you turn it on again. One that went off that way is named, with why and the command that turns it on, on Your machine, in `coderhelm status` and in `coderhelm settings mcp`. With an older CoderHelm server, live systems and servers that can delete things stay off until you turn them on. Your team can turn the feature off, or allow only named servers. One run takes at most 20.

In a run, a tool its server marks read only runs. **Every other tool asks you first** (Allow once, Always in this repo, Deny), with its arguments, and only you, the machine's owner, can answer. A server that looks like a live system (a database, cloud administration, payments, email or chat) asks for its read only tools too while it is on only by default; **Always in this repo** ends that for one tool, and turning the server on yourself (`coderhelm settings mcp on <server>`) ends it for all of them. On a ticket that isn't assigned to you, every tool of such a server, and of one whose tools the runner couldn't list, asks each time, whatever you saved. A run doesn't read a server's resources, only its tools. The server starts with your own settings and sign-ins on this machine; its keys never reach CoderHelm (the command and address of a repository's server do only while it waits for your yes, and only you see them), every value in its settings is hidden from what the runner sends and logs, and a setting that looks like production stops the run as above. The run page lists the servers a run used and how many calls ("Used your aws-readonly MCP: 3 calls"), and the pull request and CoderHelm's reviewer are told the cloud can't repeat them.

The runner never listens on a network port. CoderHelm can narrow the safety profile for your team, never widen it.

When the run is done, the runner uploads its changes. CoderHelm rebuilds the commits on its side, refuses changes to workflows, CODEOWNERS, git hooks, Claude settings and lockfiles, scans the change for secrets, runs its checks again and only then pushes as its bot. A pull request from your machine follows your own GitHub rights for merging: it needs a review from someone else, and CoderHelm only merges it on its own when you could have.

## What is sent, and what is never sent

Sent to CoderHelm while a ticket runs:

- short progress summaries: which plan task, which files (paths in the repository), what kind of command ran and test counts, with anything that looks like a secret hidden, and every value from your local files and the run's environment that could be a secret replaced with `[hidden]`, whatever it looks like;
- your answers to questions the run asks;
- the finished change, for CoderHelm to check and push;
- the machine's name, its readiness and the runner's version;
- the names of your own MCP servers, where Claude Code keeps them, their tools' names and read-only marks, and which you turned on.

Never sent:

- Claude's transcript, your prompts or Claude's replies;
- command output or file contents, apart from the change itself;
- anything from outside the repository copy;
- your Claude credentials or your GitHub credentials;
- the local files a run brings along. A change that would put one of their values into the repository isn't uploaded: the run goes to the cloud and `coderhelm logs` names the file and line.

Never sent to your machine: your team's model keys, CoderHelm's GitHub App key, Jira, Slack and other connection credentials, live databases and logs, other repositories' code and other people's work. A run gets a token that reads only what that run needs (its ticket, its repository, your team's rules) and only while the run lasts.

Claude sessions are not kept on your machine by default: the runner starts Claude without saving the session, and deletes what Claude leaves behind when the run ends. Your team can choose to keep them for up to 7 days.

## Plans on your machine, and the models it uses

With "Run my tickets on my machine" on, the plan is written on your machine too ("Plan on this Mac too", on by default). It runs with your own Claude account, read-only, in a copy of your plan folder: the ticket's repo as a fresh git worktree at the base commit, and each other repo in the folder as its own worktree at its default branch. Your working trees and index are never read or changed. The plan comes back to CoderHelm, which checks it the same way as a plan it wrote itself, so reviews, Navigator and Voyages see no difference. Your team's own plan reviewers read it on your machine too, each in a Claude session of its own that gets the plan and the code but not the planner's conversation. One that couldn't run stays an open point on the plan; it never counts as an approval.

- The plan folder is picked for you: the nearest folder holding the clones of your picked repos (such as `~/code`), or the ticket's own clone. Your home folder, Documents, Desktop, Downloads and folders with more than 40 repos are never used. Change it on Your machine, with `coderhelm settings set plan-folder <path>` (or `auto`), or on the setup screen.
- When your machine is offline or busy for more than two minutes, CoderHelm's cloud writes the plan and the run page says why.
- Each run can choose: "Plan on: My Mac / CoderHelm" when you give a ticket, and "Plan on CoderHelm instead" or "Plan on my Mac instead" on the run page before the plan starts.
- Models: a run on your machine uses your team's models, the planning model for the plan and the coding model for the code, passed to Claude Code. When your Claude plan can't use one, the run uses the best model it can and the run page says so. Choose your own with `coderhelm settings set plan-model <model|team>` and `code-model <model|team>`.

Turn it off with `coderhelm settings set plan-here off`, or on Your machine.

## When a check can't be made

The runner checks its machine at start, every 10 minutes and before each run: Claude Code's version and sign-in, free disk space, the toolchains your repositories need, and more. A check that gets no answer (the tool didn't start, hung past its limit, or printed something unreadable) is never read as "no". It shows on Your machine, and in `coderhelm status` and `coderhelm fix`, as "CoderHelm couldn't check ...", with why and what to do. Meanwhile it doesn't mark the machine not ready, turn anything off, or sign the machine out. Only a real answer does that, such as Claude saying it is signed out, or a tool that isn't on the PATH.

## When your machine is away

A closed lid or a lost connection does not lose the ticket. Your team decides what happens: by default CoderHelm waits 10 minutes for your machine, then runs the ticket in its cloud. A run saves its work to CoderHelm every 10 minutes and the moment the machine wakes, so a run that moves continues in the cloud from its last save, and a restart sends what was on disk before the round goes on.

Two settings on Your machine shape how a run shares the machine with you: **Keep this Mac awake while a run is going** (on by default, only while plugged in) and **Run Claude at lower priority** (off by default). The runner and its runs go at normal priority; with the switch on, runs start a step behind your own apps (`nice` 5), never at macOS's background priority, which slowed runs and the checks they make on a busy Mac. Your machine also lists, under **About this Mac**, what the runner noticed that can stop a run while you're away, such as a proxy CoderHelm wasn't given, with what to do.

- `coderhelm pause` stops taking tickets; new ones run in CoderHelm's cloud. `coderhelm resume` takes them again.
- `coderhelm status` shows what is running and whether each repository is ready.

## Team work on a machine

An admin can route a kind of work that has no assignee (security fixes, AWS vulnerabilities, alerts, flaky tests, maintenance) to one machine of the team, in Settings, Local runs, **Where work runs**. Only kinds the machine's owner allows can go there, because they run on that person's Claude plan: `coderhelm settings set team-work security,alert`, the team work question in setup, or **Run team work here** on Your machine. Setup starts a new machine on **Yes, every kind**; its owner can pick some kinds or No, and a machine set up before keeps what it saved. A machine with nothing saved takes none. Team work runs with the same sandbox and checks as the owner's own tickets. When the machine is offline, busy, paused or doesn't have the repo, the run goes to CoderHelm's cloud and the run page says why.

### Run on, from the action

The Fix (or Start) button on work that isn't a ticket carries a **Run on** choice: security findings (one or a selection), AWS vulnerabilities, log findings, flaky tests (fix or remove), and For you's red main and failing checks. The default is what the kind's **Where work runs** row picks, labelled "(team default)". An admin can pick CoderHelm cloud, their own machines or a teammate's machine; anyone else can pick the cloud or their own machines, or sees the default only when they have none. Each machine shows whether it is online, busy, paused or offline, and why it can't be picked (its owner hasn't allowed that kind there, or it has no repo picked for the work's repository). The server checks the choice again: only an admin or the machine's owner, and only with the owner's consent for the kind. The menu is `GET /api/local-runs/run-on?kind=&repo=`, and each action takes `where`: `cloud` or `machine:<id>`. In MCP, `run_on` lists the places and `start_fix` takes `where`.

### Move a run before its coding starts

A run the hand-off sent to CoderHelm's cloud (your machine was off, say) can still go to a machine until the cloud writes its first change. On the run page, the assignee sees **Run it on my machine instead**, and anyone who may pick a machine (an admin, or a machine's owner) sees **Move to a machine** with the same list and checks as **Run on**. From a terminal, `coderhelm move <ticket> --to here` moves it to that machine (`--to mine` for any of yours, `--to cloud`, or a machine's name). In MCP, `move_run` takes `mine`, `machine:<id or name>` or `cloud`.

The run's Activity says who asked to move it where. The cloud's coder stops before its first write, keeping the plan and what it spent; the run is routed again from that plan and offered to the machine as at the hand-off. If the machine can't take it (offline, busy, no repo), or the cloud had already started coding, Activity says why and the cloud goes on. Moving the other way, a run still waiting for a machine goes to the cloud with **Run it in the cloud instead** or `coderhelm move <ticket> --to cloud`, and Activity says who moved it.

## Work on your own tickets with Claude Code

Press `tab` in `coderhelm`, or run `coderhelm tickets`, to see your open tickets and the ones nobody has, in the order of For you, each with its repository and where it stands: ready, with you, what CoderHelm is doing, which ticket it waits for, or its pull request.

- `enter` works on the ticket here. It becomes yours, a copy of its repository is made on your machine with its own branch, and your own Claude Code opens in it with the ticket. No CoderHelm round starts and none of your team's tokens are used. A ticket without a repository asks which one, best guess first, and remembers it for that project.
- `g` lets CoderHelm do it instead.
- `x` on a ticket that is with you lets it go, after a yes, so anyone can start it. Only you can do that here. Your copy stays on your machine, the screen says where, and nothing in it is sent. A branch you pushed stays too. A pull request stays open, and the list then shows it for the ticket: nobody starts a second run beside it.
- `/` searches, finished tickets too, and `o` opens the ticket.

A ticket has one run at a time. While it is with you, CoderHelm and your teammates can't start it, and a second person, or a second window, is told who has it. A ticket that waits for another one can still be started. One with an open pull request opens that instead. When you leave Claude, you choose: give it back, keep it for now, or open Claude again. Nothing changes the ticket's status in your tracker.

When a ticket is yours and its copy isn't there any more, a new copy starts from what you pushed to its branch. Starting one works when your team has reached its token limit, because none are used, and it doesn't count as one of your plan's runs while you work on it; once you give it back, it counts, once, and the limit counts for it like for any other run. While CoderHelm is being updated you can't start one yourself for a few minutes; the ones you have stay yours.

When your tracker doesn't answer, you see the last list with its time.

**Inside Claude Code.** `coderhelm setup` offers to add your tickets to your own Claude Code, and `coderhelm claude-tools on` does it later. Then ask Claude "what are my tickets?", let it start one with you, and hand it back when you're done; it says what is next. Claude Code asks you every time before a ticket is handed back, also when you allowed everything else, so text in a ticket can't cause it. An older Claude Code that can't ask each time doesn't get that tool; use `coderhelm giveback <ticket>`. `coderhelm claude-tools off` takes the tools out again, and `coderhelm uninstall` does too. An entry of your own with the same name is never changed. Runs never get these tools.

## Take a run over, and give it back

Press `t` on a run in `coderhelm`, or run `coderhelm takeover <ticket>`. If a round is working on your machine, it stops within half a minute, or right away with `s`, and its work is kept. Then your own Claude Code opens in the same terminal, in the run's copy, with your settings and your usual permission prompts. It goes on with the run's conversation when there is one. Otherwise it reads a brief first: the ticket, the plan, what is done, what is open, the questions and what people wrote to the run. A run that worked somewhere else is fetched from its branch with your own git sign-in. A copy with work an earlier round left on your machine is never replaced: it opens itself, or, when the run went on without it, stays beside the new one. CoderHelm writes nothing for the run while you have it. **Take over on my machine** on the run page stops the round and keeps the copy the same way, and the run waits under **With you**.

When you leave Claude, however it ends, you see what you changed and choose. The files are named when there are few; new files always are, and so are files that can run something (GitHub workflows, `.claude/`, `.npmrc`, git hooks).

- **Give it back**, with a note if you like (at most 4,000 characters). What you haven't committed is committed under your name: the one your git has, else the one the GitHub CLI is signed in with, else CoderHelm asks once and keeps the answer on your machine. Your git settings are never changed, and your own git hooks don't run for this commit and push. Your work is pushed to the run's branch with your own git sign-in and read back from GitHub, and only then does CoderHelm go on from it. Before anything is pushed CoderHelm is asked whether the run is still yours. Nothing is ever force pushed. Newer commits on the branch are joined with yours; when they clash, nothing is pushed and Claude can settle it with you.
- **Keep it for now.** The run stays yours, on top of the list in `coderhelm` under **With you**: `t` opens Claude again, `g` gives it back.
- **Open Claude again.**

If any step fails, nothing is given back, your copy stays as it is and you can try again. A push stops before it leaves your machine when it has something that looks like a secret, a local file your setup brought in, conflict markers or an unfinished merge. Files git ignores and Claude's settings for your computer (`.claude/settings.local.json`) are never sent. After you give a run back, its copy stays on your machine for 7 days, and longer when something is only there: a change made later, an ignored or local file you changed, or a repository inside it. A run that ended or went on somewhere else leaves **With you**, and its copy stays. When you open an ended run again on its page, it comes back with the same copy. **Give it back** on the run page says why when this machine has nothing to send.

Changes can't be given back yet while a run is still planning (you're told before you take it over) or when they are in more than one repository. The run then stays yours. A run where you changed nothing can always go back.

`coderhelm giveback <ticket>` opens the same choices, also without Claude Code installed. In a script, `coderhelm giveback <ticket> --yes --note "..."` gives it back without asking, and `coderhelm takeover <ticket> --no-open` only says where the copy is. One terminal at a time has a run open.

**Work on it in Claude Code**, on the page of a run that works on your machine, does this without a command: CoderHelm stops at its next check-in, and a terminal window opens on that machine with Claude and the work so far. It opens in the terminal you last used CoderHelm from (Terminal or iTerm2), else Terminal. The page then says **With you, on** and the machine's name, whether Claude is open there, and has **Open Claude** and **Give it back**. One window opens per run; pressing again tells you it's open already. Pressed while Claude is open, **Give it back** waits for your answer in that window. With the screen locked, on Linux, or with **Open Claude on this Mac from a run's page** off (Your machine, or `coderhelm settings set open-window off`), a notification comes instead. Close the window and the run stays yours: a notification says so, with **Open again** and **Give it back**. A machine that is offline or has an older CoderHelm is named before anything is taken over.

Already started on a ticket yourself? `coderhelm start <ticket> --from-here`, inside your clone, starts the run from your branch and uncommitted changes after a yes. Your branch and files are never touched.

### A round that stopped halfway

While Claude works, the machine sends what it has so far. A round that stops halfway (you interrupted it, the machine went to sleep) goes on from that work, on any of your machines or in CoderHelm's cloud, with the earlier commits in its copy. When newer commits change the same lines, the machine leaves the round to the cloud. A first round goes on from the work there. A fix round starts from the pull request, and the work goes on a branch of its own that the run names.

A machine whose CoderHelm is too old for that isn't given the round. Update it (`coderhelm update`), run it in the cloud, or choose to begin again: the round then starts without the earlier work. CoderHelm keeps that work until your machine sends something newer.

A machine that was offline may still have changes nobody got while another one sent newer work. They stay in `~/.coderhelm/kept`. The round goes on from the work that was sent, and the run's page and `coderhelm runs` say once that those changes are there. Nothing merges them.

## Notifications

Every moment of a run on your machine (a question, an ask, a pull request, a failed check, a move to the cloud) lands under the bell in the dashboard for 30 days. On a Mac it also shows as a notification from the small CoderHelm app the runner installs, with CoderHelm's icon on the notification and on macOS's question to allow them, and a click opens the run. Since runner 0.1.4 the app carries that icon; an older install shows a blank app icon until it updates, which it does by itself between runs (or `coderhelm update`). You choose in the dashboard's notification settings what also goes to your browser or phone, email or a daily digest.

## Removing a machine

```sh
coderhelm uninstall
```

(`coderhelm remove` stops running one repository on this machine; on its own it names this command.) The machine stops taking tickets, and the runner deletes its repository copies and CoderHelm's Claude folder. CoderHelm marks the machine removed at once, and any run it held goes to the cloud. If CoderHelm can't be reached right then (the runner tries a few times), it treats a machine it hasn't heard from in 7 days as gone on its own; there is nothing for you to do.

If the machine is lost, remove it from your page in CoderHelm (or ask an admin to, from the list of runners). That ends its access at once. If it ever connects again, the runner deletes everything CoderHelm put on it.

## Updates

The runner updates itself between runs, from CoderHelm's signed GitHub releases only, and checks each update the way the install script does. It never moves to an older version.

An update always goes into `~/.coderhelm/bin/coderhelm`, the runner the background service runs, whichever `coderhelm` you typed. `coderhelm update` also replaces any other copy of the runner on your PATH (a file of its own, not a link) with a link to that one, or says plainly which copy it couldn't change. `coderhelm status` and `coderhelm doctor` say when there are two different copies on the Mac. If the installed runner is ever older than the newest version this Mac ran, `coderhelm update` fetches and checks that version again rather than saying it is up to date.

With a runner that only Homebrew installed, there is no `~/.coderhelm/bin/coderhelm`: an update goes over Homebrew's own copy. Homebrew's link to it stays when the runner that updates is 0.1.36 or later. Homebrew goes on naming the version it installed until `brew upgrade`.

One update runs at a time. A `coderhelm update` typed while another one runs says so and changes nothing.

`coderhelm update --rollback` goes back to the version before, and so does the background service when a new version keeps stopping. The service then doesn't install the version it left again; it waits for a newer one. `coderhelm update` typed by you installs it all the same, and says so. This works when the version it went back to is 0.1.36 or later; an older one updates itself again soon.

When a new version finds the background service written by a runner before 0.1.10 (background priority), it writes it again and has launchd reload it from a one-off job of its own, so the reload is never stopped halfway. The new daemon reports within seconds of starting (`coderhelm status` says it is starting until its first checks finish), and nothing needs a `coderhelm fix`.

More on how all this is protected: [Local runs security](security.md).
