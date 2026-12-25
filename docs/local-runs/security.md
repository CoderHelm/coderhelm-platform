---
title: Local runs security
description: What could go wrong when CoderHelm runs a ticket on a person's machine, and what the runner and CoderHelm do about each.
order: 2
---

A local run is an agent working unattended on a person's machine, steered by text other people can write: tickets, pull request comments, repository files. This page says what that could be used for, what CoderHelm and the runner do about it, and what is left.

## The install and updates

**The risk.** The runner is installed on many machines and updates itself. Whoever can replace it can run code on all of them.

**What CoderHelm does.**

- The runner comes only from GitHub releases of `CoderHelm/coderhelm-platform` (tags `runner-vX.Y.Z`), over HTTPS. The install script, the Homebrew formula and the runner's updater never take a binary from a CoderHelm install, hosted or your own, so neither a compromised install nor an install's admin can push a program to your machine.
- A release tag must be an annotated tag on a commit on `main`, signed by a maintainer key pinned in `selfhost/maintainers.json`; the release workflow refuses anything else.
- Each release's `SHA256SUMS` carries a keyless Sigstore signature. Before installing, the script checks with cosign that the signing certificate names exactly `https://github.com/CoderHelm/coderhelm-platform/.github/workflows/runner-release.yml@refs/tags/runner-vX.Y.Z`, was issued by `https://token.actions.githubusercontent.com`, names the commit the tag points to, and is in the Rekor transparency log. These are the rules the self host installer applies to its own releases ([How updates are kept safe](../self-host/updates-security.md)), for the runner's workflow.
- The archive must match its line in that signed `SHA256SUMS`, and the binary must report the version it was released as.
- There is no switch that skips these checks. Without cosign, the script stops and installs nothing.
- The runner is never replaced by an older version. Updates apply only between runs, and the previous binary is kept for one rollback.
- On macOS, the runner is signed with CoderHelm's Developer ID and notarized by Apple.

**What is left.** A compromise of the release workflow itself, the same risk the self host product carries, with the same protections.

### Check a release yourself

```sh
T=runner-v1.4.0
R=CoderHelm/coderhelm-platform
gh release download "$T" -R "$R" -p SHA256SUMS -p SHA256SUMS.sigstore.json -p 'coderhelm-macos-arm64.tar.gz'
C=$(gh api "repos/$R/git/ref/tags/$T" --jq .object.sha)
C=$(gh api "repos/$R/git/tags/$C" --jq .object.sha)
cosign verify-blob --bundle SHA256SUMS.sigstore.json \
  --certificate-identity "https://github.com/$R/.github/workflows/runner-release.yml@refs/tags/$T" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com \
  --certificate-github-workflow-repository "$R" \
  --certificate-github-workflow-ref "refs/tags/$T" \
  --certificate-github-workflow-sha "$C" \
  SHA256SUMS
shasum -a 256 -c SHA256SUMS --ignore-missing
```

## Text that tries to steer the agent

**The risk.** A ticket, a review comment, a CI log or a file in the repository tells the agent to read secrets and send them somewhere, or to change something it shouldn't.

**What CoderHelm does.**

- The runner starts Claude Code in its own settings folder, with only the user settings source (`--setting-sources user`, `--strict-mcp-config`). Project hooks, project settings and the person's own plugins never load. (The skills and helper agents of plugins the person turned on are copied in as text, like their own, after the same checks.) The MCP servers it gets are CoderHelm's and, when the person and the team allow them, the person's own (below), written by the runner into the run's own files. When a connector of the person's Claude account is on, the round goes without `--strict-mcp-config` (it would keep connectors out too) and denies by name, in the round's settings, every connector that is off and every server or plugin the runs' own folder holds; the repository's `.mcp.json` still never loads.
- The safety profile ships inside the signed runner: an allowlist of the repository's own scripts and its languages' common commands, with every other command asked of the person (below), a hard deny list (`git push`, `gh`, `curl`, `wget`, publishing packages and more), no reads of credential paths or `.env` files, writes only inside the repository copy, and Claude Code's sandbox with a network allowlist and no unsandboxed commands. The server can narrow the profile, never widen it, and it never widens for a fix round.
- The plan comes from CoderHelm's planner. Ticket text, review comments and CI logs reach the agent fenced as content, after a plain statement of what they are, and CI logs are scrubbed and capped.
- Fix rounds steered by comments go to a person's machine only when the commenter has write access or is a linked team member.
- What the allowlist doesn't settle is asked of the run's own person, and only of them: **Allow once**, **Always in this repo** or **Deny**, on the run page, in a notification or with `coderhelm asks`. The hard deny list, reads of credentials and of anything outside the run's copy, and commands that carry a secret are refused before anything is asked, so nobody can approve them, from the machine or anywhere else. **Always** is saved for any command that isn't on the hard deny list; when the team's policy lists the commands people may allow, that list only narrows it, and anything off the list is allowed once with a note that says what the team allows. A host that looks like production is never allowed for good. With no answer in 10 minutes the run denies and goes on. A team changes what runs are allowed through its policy, which is versioned and audited.

**What is left.** Data can still leave through hosts the profile allows, such as a package registry, and a teammate can still write a harmful comment, the same power they have over CoderHelm's cloud runs. The upload checks and human review apply either way.

## A window opened from the run page

**The risk.** A button on a web page opens a terminal on a person's Mac. Somebody else could try to open one there, or to have it run something.

**What CoderHelm does.**

- Only the person whose machine has the run can press it. The server compares the machine's own person with the signed-in one before it takes anything over; an admin, the ticket's assignee on somebody else's machine and an API key are refused. Presses are limited to 10 a minute, and each is in the audit log.
- The message to the machine names the run and nothing else. The runner looks the run up in its own record of copies, and opens it only when the copy is there and was taken over by the person the machine is connected as.
- The window runs one fixed file that starts CoderHelm. No run id, ticket, title or text from the server is in that file or in a command line. Which run it is waits in a private folder that CoderHelm reads once it runs.
- The terminal is one of a fixed list. Opening uses macOS `open`, which needs no permission to control other apps.
- Nothing opens over a locked screen, while somebody else is at the Mac, when the lock can't be read, or for a press older than 3 minutes. A notification comes instead.
- A notification's buttons leave a note in CoderHelm's folder, and the runner checks the run again before it does anything. macOS asks for an unlocked Mac first.

**What is left.** Somebody with the person's own signed-in session can take over that person's runs, make a Claude window open on that person's unlocked Mac, and give a run back. They can't type into the window, choose what it runs, or reach another person's machine.

## The person's own MCP servers

**The risk.** A person's MCP server holds their own access: a cloud account, a database, a mailbox. An injected instruction could try to make the unattended agent use it to change a live system or to read something out.

**What CoderHelm does.**

- The runner reads the servers where Claude Code keeps them and reports only names, scopes, transports and tools' annotations. While a repository's server waits for its person's yes, it also reports what the server would start: the command and arguments or the address, the names of variables and headers, and the repository files it names. Never a variable's or a header's value; what looks like a secret is hidden and marked. Only the machine's own person can read it, signed in as themselves: not an admin, a support view or an API key. It goes when they approve the server, when it leaves the config and when the machine is removed. A server's command, arguments, address, headers and environment stay on the machine; the run's MCP file that holds them is written by the runner, private to it and denied to Claude's file tools.
- Every server the person set up themselves is on by default. Servers whose settings look like production, project servers the person hasn't approved in Claude Code, and connectors not connected on claude.ai are off until the person turns them on, and a server named like CoderHelm's own is never used. The person turns any server on or off per machine; the team can turn the feature off or allow only named servers, and the runner checks both again at every run.
- A yes to a repository's server is for the server as it is then: its config and the repository files its command names. When either changes, runs leave it out and say so until the person approves it again (on Your machine, which shows what changed, or with `coderhelm settings mcp on <server>` on that machine, which shows each version in their clones before it asks). A server approved in Claude Code is taken over once, from the person's own clone, when it is as the default branch has it. It is a yes for that repository alone: the same name in another repository needs its own, and a name turned on without a repository covers only the person's own server. One given on Your machine holds for the server as that machine's listing had it. Only the person's own files say yes: `~/.claude.json`, their user settings, or a `.claude/settings.local.json` git doesn't track and no commit had. The repository's settings can only turn a server off. A record that doesn't read counts as no.
- In a run, only tools their server marks read only (`readOnlyHint`, and not `destructiveHint`) are allowed. Every other tool of a person's server goes to the person as an ask, with its arguments: **Allow once**, **Always in this repo** or **Deny**, the same flow as commands. Only the machine's owner can answer. Names that could be read two ways always ask.
- A server that looks like a live system (a database, cloud administration, payments, email or chat) asks for its read only tools too while it is on only by default, until the person says **Always in this repo** for that tool or turns the server on. On a ticket whose assignee isn't the machine's owner, every tool of such a server asks, whatever was saved, and so does every tool of a server whose tools the runner couldn't list.
- A run uses a server's tools, never its resources, and never signs in to a server itself. A call whose arguments look like they carry a secret is refused without asking. The deny list, `disableAllHooks` and the sandbox are unchanged.
- Every value in a server's settings is held as a secret for the round: hidden by value from progress, asks, logs and uploads, and a change that would carry one isn't uploaded. The production check reads the same settings, and a production-looking one stops the round before it starts (`R-PRODUCTION-ENV`), unless the person marked it safe with `coderhelm safe`.
- The run page names each server a run used and its calls, and the pull request and the reviewer are told the cloud can't repeat them.
- A connector of the person's Claude account (claude.ai) is on by default once it is connected there, because none of its tools runs without the person: the runner can't see a connector's tool annotations, so no connector tool is allowed by rule, and every call is an ask (until the person says **Always in this repo** for that one tool). Claude Code reaches connectors through Anthropic with the account's own sign-in; the runner sees only their names. The team's switch and list cover connectors too (a list names one as `claude_ai_<name>`), and plan rounds never get them.

**What is left.** An MCP server runs outside Claude Code's sandbox, with the person's credentials, as it does in their own sessions. A server whose author marks a writing tool read only can be called without an ask; the defaults, the person's switch and the team's list limit which servers that can happen with. What a read tool returns reaches the agent, as anything the person's own Claude would read.

## The change a run uploads

**The risk.** On a laptop, the agent writes with Claude Code's tools, not CoderHelm's, so CoderHelm's write guards haven't run. A patch could add a workflow that leaks secrets, edit CODEOWNERS, swap a lockfile entry, add a git hook or Claude settings that run on the next developer's machine, empty the test command, or forge authors.

**What CoderHelm does,** on the server, before anything is pushed:

- It reads the upload as a change against the base it offered and writes its own commits. The machine's commit objects, authors, signatures and dates are thrown away.
- It refuses changes to `.github/workflows`, `.github/actions`, CODEOWNERS, `.gitmodules`, git hook folders, `.claude`, `.mcp.json`, `.envrc`, `.npmrc` and other CI providers' configs, naming the path. A team can unlock a path per repository; a pull request that uses it is never merged by CoderHelm on its own.
- It refuses lockfiles as written and regenerates them itself when a manifest changed.
- It refuses symlinks, files over 1 MB, binaries and new executables the plan didn't name.
- It scans the change for secrets, and names the file and line of a hit, never the value.
- It flags changes to the test command, skipped or removed tests, and lowered coverage thresholds; a flagged pull request is never merged on its own.
- The change must match the hash of the run's last progress post and the base it was offered.
- Then CoderHelm's usual push checks and its own test run, in a sandbox that can't reach GitHub or CoderHelm's data.

**Local files and production settings.** A run can bring gitignored files from the person's clone (such as `.env.local`) into its copy for the app's own commands. Claude can't read them, they are never uploaded, and every value in them, and in the run's environment, that could be a secret is replaced with `[hidden]` in everything the machine sends. A change that would put one of those values into the repository isn't uploaded at all; the run goes to the cloud. Before anything runs, the runner reads those settings and sends the run to the cloud if one looks like production; the person can mark a setting safe for a repository with `coderhelm safe`. A run that its person takes over is different: they work in their own Claude Code, with their own settings and permissions, and give it back by pushing to the run's branch with their own git sign-in. CoderHelm lends no token for that push, so it can go only where the person may push. Before it, the runner checks every commit they add for secrets and for the local files their setup brought in, and stops if it finds one. CoderHelm goes on only after it has read the branch on GitHub itself. The brief Claude reads is written on the machine, stays there, and marks what other people wrote as information, not instructions.

**What is left.** A harmful change inside ordinary source files. That is what the reviewer, CI and human review are for, as with any pull request.

## Reaching further than the person can

**The risk.** CoderHelm's bot can push where the person can't. A local run could turn a person with read access into the author of a merged change.

**What CoderHelm does.**

- A machine can only be connected by a person with a linked GitHub login.
- A run is offered only on a repository the person can read on GitHub, checked when the run is claimed and again at upload.
- A pull request from a local run follows the person's own rights for merging: CoderHelm merges it on its own only if the person has write access at merge time and someone else approved it, and branch protection and CODEOWNERS apply as they would to the person's own pull request.
- The repository copy is cloned with a token that can read that one repository and nothing else, given to the runner's own git, never to Claude, and revoked when the round ends. CoderHelm's GitHub App key and write tokens never reach a machine.

## Tokens and what a run can read

- The runner connects with a device consent in the browser: the page shows the machine's name, the OS user and a 4 digit code that must match the terminal. The runner never listens on a network port.
- Its refresh token lives in the OS keychain and lasts 7 days from its last use. It is replaced on every use, and programs on one machine take turns to use it. A replaced token gives nothing: in the first minute it is refused, because two commands may have refreshed at once, and after that it removes the machine, because it can only be a copy. Each token carries a signature for its machine: one CoderHelm never gave to that machine is refused, at most 20 times an hour, and never removes it. One exception keeps a machine whose connection dropped: if no call was ever made with the newer token, its answer was lost, so the machine gets another, once, and the lost one stops working. That is a line in the audit log, and the person is told in the dashboard and on their machines. If it was a copy that asked, the machine's own next refresh removes the machine, and the copy's access with it.
- When CoderHelm removes a machine by itself for this, the machine says so, in one notification and in `coderhelm status`, with how to connect it again.
- Each run gets its own token, bound to the run, round, repository and machine, ending with the run's lease (at most 3 minutes after the last heartbeat). It reads only that run's ticket, repository, team rules and the knowledge bases the team allows, always intersected with the person's live access, so a person who loses access mid run loses it mid run.
- The run token never enters Claude's environment or any file Claude can read. Claude reaches CoderHelm through a small MCP process that talks to the runner over a private socket the sandbox can't open; the runner makes the calls itself.
- The team's data reaches a run only as tools CoderHelm runs, by the same names a cloud run's agents use, and only once an admin opens it to local runs. **Team data sources in local runs** gives databases and warehouses (`db_query`), logs (`logs_search`), REST and GraphQL APIs (`api_get`, `live_lookup`), search clusters (`search_read`), and New Relic and Confluence reads, to people whose role may use the team's data sources. **Infra tools in local runs** gives the infra inventory and findings and the reads of the team's connected AWS accounts: the role check (`aws_identity`), CloudWatch metrics, Airflow on MWAA, AWS WAF requests, bucket and key settings, and what the team granted on the AWS data source's access page (`aws_resources`, `aws_security_findings`, `aws_costs`). A read AWS refuses is recorded as what the run needs; when the work depends on it, the run asks for it as a cloud run does, in one plain question with a grant button on the run page, waits, and goes on by itself once the access is granted. Every AWS read is a line on the run's Activity tab. Each is offered only for what the team connected for the run's repository, and checked again on every call against the team's switches and the person's access; a call that's no longer allowed is refused with the reason. CoderHelm opens the key or takes on the team's AWS role itself, with the run's limits, and the machine gets only the answer, marked as data. Every call is a line in the team's audit log (the tool and a hash of its input, never the query text) and a lookup kept with the run, as a cloud run's are. Writes, such as appending to a Confluence page, stay with cloud runs.
- Never sent to a machine: the team's model keys, connection credentials, live databases and logs, AWS roles, other repositories' code, other teams' data.

## The machine itself

- **Shared machines.** The runner refuses to run as root, keeps everything under `~/.coderhelm` with mode 0700, and runs one runner per OS user. Other admins of the machine can still read what is there: the OS user is the boundary.
- **Disk encryption.** By default a team requires FileVault on macOS or an encrypted root on Linux, and the runner isn't ready without it.
- **Sessions.** Claude sessions are not kept by default (`--no-session-persistence`), and the runner deletes Claude's file history and shell snapshots after each run. A team can keep sessions for 1 to 7 days.
- **Logs.** The runner logs codes, ids, counts and durations, never code, commands or tokens. Claude's output is read in memory and never written to disk. Offline progress is encrypted with a key in the OS keychain and deleted once CoderHelm has it. Logs rotate after 7 days or 10 MB.
- **Git.** Every git command the runner runs ignores the person's git configuration and the repository's hooks, filters, fsmonitor and submodules.
- **Notifications** show only the ticket key and a fixed phrase, and follow the OS's setting for hiding previews.
- **Your Claude data.** With a personal Claude plan, turn off Help improve Claude; with it on, Anthropic may keep what runs send for five years. Teams can limit local runs to Team or Enterprise seats, API keys or cloud provider accounts per repository.

## A lost laptop, or someone who leaves

- **Remove this machine,** on the person's page or the admin's list of runners, ends its grant and every run token at once. Any run in progress moves to CoderHelm's cloud.
- When a person is removed from the team, or loses access through single sign on, their machines' grants end, the runner stops Claude within 30 seconds, uploads from them are refused, and their runs move to the cloud.
- On its next contact, a removed machine deletes its repository copies, worktrees, buffers and CoderHelm's Claude folder.
- When another person, team or server is connected with `coderhelm setup`, the runner first deletes the same things and its record of approvals. Setup stops if any of it can't be deleted, and before deleting anything when somebody else took a run over there: it names the copies, and only a person deletes them. For the same person, work a run hadn't sent is saved first as patches in `~/.coderhelm/kept`, which runs can't read.
- A machine that never connects again keeps what it had, encrypted at rest, like any developer's own clones. Admins see machines that haven't checked in since their person was removed.

## A compromised CoderHelm server

The runner only does fixed kinds of work, in a CoderHelm copy of a repository the person allowed. It never runs commands the server sends. The safety profile and the hard deny list ship in the signed runner, and the server can narrow them but not widen them. The server can't push a runner binary and can't approve a denied action. It can still send a harmful plan as text, which the protections above treat like any ticket.

## Not in version 1

- Keeping App map or code map data on disk.
- Product telemetry from the runner; CoderHelm gets only what it needs to run tickets.
- Running Claude Code inside a container.
