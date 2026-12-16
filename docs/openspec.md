# The plan as an OpenSpec change

When a team turns on `commit_openspec` (Settings, Workflow: "Add the plan to
the pull request"; off by default), the run commits its plan to the pull
request's branch. `common::openspec_change` decides the layout; the worker's
build step writes it with one commit.

## Layout

```
openspec/changes/<change-id>/
  .openspec.yaml    schema: spec-driven, skip_specs: true
  proposal.md       ## Why, ## What Changes
  design.md
  tasks.md          - [ ] <path>: [<action>] <what>
  acceptance.md     the plan's Given/When/Then scenarios
```

`<change-id>` is the ticket id lowercased in OpenSpec's kebab grammar (lowercase letters and digits, single hyphens).
Empty parts are left out; a plan with no parts writes nothing.

## Why this shape

OpenSpec keeps the agreed behavior in `openspec/specs/<capability>/spec.md`
and each proposed change in `openspec/changes/<id>/`. `openspec validate`
reads every folder under `openspec/specs/` as a capability that must have
`## Purpose` and `## Requirements`, so the plan's old home,
`openspec/specs/<ticket>/`, failed it in every repository that uses OpenSpec,
and `openspec archive` never saw the plan as a change.

The planner's acceptance criteria are scenarios, not requirement deltas
against a capability the team named, so the change sets `skip_specs: true`
and keeps them in `acceptance.md` (a file at the change's root, which OpenSpec
does not read as a delta). `openspec validate --strict` passes, and
`openspec archive` moves the folder to `changes/archive/` without touching the
team's specs.

A planner proposal without `## Why` becomes the Why (its own headings moved
below level two) and the task lines become What Changes, so `openspec
archive` has no proposal warning.

## Older branches

Branches opened before keep `openspec/specs/<ticket>/`. `is_plan_file` knows
both places, so the run's work never counts the plan files. The security
runs' full detail stays at `openspec/specs/<ticket>/security-detail.md`: a
folder there without `spec.md` is not a capability to OpenSpec.

## Checking it

`cargo test -p common openspec_change` checks the rules. With the CLI at hand
it also runs the real `openspec validate --all --strict` on the folder:

```
npm install @fission-ai/openspec
OPENSPEC_BIN=$PWD/node_modules/.bin/openspec cargo test -p common openspec_change
```
