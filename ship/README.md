# ship

Carries a change through the whole pull-request lifecycle, from any checkout: build, prove,
describe, review, merge gate, approval under the owner's existing standing authorization,
landing, and release check. It works in Claude Code, Codex, and pi.

[![skills.sh](https://skills.sh/b/Parcha-ai/parcha-skills)](https://skills.sh/Parcha-ai/parcha-skills/ship)

Three jobs:

- **Continue by default.** Once a session opens a PR, or pushes to one it is working on, the
  lifecycle is the next step. Stage boundaries (PR opened, CI green, threads at zero, merge
  gate posted) are not stopping points.
- **Route.** When the repository keeps its own `ship` or `ship-pr` skill under `.agents` or
  `.claude`, this skill reads and follows it, so the repository's stages, helpers, and approval
  rules apply. It checks `ship` first, because where both exist `ship` calls `ship-pr` as one
  gate. A user-level install also makes `/ship` resolve in a repository whose own skill is
  named `ship-pr`.
- **Fall back.** With no repository skill, it runs a generic lifecycle from the shared skills:
  `precap`, `tdd`, `blast-radius`, `autoqa`, `unslop`, `review-loop`, and `verify-release`.

It grants no permission. At the merge gate it applies whatever standing authorization the
machine already has (a repository approve mode or an installed owner-approval skill) and takes
the stricter result when both apply. When nothing covers the PR, it stops at `merge-ready`
and hands the owner the PR URL and gated head.

## Install

Install it at user level so sessions in every checkout can load it. Install the shared skills
its generic lifecycle calls at the same level. A repository with its own `ship` or `ship-pr`
skill needs only `ship`, but the generic lifecycle needs the rest.

skills.sh, `ship` and its prerequisites:

```bash
for skill in ship precap tdd blast-radius autoqa unslop review-loop verify-release; do
  npx skills add Parcha-ai/parcha-skills --skill "$skill" --global
done
```

`ship` alone:

```bash
npx skills add Parcha-ai/parcha-skills --skill ship --global
```

Claude Code:

```bash
claude plugin marketplace add Parcha-ai/parcha-skills
for skill in ship precap tdd blast-radius autoqa unslop review-loop verify-release; do
  claude plugin install "$skill@unc-skills"
done
```

Codex:

```bash
codex plugin marketplace add Parcha-ai/parcha-skills
for skill in ship precap tdd blast-radius autoqa unslop review-loop verify-release; do
  codex plugin add "$skill@unc-skills"
done
```

When a prerequisite is missing, `ship` names its install command in the report and does that
stage with the repository's own tools instead of skipping it.

In pi, invoke it with `/skill:ship`.

## Use

```text
/ship                          ship the current branch or its open PR
/ship <PR number or URL>       take an existing PR to the merge gate and through approval
/ship <PR> --to review         stop once the PR is open for review
/ship <PR> --prepare-only      stop at the merge gate; no approval or landing
```

In Codex, use `$ship`. A repository skill may accept more arguments; they pass through
unchanged.
