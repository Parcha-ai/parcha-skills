---
name: ship
description: "Carry a change through the whole pull-request lifecycle: build, prove, describe, review, merge gate, approval under the owner's existing standing authorization, landing, and release check. Use for /ship, 'ship it', 'ship this PR', or 'get this merged', and as the default next step whenever this session opens a pull request or pushes to one it is working on: keep going to the merge gate and approval without waiting for another prompt. Defers to the repository's own ship or ship-pr skill when one exists. Review-only, status, and planning requests stay read-only."
---

# Ship

One lifecycle for every repository: build, prove, describe, review, merge gate, approve, land,
verify. This skill is the user-level entry point, so it works in any checkout. When the
repository keeps its own lifecycle skill, that skill owns the details and this one routes to
it. When it has none, run the generic lifecycle below, built from the shared skills.

## Continue by default

Opening a pull request does not end the task. Once this session has opened a PR, or pushed to
one it is working on, the lifecycle is the next step, whether or not anyone typed `/ship`.
These are not stopping points: the PR opened, CI went green, review threads reached zero, the
merge gate was posted. Continue to the target without a new prompt.

Stop and report only when one of these holds:

- The user asked for less: review only, status, planning, `--to review`, `--prepare-only`,
  "don't merge", or the same intent in other words. Keep that restriction through resumes and
  delegation until the user changes it.
- A decision only the user can make is open. Ask one question that names it.
- A stage is blocked. After three attempts at one external cause, each with a changed method,
  report the blocker and the next action, and continue any work it does not block.
- Approval is not covered by an existing standing authorization (see below).

An unattended run, with nobody to answer, reports the action it would ask about and stops
there.

## Route to the repository's lifecycle

At entry and on resume, from the repository root (`git rev-parse --show-toplevel`), check these
paths in order and use the first that exists:

| Order | Folder | Path |
|---|---|---|
| 1 | `.agents` | `skills/ship/SKILL.md` |
| 2 | `.claude` | `skills/ship/SKILL.md` |
| 3 | `.agents` | `skills/ship-pr/SKILL.md` |
| 4 | `.claude` | `skills/ship-pr/SKILL.md` |

A repository's `ship` comes first because, where both exist, `ship` runs the whole lifecycle
and calls `ship-pr` as one gate inside it. Skip a path whose real path is this skill's own
file, as it is when the repository root is the home directory. Then:

1. Read it and follow it for the whole lifecycle. Its stages, helpers, targets, PR comment
   formats, and approval rules win over this skill. If it hands off to a sibling skill, follow
   that chain.
2. Pass the user's arguments through unchanged: PR numbers or URLs, `--to`, `--prepare-only`,
   `--approve`, `--dry-run`.
3. Keep the continuation rule above, unless the repository skill sets a different stopping
   point.

When the user, or the machine's own instructions, name a lifecycle skill in another checkout
for this repository, use that one. Otherwise, with no repository skill, use the generic
lifecycle.

## Standing authorization

This skill grants no permission and records none.

- The owner's standing authorization stays where it already lives: in the repository skill's
  approve mode, or in an installed owner-approval skill such as `pr-human-approval`.
- At the merge gate, when that mechanism's gate covers the PR, continue into approval and
  landing without asking. Nobody should have to type "use auto-approval".
- When both a repository approve mode and an owner-approval skill apply, gate the PR with both
  and take the stricter result.
- When nothing covers the PR, stop at `merge-ready`. This includes no standing authorization
  installed, a hard block, a human-authored PR, or a refused approval call. Give the owner the
  PR URL and the gated head SHA. Never retry a refused approval, use another identity, or work
  around the refusal.
- Only a human review on the current head counts as approval. A push after approval needs a
  new one.

## Generic lifecycle

Read the repository's `AGENTS.md`, `CLAUDE.md`, and `CONTRIBUTING.md` first; they win over
these steps. Authenticate as the machine's instructions require. Call shared skills by name
and never copy their bodies.

Before step 1, check which of the shared skills named below are installed. For each one that
is missing, put its install command in the report
(`npx skills add Parcha-ai/parcha-skills --skill <name> --global`). Then do that stage with the
repository's own tools to the same bar, for example zero unresolved review threads. Never skip
a stage because its skill is missing.

1. **Build.** Branch new work from a freshly fetched default branch; never commit to the
   default branch. Use `precap` for a long task and `tdd` where the repository has tests.
2. **Prove.** Run focused local checks. Use `blast-radius` when the diff changes a shared
   contract, and `autoqa` when the change reaches a running app. Back every claimed result
   with a witness: a command and its output, a report path, a comment URL, or a screenshot.
3. **Describe.** Open the PR ready for review, never as a draft. The title and body describe
   the diff as it is; apply `unslop`. Keep the body to why, what changed, and how it was tested.
   Put a per-file walkthrough or a long report in a pull request artifact and link it:
   `gh api --method PUT "repos/<repo>/pulls/<n>/artifacts/<name>" -f type=generic -F body=@<file>`.
   Write a space in the name as `%20`. Remove secrets and personal data first; on a public repository the artifact is public. When
   GitHub refuses it, fold the text into the body.
4. **Review.** From the first push, watch the required checks in the background and fix each
   failure at its cause. When the PR conflicts with its base, merge the base into the branch
   (no rebase or force-push), rerun the focused checks, and push. Run `review-loop` until no
   review thread is unresolved.
5. **Merge gate.** Re-read the live head, checks, reviews, and threads. Post one summary
   comment bound to the head SHA: checks, proof, review state, and open risks. On a later head,
   edit that comment in place.
6. **Approve.** Apply "Standing authorization".
7. **Land.** After a current-head human approval, run
   `gh pr merge <n> --auto --match-head-commit <sha>` when the repository has a merge queue or
   allows auto-merge. Never use `--admin`. If it allows neither, or the command needs a merge
   strategy the repository does not set, stop at `approved` and ask the owner how to land it.
8. **Verify.** Watch for the merge in the background. When the repository deploys on merge,
   run `verify-release` on the merge commit and report its verdict. A merge alone is not a
   release.

## Report

Name the stage as `open-for-review`, `review-clean`, `merge-ready`, `approved`, `merged`, or
`verified`. Report approval, queueing, merging, and the release check separately, each with a
witness. End with the one action the owner must take, if any.

## Hard rules

1. Never push to the default branch, and never open or convert a PR to draft.
2. Never merge with `--admin` or outside the head-pinned command above.
3. Never create, widen, or infer a standing authorization.
4. Push to a human-authored branch, or close any PR, only with authorization for that action.
