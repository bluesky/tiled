# Merge Queue

This page is for maintainers. It explains why Tiled merges pull requests
through GitHub's [merge queue][gh-merge-queue], what the CI workflows do to
support it, and which repository settings turn it on.

## The problem it solves

A pull request's checks run against its branch merged with `main` _as `main`
was when the checks ran_. If two pull requests both pass CI and are merged one
after the other, the second one was never tested together with the first.
Each change can be correct on its own and still break `main` when combined:
for example, one PR renames a function and another, opened earlier, adds a new
call to the old name.

The usual workaround is the branch protection setting "Require branches to be
up to date before merging". It is safe, but slow: after every merge, each
other approved PR has to be updated from `main` and wait for a full CI run
again, and only one of them can win the race to merge next.

## How the merge queue works

With the merge queue on, the "Merge" button becomes "Merge when ready" (or
"Add to merge queue"). Instead of merging straight away, GitHub:

1. Places the pull request at the end of the queue.
2. Creates a temporary branch named `gh-readonly-queue/main/pr-<number>-<sha>`
   holding `main` plus every pull request ahead of it in the queue plus this
   one.
3. Runs the required checks on that branch, using the `merge_group` workflow
   event.
4. If the checks pass, fast-forwards `main` to that exact commit, so what
   lands on `main` is precisely what was tested.
5. If the checks fail, removes the pull request from the queue, notifies its
   author, and rebuilds the groups behind it without it.

## Advantages

- **`main` stays green.** Every commit on `main` has passed CI in the exact
  combination it was merged in, so "semantic" conflicts between PRs that each
  passed on their own are caught before they land.
- **No manual "Update branch" loop.** Authors and maintainers no longer need
  to rebase or merge `main` into an approved PR and wait for CI again just
  because something else merged first.
- **Throughput.** Several queued PRs are tested in parallel (each group builds
  on the one ahead of it), and groups can merge several PRs at once, so a busy
  day of approvals does not serialize into one full CI run per PR.
- **Fire and forget.** Once a PR is approved, it can be added to the queue
  and merges itself when its turn comes and its checks pass.
- **Failures are isolated.** A PR that breaks in combination is ejected on its
  own; the rest of the queue carries on.

The trade-offs are that CI runs once more per PR (on the merge group, in
addition to the pull request run), and a PR merges a little later than a
direct merge would.

## What the workflows need

GitHub only waits for checks that report on the merge group's commit. A
workflow providing a required check must therefore list the `merge_group`
event among its triggers, or the queue waits until its timeout and then fails
the PR. This repository adds it to:

- `.github/workflows/ci.yml` (Static Code Checks, Test on Linux, Test on
  Windows, WebUI Type Check, Tests, and Build)
- `.github/workflows/docs.yml` (Documentation build)

`docs.yml` also runs on `push`. The queue pushes its temporary
`gh-readonly-queue/**` branches, so those are excluded from `push` to avoid
running the same build twice.

Publishing workflows (`publish-docs.yml`, `publish-image.yml`,
`publish-pypi.yml`) keep running on `push` to `main` and tags. When the queue
merges a group, `main` is updated with a normal push, so they still run
exactly once per merge.

## Repository settings to enable

These steps need admin rights on the `bluesky/tiled` repository. The merge
queue is available for public repositories owned by an organization (and for
private repositories on GitHub Enterprise Cloud); it is not available for
repositories owned by a personal account, so it cannot be turned on in a
personal fork.

Merge the pull request that adds the `merge_group` triggers **first**.
Otherwise the queue starts before any workflow reports to it, and every queued
PR times out.

### Option A: repository ruleset (recommended)

1. Go to **Settings → Rules → Rulesets** and edit the ruleset targeting the
   default branch (or create one: **New ruleset → New branch ruleset**, with
   target **Include default branch**, enforcement **Active**).
2. Tick **Require status checks to pass** and add the required checks, for
   example:
   - `Static Code Checks`
   - `Test on Linux (3.11)`, `Test on Linux (3.12)`, `Test on Linux (3.13)`,
     `Test on Linux (3.14)`
   - `Test on Windows (3.14)`
   - `WebUI Type Check, Tests, and Build`
   - `build (3.12)` (the Documentation workflow)

   A check only appears in the picker after it has run at least once in the
   last week.
3. Tick **Require merge queue** and choose its options (see "Merge queue
   options" below).
4. Leave **Require branches to be up to date before merging** unticked: the
   queue already tests each PR against the latest `main`, and keeping it
   brings back the manual update loop.
5. Save.

### Option B: classic branch protection rule

1. Go to **Settings → Branches** and edit the rule for `main`.
2. Tick **Require status checks to pass before merging** and select the same
   checks as above.
3. Tick **Require merge queue** and choose its options.
4. Save changes.

### Merge queue options

Suggested starting values for this repository; adjust after watching how the
queue behaves:

| Setting | Suggested value | What it does |
| --- | --- | --- |
| Merge method | Squash and merge (or whatever the project already uses) | How each PR's commits land on `main`. |
| Build concurrency | 5 | Maximum number of merge groups whose CI runs at the same time. |
| Minimum group size | 1 | Do not wait for other PRs before testing. |
| Maximum group size | 5 | Most PRs merged together in one group. |
| Wait time to meet minimum group size | 5 minutes | Only matters when the minimum is above 1. |
| Only merge non-failing pull requests | On | A group merges only if the checks for every PR in it passed, so a failure is attributed to the right PR. |
| Status check timeout | 60 minutes | Longer than the slowest CI job (the full test matrix), so slow runners do not eject PRs. |
| Grouping strategy | All green | Merge a group only when all of its checks pass. |

## Day-to-day use

- In the pull request page, click **Merge when ready** once the PR is approved
  and its own checks pass. The PR shows its position in the queue; the queue
  for `main` is listed at
  `https://github.com/bluesky/tiled/queue/main`.
- From the command line, `gh pr merge <number>` adds the PR to the queue when
  one is required (`--auto` also works).
- To take a PR out of the queue, click **Remove from queue** on the PR.
- Maintainers with bypass permission can still merge immediately ("Merge
  without waiting for requirements to be met"), for example for an urgent
  fix; use this sparingly.

## Further reading

- [Managing a merge queue][gh-merge-queue]
- [`merge_group` workflow event][gh-merge-group-event]
- [Available rules for rulesets: require merge queue][gh-ruleset-merge-queue]

[gh-merge-queue]: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue
[gh-merge-group-event]: https://docs.github.com/en/actions/writing-workflows/choosing-when-your-workflow-runs/events-that-trigger-workflows#merge_group
[gh-ruleset-merge-queue]: https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-rulesets/available-rules-for-rulesets#require-merge-queue
