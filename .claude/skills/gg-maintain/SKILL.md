---
name: gg-maintain
description: Runs `gg do maintain` for the ocean of the workspace and keeps it from hanging on pull requests that need a manual merge - names those repos before the run, watches the run, and merges each green pull request once the user allowed it, else prints its link. Use when the user says "/gg-maintain", wants to upgrade the SDK, the DNA or the dependencies of all repos, or asks why gg do maintain hangs.
---

# Maintain the ocean

`gg do maintain` upgrades every repo of the ocean and merges each changed
repo into its main branch through a pull request with auto-merge. A GitHub
repo without auto-merge — the repo setting is off, or its main branch has
no branch rules — leaves its pull request open, and the run waits until
someone merges it. This skill makes sure nobody waits for that.

## 1. Set the frame

Ask for what is missing, one question at a time:

- The tasks: `--upgrade-sdk`, `--upgrade-deps` (with `--major` across major
  versions), `--upgrade-dna`, `--all`, `--run <script>` or `--nightly`
- The part of the ocean: all repos, or `--org <org>` / `--repo '<glob>'`
- A dry run first, `--dry-run`: it changes and merges nothing — offer it
  for a large run
- Whether you may merge the pull requests that need a manual merge, once
  their checks are green. Ask this once, before the run; without a yes you
  only print their links

## 2. Start the run

Run it at the workspace root, in the background, its output in a file, so
the session stays free while it runs:

```bash
cd <workspace root>
gg do maintain --upgrade-deps --org ggsuite > maintain.log 2>&1
```

Read the start of the output:

- `Working folder: <path>` — the ticket of the run, `<ticket>`
- `<n> repos cannot merge on their own; merge their pull requests by hand
  once they appear:` and below it one line per repo with the reason. Show
  this list to the user right away

## 3. Watch the manual merges

Until the run ends, look every minute at
`<ticket>/.gg/maintain_logs/manual_merges.txt`; gg appends one
`<org>/<repo> <url>` per pull request that waits for a manual merge, and
prints `Merge manually: <url> (<org>/<repo>)` in the output.

For every pull request not handled yet — the file only grows, and a run
that continues keeps it:

1. Read its state:

   ```bash
   gh pr view <url> --json state,mergeable,mergeStateStatus,statusCheckRollup
   ```

2. Green means: `state` is `OPEN`, `mergeable` is `MERGEABLE`,
   `mergeStateStatus` is `CLEAN`, and every check in `statusCheckRollup`
   ended with `SUCCESS`, `NEUTRAL` or `SKIPPED`. No check counts as green
   only when the repo has no workflow that could run one:

   ```bash
   gh api repos/<org>/<repo>/actions/workflows --jq .total_count
   ```

   With a workflow and no check yet, the checks have not started: look
   again a minute later
3. Green and the user allowed it: merge it with
   `gh pr merge <url> --squash` and tell the user. Never pass
   `--delete-branch`: gg deletes the branch after the merge
4. Otherwise print the link and the reason — checks still running, a check
   failed, a conflict — and look at it again a minute later. A failed check
   or a conflict is for the user to decide

The run goes on by itself once a pull request is merged.

## 4. Close the run

When the run ends, show its summary: merged, unchanged, skipped, failed and
blocked repos.

- A run without problems removed its ticket
- A run with problems keeps `<ticket>` with `report.txt` and the logs of
  the failed repos in `<ticket>/.gg/maintain_logs/<org>/<repo>.log`. Help
  fix them there, then continue with
  `gg do maintain --continue -i <ticket name>`

## Important

- Never merge a pull request with a failed check or a conflict
- Never change the settings or branch rules of a repo to get auto-merge
- `gg do maintain` publishes nothing: no version, no tag, no upload
