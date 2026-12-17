---
name: gg-publish
description: Prepares the release of a reviewed ticket, hands `gg do publish` over to the user and finishes the ticket in its project management repo afterwards. Use when the user says "/gg-publish" or asks to release the ticket.
---

# Publish

`gg do publish` merges the pull requests, publishes to the registry and
creates and pushes the version tags. It is interactive — the user runs it.
It resolves and analyzes every repo, but upgrades nothing and does not run
the tests again.

## 1. Check the preconditions

- Every repo of the ticket is committed and pushed.
- The pull requests created by `gg do review` are green.
- Every repo with `doc/en/guides/blog-guide.md` holds the post of this
  ticket in `pm/<lang>/<yyyy>-Q<n>/blog` of each of its languages. If one
  is missing, go back to `/gg-review`.

## 2. Configure the publish

Write per repo into `.gg/publish_config.json` (see the development guide):

- `mergeMessage` — the pull request title and merge commit message
- `versionIncrement` — `patch`, `minor` or `major`, matching what the
  ticket changed

`gg do publish` pre-fills the merge message and pre-selects the version
increment with these values. Never run `gg do configure-publish` yourself,
it is interactive. Check that `CHANGELOG.md` reads well.

## 3. Let the user publish

Ask the user to run this **manually** from the workspace root, not from the
ticket folder. Fill in the real workspace root and ticket folder:

```bash
cd ~/dev/ # workspace root
gg do publish -i fix_login_crash
```

At the end gg moves the ticket folder to the trash. Windows refuses to move
a folder a terminal sits in ("used by another process", errno 32), so the
terminal must stay outside the ticket — `-i` names the ticket instead.

It asks whether the ticket and the remote feature branches may be deleted.
If the user declines, run `/gg-cleanup` afterwards.

## 4. Finish the ticket in the project management repo

Once the user reports that the publish went through: if the ticket has a
project management repo, follow what its `doc/en/guides/pm-repo-guide.md`
says about finishing a ticket after it is published. If the repo has no
such guide, or the guide says nothing about it, do nothing.

## Important

- Never run `gg do publish` yourself.
- Never write versions or tags by hand.
