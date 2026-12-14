<!--
@license
Copyright (c) rljson

Use of this source code is governed by terms that can be
found in the LICENSE file in the root of this package.
-->

# Tests run once, before the build

## Motivation

- A release of this package ran the whole test suite more than once.
  `prepublishOnly` called `pnpm run build`, which started with
  `pnpm test`, and then called `pnpm run test` a second time.
- The test suite of `db` is large: a coverage run with
  `vitest` plus the lint with `tsc --noEmit` and `eslint`. Running it twice
  doubles the time a release takes, without finding anything new.
- The build itself also mixed two jobs: checking the code and producing
  `dist`. A tool that has already checked the code had no way to only
  build.

## Strategy

- Keep `pnpm run build` safe by default: it still runs the tests first
- Move the tests out of the `build` script into a `prebuild` script, so
  they are a separate, skippable step
- Let `prepublishOnly` only build, since the build already tests
- Leave the `test` and `lint` scripts as they are
- Keep the change small: only the `scripts` of `package.json` change

## Tests move into `prebuild`

- Before: `"build": "pnpm test && vite build && tsc && ..."`
- After: `"prebuild": "pnpm run test"` and
  `"build": "vite build && tsc && node scripts/copy-readme-to-dist.js"`
- pnpm runs `prebuild` on its own before `build`, so a plain
  `pnpm run build` still tests, then builds, exactly as before
- A caller that has already tested can now build without the tests:
  `pnpm --config.enable-pre-post-scripts=false run build` skips
  `prebuild` and only produces `dist`
- `gg do publish` uses this: it runs the tests only where the checks have
  not yet passed for the released state, builds without pre and post
  scripts and uploads with `--ignore-scripts`

## `prepublishOnly` only builds

- Before: `"prepublishOnly": "pnpm run build && pnpm run test"`
- After: `"prepublishOnly": "pnpm run build"`
- The build's `prebuild` already runs the tests, so the trailing
  `pnpm run test` ran them a second time
- A plain `pnpm publish` still tests and builds once before the upload

## Small fix in the version test

- `test/db_version.spec.ts` imports `../src/db_version.js` instead of
  `../src/db_version`, matching the ES module style of the other imports

## Result

```mermaid
flowchart LR
  A[pnpm run build] --> B[prebuild: tests + lint]
  B --> C[vite build + tsc + readme]
  D[publish without scripts] --> C
```

- A manual build behaves as before; a release runs the suite at most
  once instead of twice

## Open Points

- The `CHANGELOG.md` entry lists the change under `[Unreleased]`; the
  version number is set when the package is published
- Other scripts that call `pnpm run build` now always run `prebuild` too;
  callers that want only `dist` must turn off pre and post scripts
