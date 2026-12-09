# PR Review-Queue Dashboard

A static, dependency-free web page that visualizes the pull-request review queue
for **valkey-io/valkey-search**, deployed to GitHub Pages and refreshed by a
scheduled GitHub Actions workflow. It complements the upstream
[Reviewer Triage Board issue #1346](https://github.com/valkey-io/valkey-search/issues/1346)
with the things an issue cannot show: PR age, author, top-level stats, and a
fully sortable/filterable table (no 65,536-char issue-body limit).

## What it shows

**Overview:** open PR count, median & oldest PR age, PRs with no human review,
PRs failing CI or with merge conflicts, drafts, PRs needing a first-pass,
priority breakdown (P1–P4/none), and idle buckets (>7d / >14d / >30d).

**Per-person queue:** for every reviewer — awaiting count, oldest & median
waiting time, auto vs. manual assignments, failing/conflicted count, and the PR
list (number, title, author, age, days waiting, checks, reviewed state).

**All open PRs:** one sortable, filterable table — age, idle, author, reviewers
(with 🤖 auto / ✋ manual + review state), checks, priority, stage.

## Files

- `generate.py` — reads upstream open PRs via the GitHub GraphQL API and renders
  a single self-contained `index.html` (data embedded inline — no server, no
  `fetch`, no external JS/CSS) plus a `data.json` for debugging.
- `template.html` — the page itself (vanilla HTML/CSS/JS). `generate.py`
  substitutes the live data into it.
- `../.github/workflows/pr-dashboard.yml` — the scheduled + manual workflow that
  runs the generator and deploys with the official Pages actions.

## Definitions (kept in lock-step with issue #1346)

The classification matches the upstream board generator
(`.github/scripts/reviewer-dashboard.js`):

- **Reviewer universe** = currently-requested reviewers + anyone who submitted a
  review, excluding the PR author and AI/bot reviewers (CodeRabbit, Greptile,
  SonarCloud, Codecov, Dependabot, github-actions, any `*[bot]`).
- **First-pass / maintainer / other** pools come from
  `.github/reviewer-pools.json` (fetched from the upstream repo so they always
  match). **auto** = login matches the auto-assign bot comment; **manual** = a
  review requested by hand.
- **Awaiting you** = assigned and not yet reviewed, where *reviewed* = approved
  on GitHub **or** flagged via `/reviewed` in the board's hidden state.
- **Priority / stage / reviewed** overrides are read from issue #1346's hidden
  `BOARD_STATE` JSON block (best-effort — if unavailable, priorities render as
  unset and everything else still works).

Note: the board's "stale" badge counts idle **≥ 7d**; this dashboard's buckets
use strict **> 7 / > 14 / > 30** days, so those figures differ by the PRs
sitting exactly on a boundary. "Age" is days since the PR was opened; "waiting /
idle" is days since its last activity (matching the board's staleness notion).

## Run locally

```bash
# needs a GitHub token: GH_TOKEN / GITHUB_TOKEN env, or `gh auth login`
python3 dashboard/generate.py --out dashboard/site
open dashboard/site/index.html        # self-contained; opens with no server
```

Environment overrides: `TARGET_REPO` (default `valkey-io/valkey-search`),
`DASHBOARD_ISSUE` (default `1346`), `POOLS_PATH` (local fallback for the pools
file). Only **public read** access is used; the fork's own PRs are never read.

## Deployment

The workflow deploys with `actions/upload-pages-artifact` +
`actions/deploy-pages`. One-time setup in the fork: **Settings → Pages → Source =
GitHub Actions**. Scheduled runs only fire on the repository's default branch, so
the workflow must be on `main` to refresh on its own; from a feature branch, use
**Actions → PR Review Dashboard → Run workflow** to deploy manually.
