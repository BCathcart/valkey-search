# PR review dashboard

A static GitHub Pages view of the open pull requests in
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search). It adds
what the [Reviewer Triage Board (issue #1346)](https://github.com/valkey-io/valkey-search/issues/1346)
cannot show: PR age, author, top-level statistics, and a sortable, filterable
table of every open PR, with no 65,536-character limit.

## Files

- `generate.py`: fetches the data and writes `index.html` and `data.json` into an output directory. Python 3 standard library only.
- `index.html`: the page template. The generator replaces the `/*__DATA__*/null` placeholder with the data.
- `../workflows/pr-review-dashboard.yml`: runs the generator every 20 minutes (and on manual dispatch) and deploys the result with `actions/upload-pages-artifact` and `actions/deploy-pages`.

## Run locally

```sh
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generate.py --out _site
python3 -m http.server 8000 --bind 127.0.0.1 --directory _site
```

Env: `GITHUB_TOKEN` (required; read-only access to public data is enough),
`TARGET_REPO` (default `valkey-io/valkey-search`), `BOARD_ISSUE` (default `1346`).

## Data sources

- Open PRs: GraphQL, from `TARGET_REPO`.
- Reviewer pools: `.github/reviewer-pools.json` in `TARGET_REPO`.
- Priority, `/stage` overrides, `/claim`s and `/reviewed` marks: the hidden `BOARD_STATE` block in the triage board issue. The dashboard only reads it; commands still go to the issue.

## Definitions

These follow `.github/scripts/reviewer-dashboard.js`, so per-person counts match the issue board.

- **Reviewers of a PR**: currently requested reviewers plus anyone who has submitted a review, minus the author. Bots and AI reviewers (CodeRabbit, Greptile, SonarCloud, Codecov, Dependabot, GitHub Actions, any `[bot]`) are excluded everywhere.
- **Auto / manual**: auto if the person is named in the auto-assign bot's "First Pass Reviewer" or "Maintainer Reviewer" comment, otherwise manual.
- **Pool**: first-pass or maintainer from the auto-assign comment, otherwise from `reviewer-pools.json`; anyone else is "other".
- **Reviewed**: the person's latest review is an approval, or they ran `/reviewed` on the board.
- **Awaiting**: on the person's queue and not Reviewed.
- **Waiting (days)**: since the person's most recent review-request event on the PR; falls back to the auto-assign comment, then to PR creation.
- **Age**: days since the PR was opened. **Idle**: days since its last update (`updatedAt`).
- **Stage**: Draft; Changes requested if a first-pass or maintainer reviewer's latest review requests changes; Approved if a maintainer approved; Ready for maintainer if a first-pass reviewer approved; otherwise Ready to review. A `/stage` override wins.
- **No human review**: non-draft PRs with no review from a non-bot, non-author account.
- **Failing CI**: the head commit's status rollup is FAILURE or ERROR. **Merge conflict**: `mergeable` is CONFLICTING.
