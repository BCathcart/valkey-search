# PR review dashboard

A static GitHub Pages view of the open pull requests in
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search). It adds
what the [Reviewer Triage Board (issue #1346)](https://github.com/valkey-io/valkey-search/issues/1346)
cannot show: PR age, author, how long each reviewer has been waited on,
top-level statistics, and a sortable, filterable table of every open PR, with
no 65,536-character limit.

## Files

- `generate.py`: fetches the data and writes `index.html` and `data.json` into an output directory. Python 3 standard library only.
- `index.html`: the page template. The generator replaces the single `/*__DATA__*/null` placeholder with the data and fails if there is not exactly one.
- `tests/test_generate.py`: standard-library `unittest` tests for board parsing, reviewer classification, waits, idle, claims, truncation and hostile titles.
- `../workflows/pr-review-dashboard.yml`: runs the tests and the generator on a schedule (minutes 7, 27 and 47 of every hour) and on manual dispatch, then deploys `_site` with `actions/upload-pages-artifact` and `actions/deploy-pages`. A push trigger on `crew/pr-review-dashboard-v2` exists only for the fork trial and must be removed before an upstream PR. The jobs run only in `valkey-io/valkey-search` and `BCathcart/valkey-search`.

The page is served with `data.json` next to it, so the same data can be checked by script.

## Run locally

```sh
python3 -m unittest discover -s .github/pr-dashboard/tests
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generate.py --out _site
python3 -m http.server 8000 --bind 127.0.0.1 --directory _site
```

Env: `GITHUB_TOKEN` (required; read access to public data is enough),
`TARGET_REPO` (default `valkey-io/valkey-search`), `BOARD_ISSUE` (default `1346`).

## One-time deployment setup (repository admin)

The workflow file alone does not publish anything. A repository admin has to:

1. Set **Settings > Pages > Build and deployment > Source** to **GitHub Actions** (`gh api -X PUT repos/<owner>/<repo>/pages -f build_type=workflow`, or `POST` to create Pages if it is not enabled).
2. Make sure the `github-pages` environment allows the branch that runs the workflow (the default branch; plus the trial branch while it has a push trigger): **Settings > Environments > github-pages > Deployment branches**.
3. Run the workflow once (**Actions > PR Review Dashboard > Run workflow**) and open the `page_url` the deploy job prints.

GitHub runs `schedule` and `workflow_dispatch` only from the default branch, and disables scheduled workflows after 60 days without repository activity.

## Data sources

- Open PRs: GraphQL, from `TARGET_REPO`. Nested lists per PR: 30 review requests, the newest 100 reviews, the first 100 comments (where the auto-assign comment is) and the newest 50, the newest 100 review-request events, the head commit.
- Reviewer pools: `.github/reviewer-pools.json` in `TARGET_REPO`.
- Priority, `/stage` overrides, `/claim`s and `/reviewed` marks: the hidden `BOARD_STATE` block in the triage board issue. The dashboard only reads it; commands still go to the issue. A missing or unreadable block, or one with the wrong types, fails the run so the last good page stays up. Unknown priority or stage values are treated as unset and logged.

If a PR has more items than one of these lists holds, it is marked **partial data** on the page. Today that happens only for review-request events (four PRs with over 100); the newest 100 are kept, so only a request older than all of them would be missed, and that person's wait then falls back to their auto-assign comment or shows as unknown.

## Definitions

Reviewer classification follows `.github/scripts/reviewer-dashboard.js`, so the per-person awaiting, auto and manual counts match the issue board. A change to the board script's definitions needs the same change here, and a test.

- **Bots**: an account GraphQL types as `Bot`, any login ending in `[bot]`, or a login containing `coderabbit`, `greptile`, `sonarcloud`, `codecov`, `dependabot` or `github-actions` (apps such as `greptile-apps` that GraphQL reports without the suffix). Bots are excluded from reviewers, from "no human review" and from idle.
- **Reviewers of a PR**: currently requested reviewers plus anyone who has submitted a review, minus the author.
- **Auto / manual**: auto if the person is named in the auto-assign bot's "First Pass Reviewer" or "Maintainer Reviewer" comment, otherwise manual. A `/claim` with no GitHub role is a claim-only row and counts as neither.
- **Pool**: first-pass or maintainer from the auto-assign comment, otherwise from `reviewer-pools.json`; anyone else is "Not in a pool".
- **Status**: the person's latest review of any kind (approved, changes requested, commented), or pending.
- **Reviewed**: status is Approved, or the person ran `/reviewed` on the board (this also covers claim-only rows).
- **Awaiting**: on the person's queue and not Reviewed. Same as the board's "awaiting you".
- **Requested now**: awaiting and currently listed by GitHub as a requested reviewer. This matches the "review requests on GitHub" link.
- **Wait (days)**: for requested-now rows only, days since the person's latest review-request event; if none was read, since their own auto-assign comment (first-pass and maintainer comments are tracked separately); otherwise unknown. Oldest and median wait use these rows only. Awaiting rows that are not requested now show "reviewed N d ago, not re-requested". Claims carry no date and show no wait.
- **Age**: days since the PR was opened.
- **Idle (human activity)**: days since the latest of: a non-bot review, a non-bot comment, or the head commit's commit date. Buckets count PRs idle over 7, 14 and 30 days.
- **Board stale**: PRs whose GitHub `updatedAt` is 7 or more whole days old. This is the board's "stale >7d" badge, kept for parity; bots move `updatedAt`, so it undercounts idle PRs.
- **Stage**: Draft; Changes requested if a first-pass or maintainer reviewer's status is changes requested; Approved if a maintainer approved; Ready for maintainer if a first-pass reviewer approved; otherwise Ready to review. A valid `/stage` override wins.
- **No human review**: non-draft PRs with no review from a non-bot, non-author account.
- **Failing CI**: the head commit's status rollup is FAILURE or ERROR. **Merge conflict**: `mergeable` is CONFLICTING; UNKNOWN (GitHub still computing) shows as "merge pending" and is not counted.
- **Failing / conflicted (per person)**: awaiting rows whose PR is failing CI or has a merge conflict.

## Known divergence to fix upstream

An approval followed by a comment-only review counts as **Commented** (not Reviewed, and it can move the PR back to "Ready to review"), although GitHub keeps the approval standing. The board script does the same. It is left as is here to keep parity with #1346; fix it in `reviewer-dashboard.js` (take the latest non-COMMENTED review, falling back to COMMENTED) and here in the same change.
