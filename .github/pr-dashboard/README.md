# PR review dashboard

A static GitHub Pages view of the open pull requests in
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search): PR age,
author, reviewers, how long each reviewer has been waited on, per-person
queues, top-level statistics, and a sortable, filterable table of every open
PR. It is built only from GitHub's pull request data and the reviewer pools
file; it reads no issue.

## Files

- `generate.py`: fetches the data and writes `index.html` and `data.json` into an output directory. Python 3 standard library only.
- `index.html`: the page template. The generator replaces the single `/*__DATA__*/null` placeholder with the data and fails if there is not exactly one.
- `tests/test_generate.py`: standard-library `unittest` tests for reviewer classification, the Reviewed rule, trusted auto-assign comments, the pools fallback, waits, idle and its ranges, last activity, head-commit attribution, the next-move rule, failed-check counts, page labels, truncation and hostile titles.
- `../workflows/pr-review-dashboard.yml`: runs the tests and the generator on a schedule (minutes 7, 27 and 47 of every hour) and on manual dispatch, then deploys `_site` with `actions/upload-pages-artifact` and `actions/deploy-pages`. A push trigger on `crew/pr-review-dashboard-v2` exists only for the fork trial and must be removed before an upstream PR. The jobs run only in `valkey-io/valkey-search` and `BCathcart/valkey-search`; the fork clause is also trial-only and goes with the push trigger.

The page is served with `data.json` next to it, so the same data can be checked by script.

## Run locally

```sh
python3 -m unittest discover -s .github/pr-dashboard/tests
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generate.py --out _site
python3 -m http.server 8000 --bind 127.0.0.1 --directory _site
```

Env: `GITHUB_TOKEN` (required; read access to public data is enough),
and `TARGET_REPO` (default `valkey-io/valkey-search`).

## One-time deployment setup (repository admin)

The workflow file alone does not publish anything. A repository admin has to:

1. Set **Settings > Pages > Build and deployment > Source** to **GitHub Actions** (`gh api -X PUT repos/<owner>/<repo>/pages -f build_type=workflow`, or `POST` to create Pages if it is not enabled).
2. Make sure the `github-pages` environment allows the branch that runs the workflow (the default branch; plus the trial branch while it has a push trigger): **Settings > Environments > github-pages > Deployment branches**.
3. Run the workflow once (**Actions > PR Review Dashboard > Run workflow**) and open the `page_url` the deploy job prints.

GitHub runs `schedule` and `workflow_dispatch` only from the default branch, and disables scheduled workflows after 60 days without repository activity.

## Data sources

- Open PRs: GraphQL, from `TARGET_REPO`. Nested lists per PR: 30 review requests, the newest 100 reviews, the first 100 comments (where the auto-assign comment is) and the newest 50, the newest 100 review-request events, the head commit (its date, its author's GitHub login, its check rollup and the rollup's counts of check runs and status contexts by state).
- Reviewer pools: `.github/reviewer-pools.json` in `TARGET_REPO` (an object with `firstPass` and `maintainers`, each a list of non-empty logins). If the file does not exist (HTTP 404), or its content is unusable (bad base64 or JSON, not an object, a missing key, a value that is not such a list), the run still publishes: everyone is listed as "Not in a pool", a warning is logged and the page shows a note. Any other failure reading it (5xx after retries, 403, 429, network error, timeout) fails the run, so the last good page stays up.

If a PR has more items than one of these lists holds, it is marked **partial data** on the page. Today that happens only for review-request events (four PRs with over 100); the newest 100 are kept, so only a request older than all of them would be missed, and that person's wait then falls back to their auto-assign comment or shows as unknown.

## Definitions

These definitions are this dashboard's own. They are not kept in step with any other reviewer report or script in the repo, so counts elsewhere can differ. A change to a definition needs a test.

- **Bots**: an account GraphQL types as `Bot`, any login ending in `[bot]`, or a login containing `coderabbit`, `greptile`, `sonarcloud`, `codecov`, `dependabot` or `github-actions` (apps such as `greptile-apps` that GraphQL reports without the suffix). Bots are excluded from reviewers, from "no human review" and from idle.
- **Reviewers of a PR**: currently requested reviewers plus anyone who has submitted a review, minus the author.
- **Auto / manual**: auto if the person is named in a `**First Pass Reviewer: @x**` or `**Maintainer Reviewer: @x**` line of a comment on the PR (the marker must start the line, so a quoted `> **...` copy does not count), otherwise manual. Such a comment counts only when its author is a GraphQL `Bot` or has `authorAssociation` OWNER, MEMBER or COLLABORATOR, so an outside commenter cannot change auto/manual, pool or stage.
- **Pool**: first-pass or maintainer from a counted auto-assign comment, otherwise from `reviewer-pools.json`; anyone else is "Not in a pool".
- **Status**: the person's standing review: their latest review that is not a comment (approved, changes requested, dismissed), or their latest comment review when they have no other; otherwise pending. An approval followed by a comment stays Approved. GitHub dismisses a review by changing that review's own state to DISMISSED and keeps its original time, so a later approval outranks it; when the dismissed review is the person's latest non-comment review, their status is pending. This is the page's rule; GitHub's own `latestOpinionatedReviews` is not read.
- **Reviewed**: status is Approved.
- **Awaiting**: on the person's queue and not Reviewed.
- **Requested now**: awaiting and currently listed by GitHub as a requested reviewer. This matches the "review requests on GitHub" link.
- **Wait (days)**: for requested-now rows only, days since the person's latest review-request event; if none was read, since their own auto-assign comment (first-pass and maintainer comments are tracked separately); otherwise unknown. Oldest and median wait (and the "no request date" count) use these rows only, and leave out draft PRs. Awaiting rows that are not requested now show "reviewed N d ago, not re-requested", plus "PR active N d ago" when someone other than that reviewer (a non-bot review or comment, or a head commit counted as its author's) has been active on the PR since that review.
- **Age**: days since the PR was opened.
- **Idle (human activity)**: days since the latest of: the PR's creation, a non-bot review, a non-bot comment, or the head commit's commit date. Creation and the head commit count whoever the author is, so a PR opened by an automation account that is not recognised as a bot (for example `valkeyrie-ops`) is idle from its creation or latest commit like any other. Idle is therefore never more than age.
- **Idle ranges (page)**: each open PR is in exactly one of 7 days or less, over 7 to 14, over 14 to 30, over 30 days (`idleHumanRanges` in `data.json`), compared before rounding, so the ranges add up to the open count; a PR idle exactly 7.0 days is in "7 days or less". The cumulative counts idle over 7, 14 and 30 days stay in `data.json` as `idleHuman`, and the panel caption shows "more than 14 days". "Over 30 days" equals the cumulative over-30 count.
- **Head commit author** (and `parents { totalCount }`, read to spot merge commits): the GitHub login of the head commit's author; when GitHub cannot link the commit to an account, the PR author. A reviewer who pushes the head commit is therefore not "someone else active".
- **Last activity**: who (the author, or a login) and what (opened, commit, comment, review) of the latest human activity that sets Idle. On an exact time tie the order is opened, review, comment, commit.
- **Stage**, from reviews only: Draft; Changes requested if a first-pass or maintainer reviewer's status is changes requested; Approved if a maintainer approved; Ready for maintainer if a first-pass reviewer approved; otherwise Ready to review.
- **No human review**: non-draft PRs with no review from a non-bot, non-author account.
- **CI pills**: describe GitHub's check rollup for the head commit, not each check: CI passing (rollup SUCCESS; a rollup of only skipped checks is also SUCCESS), CI failing (FAILURE or ERROR), CI running (PENDING or EXPECTED), no CI (no rollup). A failing pill shows N unsuccessful checks: check runs in FAILURE, TIMED_OUT, CANCELLED, STARTUP_FAILURE or ACTION_REQUIRED plus status contexts in FAILURE or ERROR, read from the rollup's counts by state; its tooltip says "N checks failed, timed out, were cancelled or need action". When every unsuccessful check is ACTION_REQUIRED (for example DCO), the pill reads **CI needs action (N)** instead (`checksNeedAction`); the PR still counts as failing CI in the cards and the filter.
- **Failing CI**: the head commit's status rollup is FAILURE or ERROR. **Merge conflict**: `mergeable` is CONFLICTING; UNKNOWN (GitHub still computing) shows as "merge check pending" and is not counted.
- **Overlaps**: the top cards are separate counts, so one PR can be in several. Failing CI and merge conflicts overlap; both cards show how many PRs are in both (`failingAndConflict`). Stages and idle ranges do not overlap.
- **Failing / conflicted (per person)**: awaiting rows whose PR is failing CI or has a merge conflict.

### Expanded reviewer rows

- **Pull request**: title, author, age, stage, CI and merge pills. Awaiting rows have a yellow bar; approved rows are grey.
- **Their review**: the person's status in words with the time of that standing review: Not reviewed yet, Commented N d ago, Changes requested N d ago, Approved N d ago, or Review dismissed N d ago. Under it: "requested N d ago" (the wait); "re-requested N d ago" only when that request is later than their latest review; "requested N d ago, before their latest review" when GitHub still lists them as requested but they reviewed after the request (a COMMENTED review does not clear a pending request); or "not re-requested". Then auto-assigned or assigned manually.
- **Next move**, first rule that applies (`move` and `moveWhy` in `data.json`):
  1. Approved: **No action** ("approved"; `move` is `done` in `data.json`).
  2. Draft PR: **Author**.
  3. Requested now with no review yet: **Reviewer**. Requested now and the request (latest request event, or the auto-assign comment when no event was read) is later than their latest review: **Reviewer**, "re-requested after their review". Requested now but the request is not later than their latest review, or its time is unknown: **Unclear**, "commented; GitHub still lists them as requested" (or "changes requested; ..." / "reviewed; ..."). GitHub keeps a request pending after a COMMENTED review, so a current request plus a review is not by itself a re-request.
  4. Changes requested, not requested now: the author was active (comment, review, or a single-parent head commit they authored) after the person's latest review: **Reviewer**, unless the person was active again (a comment or review) after the author's latest activity, which is **Unclear**, "author answered, then they commented again"; only others were active: **Unclear**; only a merge head commit since: **Unclear**, "only a merge of the base branch since their review"; nobody was: **Author**.
  5. Commented, not requested now: **Unclear**, with "PR active since", "only a merge of the base branch since" or "nothing since".

  A head commit with two or more parents (`parents.totalCount`, usually "Merge branch 'main'") is a **merge commit**. It counts for Idle and for the last-activity line ("merge commit by X"), but never toward `authorActiveDays` or `othersActiveDays`: updating the branch does not answer a review. `mergeSinceReview` records that one happened after the person's latest review.
  6. Anything else (a dismissed review, not requested): **Unclear**.
- **On the PR**: the other reviewers and their status, and the last activity: who (the author, a login, or a login marked "(this reviewer)" when it is the row's own person), what (opened, commit, merge commit, comment, review) and how long ago. A commit's time is its commit date, not its push time.
