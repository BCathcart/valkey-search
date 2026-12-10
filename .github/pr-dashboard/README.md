# PR review dashboard

A static GitHub Pages site about the open pull requests in
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search). Review
Tracking shows PR age, author, reviewers, how long each reviewer has
been waited on, per-person queues, top-level statistics, and a sortable,
filterable table of every open PR. It is built only from GitHub's pull request
data and the reviewer pools file; it reads no issue.

## Site

One workflow run builds one site with four pages that share one look (`assets/shared.css`), one navigation and one set of helpers (`assets/shared.js`), loaded with the same `?v=<content hash>`:

| Page | Address in the fork | Written by | Definitions |
|---|---|---|---|
| Home | `/valkey-search/` | `generate.py` | this file, Site layout |
| Review Tracking | `/valkey-search/reviewers/` | `generate.py` | this file |
| Backport Tracking | `/valkey-search/backports/` | `backports.py` | [`README-backports.md`](README-backports.md) |
| Author View (the least important) | `/valkey-search/authors/` | `generate.py` | this file, Author View |

The workflow runs `backports.py --out _site` first and `generate.py --out _site` second. `generate.py` reads `_site/backports/data.json` (`read_backports`) and puts Backport Tracking's own numbers on the Home page, so every number there is the same as on the page it links to. When that file is missing or malformed, `generate.py` logs a warning and the Home page says the backports numbers were not available. `backports.py` alone gets `PROJECT_TOKEN` (the fork's secret `PROJECT_READER`); without it Backport Tracking shows its documented page without the boards.

## Change guide

Where each rule lives, the page code that shows it, and the tests that fail when it breaks. Python names are in `generator/generate.py` unless marked `backports.py` (also in `generator/`); page names are in `pages/shared.js` unless a template (in `pages/`) is named; test names are `file.Class` under `tests/`. Every change of the data also changes the golden files: regenerate them with the command in `tests/test_output_golden.py` and read the diff.

| To change | Python | Page | Tests |
|---|---|---|---|
| When an approval is current or stale (for example: also stale after a force-push) | `approval_state()`; the commits it compares with come from `commits_read()`; a new GitHub field goes into `PR_FIELDS` | `staleNote`, `revLabel`, `revClass`, the tag tooltip in `stageCell`; `reviewStatus` (`reviewers.html`) | `test_review_rules.TurnTest`, `test_review_pages.ReviewerQueueTest` |
| The turn rules, or a new turn | `STAGES` (its order is the rule order), `turn()`, its inputs in `shape()`; feedback in `feedback_times()`; the per-author count in `AUTHOR_TURN_FIELDS` | `STAGE_CLASS`, `STAGE_TIP`, `TURN_CARD_LABEL` (the order comes from the data); Author View's column, summary number and legend (`authors.html`); the legends of `reviewers.html` and `authors.html` | `test_review_rules.TurnTest`, `test_vocabulary.VocabularyTest`, `test_aggregates.AuthorsTest` |
| The approval tags | `APPROVAL_TAGS`, `POOL_TAG`, `approval_state()` | `TAG_ORDER`, `TAG_LABEL`, `TAG_WHO` | `test_review_rules.TurnTest`, `test_vocabulary.VocabularyTest` |
| Auto or manual, and the pool of a reviewer | `auto_assignments()` (`FP_RE`, `MT_RE`, `TRUSTED_ASSOCIATIONS`), `reviewer_pool()`; the pools file: `fetch_pools()`, `parse_pools()` | `POOL_TITLE` (`reviewers.html`) | `test_review_rules.ReviewerRowTest`, `test_pools.PoolsTest` |
| Who counts as a bot | `is_bot()`, `BOT_STEMS` | | `test_review_rules.ReviewerRowTest` |
| Idle and its ranges | `human_activity()`, `IDLE_BUCKETS`, `idle_ranges()` | `IDLE` (`reviewers.html`) | `test_review_rules.ActivityTest`, `test_aggregates.SummaryTest`, `test_vocabulary.VocabularyTest` |
| Whose move a reviewer row waits on (`data.json` only) | `whose_move()`, its inputs in `activity_since_review()` | | `test_review_rules.WhoseMoveTest` |
| The star | `new_author_activity()`, `author_answers()` | `starCell` (`reviewers.html`) | `test_review_rules.StarTest`, `test_review_pages.ReviewerQueueTest` |
| CI states | `check_state()`, `FAILED_RUN_STATES`, `FAILED_CONTEXT_STATES` | `CHECKS`, `checksCell` | `test_review_rules.ChecksTest` |
| A field of a PR or of a reviewer row | the dict at the end of `shape()`, or `reviewer_rows()`; a reviewer field shown in the queues also goes into `PERSON_ROW_FIELDS` | | `test_aggregates.PeopleTest`, `test_output_golden` |
| A column of All open PRs | (its field, above) | the `<thead>` of `#prs`, the row and the empty row's `colspan` in `render()` (`reviewers.html`); a cell every PR table shares goes into `prCells` | `test_page_tables.TableShapeTest` |
| The headline cards and Home's numbers | `summarize()` | `cards` (each with a key), `CARDS_NOTE`; Home picks cards by key (`rev` in `main.html`) | `test_review_pages.HomeTest`, `test_review_pages.StatusColumnTest` |
| Which data a page embeds | `SITE_PAGES` | | `test_site.SiteTest` |
| A board status name of the backport bot | `MARKED_LABEL`, `DONE_LABEL` (`backports.py`) | `BOARD_MARKED`, `BOARD_DONE` (`backports.html`); the static legend and "How backporting works" text spell them too. Done is also spelled in the page script's display text (the table notes, the release summary labels, the Recently backported text and tooltips), in `BP_UNFINISHED` (`shared.js`) and in `main.html` | `test_vocabulary.VocabularyTest`, `test_backport_parsing.BoardFormatTest` |
| A release board | `BOARDS` (`backports.py`) | nothing | `test_backport_build.ReleaseBoardsTest` |
| Which (PR, release) pairs are tracked | `tracked_pairs()` (`backports.py`) | | `test_backport_states.TrackedPairsTest` |
| The state of a pair | `pair_state()` (the rule order), `STATES` (the display order) (`backports.py`) | `STATE` (`backports.html`) | `test_backport_states.StatesTest`, `test_vocabulary.VocabularyTest` |

## Glossary

- **Turn**: who acts next on a PR. It is `stage` in `data.json`, `STAGES` in the code, and the first pill of the Status column.
- **Reviewed**: the reviewer's standing review is an approval (`reviewed` on a reviewer row), current or stale.
- **Not in a pool**: pool `other` in `data.json`; their current approval is the tag `reviewer` (✓ reviewer).
- **Board status** (Backport Tracking): the value of a release board's Status field, such as "To be backported" or "Done".

## data.json

`generate.py` writes `data.json` with these top-level keys; each page embeds only its own keys (`SITE_PAGES`). Their fields are defined under Definitions below; `backports/data.json` is described in [`README-backports.md`](README-backports.md).

| Key | Built by | Embedded by |
|---|---|---|
| `repo`, `generatedAt`, `generatedAtIso` | `build()` | every page |
| `poolsMissing` | `build()`: true when `fetch_pools()` could not read the pools file | Review Tracking |
| `stageLabels` | `STAGES`: the turn keys in rule order, and their labels | every page (`shared.js` reads the turn order from it) |
| `summary` | `summarize()` | every page |
| `people` | `people()`: one queue per reviewer, each queue row a reviewer row of `shape()` (`PERSON_ROW_FIELDS`) | Review Tracking |
| `prs` | `shape()`, one per open PR | Review Tracking, Author View |
| `authors` | `authors()` | Home, Author View |
| `backports` | `read_backports()` in `main()`: Backport Tracking's own numbers, or `null` | Home |

## Site layout

`generate.py --out <dir>` fetches the data once and writes:

| Path | Page |
|---|---|
| `<dir>/index.html` | Home (see Home below). |
| `<dir>/reviewers/index.html` | Review Tracking, described below. |
| `<dir>/authors/index.html` | Author View (see Author View): each author's open PRs and how their review is going. |
| `<dir>/assets/shared.css`, `<dir>/assets/shared.js` | Styles and helpers every page loads. |
| `<dir>/data.json` | All of the data, for recounting by script. |

`<dir>/backports/` is written by `backports.py` (see Site). Every page embeds the part of the data it shows (Home only the top-level fields, `summary`, `authors` and `backports`), so it works when opened from a local folder (`file://`). All links between pages and to the assets are relative, because the site is served under a path prefix (`/valkey-search/` in a fork). Opened from a local folder, the links name `index.html` (a folder link would show a directory listing there).

### Home

The site title, one line on what the site is with the generated time, then one panel per dashboard in the nav's order, all three the same size (one row on wide screens, two plus one on middle widths, stacked on narrow ones), each a single link with the dashboard's name, one line on who uses it and for what, and its own headline numbers:

- **Review Tracking**: open PRs, needs first review, waiting on reviewer, median age, each the number of that page's card with the card's term (the card's whole label, such as "needs first review (no human GitHub review, non-draft; PR comments not read)", is the tooltip).
- **Backport Tracking**: not backported yet (the rows of its per-release tables added up, `overview.unfinished`; the tooltip has the page's whole label: with every board read "not backported yet (board status not Done)", with some boards not read "not backported yet (board status not Done), plus every tracked pair of 1.3 (board not read)", with none read the label is "tracked backports" and the tooltip "tracked (boards not read, so Done pairs are included)"), suggested (`overview.suggested`, "suggested, waiting on a maintainer" with every board read, else "suggested"), open sweep PRs.
- **Author View**: authors with open PRs (the authors that page lists) and PRs waiting on author (its Waiting on author column added up).

One small note at the foot of the Backport Tracking panel says "Not backported yet is the number of rows in the per-release tables of Backport Tracking added up, from its data generated ..." and what was not read: the reason the boards were not read, the unread boards, or, when every board was read but none passed the format check, "no board was used: see the note on Backport Tracking".

Without backports data, or when any field Home reads is missing or of the wrong type (`generatedAt` and `generatedAtIso` as generation times, `windowDays`, `boardError` a string or null, and in `overview` the counts `pairs`, `unfinished`, `suggested`, `releases`, `openSweeps` as non-negative integers, `anyBoardRead` and `boardsRead` as booleans, `unreadBoards` as a list of strings, non-empty exactly when some boards were read and others not), the Backport Tracking panel says "Its numbers were not available when this page was built.", the note says no backports number is shown, and `generate.py` logs a warning (`backports` in `data.json` is then `null`; otherwise it holds `generatedAt`, `generatedAtIso`, `overview`, `windowDays` and `boardError` from `backports/data.json`; `backports_problem()` is the check). A link to the old reviewers page address with a fragment (see Old links) goes on to Review Tracking.

**Old links.** `/valkey-search/` used to be the reviewers page (now Review Tracking). When Home is opened with a fragment that named an element of that page and that Home does not have (`#cards`, `#count`, `#fChecks`, `#fDraft`, `#fStage`, `#idle`, `#idleNote`, `#people`, `#poolsNote`, `#prs`, `#q`, `#stageNote`, `#stages`), it replaces itself with `reviewers/` and the same fragment. The list is fixed and matched exactly; nothing else in the fragment is used. `#foot`, `#stale`, `#sub` and `#ago` exist on Home too, so they stay there; `#cards` went on to Review Tracking once Home stopped showing headline cards.

Every page starts with the same navigation (Home, Review Tracking, Backport Tracking, Author View, in that order; the current page is in bold and marked `aria-current="page"`) and the same freshness line ("Generated ... (N min ago) from GitHub's pull request data", and a warning when the page is over an hour old).

## Files

Three folders: `generator/` (the two Python generators), `pages/` (the page templates and the shared assets) and `tests/`. Both READMEs stay at the top.

- `generator/generate.py`: fetches the data and writes the site (see Site layout) into an output directory. Python 3 standard library only.
- `generator/backports.py`, `pages/backports.html`, `README-backports.md`, `tests/test_backport_*.py`: Backport Tracking (see `README-backports.md`). `backports.py` imports `generate.py` (same folder) for the HTTP helpers, `shape()`, `fetch_pools()`, `PR_FIELDS` and writing a page.
- `pages/main.html`, `pages/reviewers.html`, `pages/authors.html`: the page templates (`SITE_PAGES` in `generate.py` lists each one, where it is written and which data it embeds; `PAGES_DIR` is the folder it reads them and the assets from). The generator replaces the single `/*__DATA__*/null` placeholder in each with the data and fails if there is not exactly one.
- `pages/shared.css`, `pages/shared.js`: what every page shares, copied to `assets/`: the colour variables (light and dark) and all styles; `esc`, `since`, `dur`, the pill and cell helpers (`checksCell`, `stageCell`, `reviewerCell`, `prCells`), the headline cards, table sorting, the navigation and the freshness line. A page defines `DATA` and `ROOT` (its relative path to the site root), loads `shared.js`, then runs its own code. Every page loads them as `assets/shared.css?v=<version>` and `assets/shared.js?v=<version>`, where the version is the first 10 hex digits of the file's SHA-256, written by `generate.py` (`asset_versions`, `version_assets`; the run fails if a template does not reference an asset exactly once). GitHub Pages lets browsers cache assets for 10 minutes, so without the version a cached older `shared.js` could meet a newer page and stop it.
- `tests/`: standard-library `unittest`, one file per area and one class per rule (see the Change guide): `test_review_rules.py` (the rules of one PR), `test_pools.py`, `test_aggregates.py` (summary, people, authors), `test_review_pages.py` (the page scripts of Review Tracking, Author View and Home, run in node), `test_site.py` (files, assets, nav, rendering), `test_page_tables.py` (every table's header and row agree), `test_vocabulary.py` (the turn, tag and state keys of Python and the page scripts agree), `test_output_golden.py` (the whole data of both generators against `fixtures/golden_*.json`), and the `test_backport_*.py` files. `helpers.py` holds the shared data builders and the node runner. A test that runs page JavaScript needs node (`needs_node`: skipped locally without it, failed on GitHub Actions). A green run prints no warnings: a test that makes the code warn asserts the warning.
- `../workflows/pr-review-dashboard.yml`: runs the tests and the two generators (backports first) on a schedule (minutes 7, 27 and 47 of every hour) and on manual dispatch, then deploys `_site` with `actions/upload-pages-artifact` and `actions/deploy-pages`. A push trigger on `crew/pr-review-dashboard-v2` exists only for the fork trial and must be removed before an upstream PR. The jobs run only in `valkey-io/valkey-search` and `BCathcart/valkey-search`; the fork clause is also trial-only and goes with the push trigger.

The site is served with `data.json` at its root, so the same data can be checked by script.

## Run locally

```sh
python3 -m unittest discover -s .github/pr-dashboard/tests
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generator/generate.py --out _site
python3 -m http.server 8000 --bind 127.0.0.1 --directory _site
```

Opening `_site/index.html` straight from the folder works too.

Env: `GITHUB_TOKEN` (required; read access to public data is enough),
and `TARGET_REPO` (default `valkey-io/valkey-search`).

## One-time deployment setup (repository admin)

The workflow file alone does not publish anything. A repository admin has to:

1. Set **Settings > Pages > Build and deployment > Source** to **GitHub Actions** (`gh api -X PUT repos/<owner>/<repo>/pages -f build_type=workflow`, or `POST` to create Pages if it is not enabled).
2. Make sure the `github-pages` environment allows the branch that runs the workflow (the default branch; plus the trial branch while it has a push trigger): **Settings > Environments > github-pages > Deployment branches**.
3. Run the workflow once (**Actions > PR Review Dashboard > Run workflow**) and open the `page_url` the deploy job prints.

GitHub runs `schedule` and `workflow_dispatch` only from the default branch, and disables scheduled workflows after 60 days without repository activity.

## Data sources

- Open PRs: GraphQL, from `TARGET_REPO`. Nested lists per PR: 30 review requests, the newest 100 reviews, the first 100 comments (where the auto-assign comment is) and the newest 50, the newest 100 review-request events, the newest 10 commits (date, author login, parent count; used only to see who answered a review), and the head commit (its date, its author's GitHub login, its parent count, its check rollup and the rollup's counts of check runs and status contexts by state).
- Reviewer pools: `.github/reviewer-pools.json` in `TARGET_REPO` (an object with `firstPass` and `maintainers`, each a list of non-empty logins). Some slips are repaired, each with a warning in the log, and the pools are still used: surrounding whitespace is stripped from a login; a login listed again, in the same list or the other one, is dropped after its first occurrence, so a login in both lists counts as first-pass; two logins that differ only in letter case are both kept, because matching against reviewers is exact-case. If the file does not exist (HTTP 404), or its content is unusable (base64 that is invalid once ASCII whitespace is removed, bad JSON, not an object, a missing key, a value that is not such a list, a login that is empty or only whitespace), the run still publishes: everyone is listed as "Not in a pool", a warning is logged and the page shows a note. Any other failure reading it (5xx after retries, 403, 429, network error, timeout) fails the run, so the last good page stays up.

If a PR has more items than one of these lists holds, it is marked **partial data** on the page. Today that happens only for review-request events (four PRs with over 100); the newest 100 are kept, so only a request older than all of them would be missed, and that person's wait then falls back to their auto-assign comment or shows as unknown.

## Definitions

These definitions are this dashboard's own. They are not kept in step with any other reviewer report or script in the repo, so counts elsewhere can differ. A change to a definition needs a test.

- **Bots**: an account GraphQL types as `Bot`, any login ending in `[bot]`, or a login containing `coderabbit`, `greptile`, `sonarcloud`, `codecov`, `dependabot` or `github-actions` (apps such as `greptile-apps` that GraphQL reports without the suffix). Bots are excluded from reviewers, from "no human review" and from idle.
- **Reviewers of a PR**: currently requested reviewers plus anyone who has submitted a review, minus the author.
- **Auto / manual**: auto if the person is named in a `**First Pass Reviewer: @x**` or `**Maintainer Reviewer: @x**` line of a comment on the PR (the marker must start the line, so a quoted `> **...` copy does not count), otherwise manual. Such a comment counts only when its author is a GraphQL `Bot` or has `authorAssociation` OWNER, MEMBER or COLLABORATOR, so an outside commenter cannot change auto/manual, pool or stage.
- **Pool**: first-pass or maintainer from a counted auto-assign comment, otherwise from `reviewer-pools.json`; anyone else is "Not in a pool".
- **Status**: the person's standing review: their latest review that is not a comment (approved, changes requested, dismissed), or their latest comment review when they have no other; otherwise pending. An approval followed by a comment stays Approved. GitHub dismisses a review by changing that review's own state to DISMISSED and keeps its original time, so a later approval outranks it; when the dismissed review is the person's latest non-comment review, their status is pending. This is the page's rule; GitHub's own `latestOpinionatedReviews` is not read.
- **Reviewed**: status is Approved.
- **Awaiting**: on the person's queue and not Reviewed. An approver who is re-requested is not counted as awaiting; their review pill reads "approved, re-requested".
- **Requested now**: awaiting and currently listed by GitHub as a requested reviewer. This matches the "review requests on GitHub" link.
- **Wait (days)**: for requested-now rows only, days since the person's latest review-request event; if none was read, since their own auto-assign comment (first-pass and maintainer comments are tracked separately); otherwise unknown. Oldest and median wait use awaiting, requested-now, non-draft rows with a known date only; the "no request date" count is the same rows without one. The wait shows in the review pill's tooltip and in each person's oldest and median wait.
- **Age**: days since the PR was opened.
- **Idle (human activity)**: days since the latest of: the PR's creation, a non-bot review, a non-bot comment, or the head commit's commit date. Creation and the head commit count whoever the author is, so a PR opened by an automation account that is not recognised as a bot (for example `valkeyrie-ops`) is idle from its creation or latest commit like any other. Idle is therefore never more than age.
- **Idle ranges (page)**: each open PR is in exactly one of 7 days or less, over 7 to 14, over 14 to 30, over 30 days (`idleHumanRanges` in `data.json`), compared before rounding, so the ranges add up to the open count; a PR idle exactly 7.0 days is in "7 days or less". The cumulative counts idle over 7, 14 and 30 days stay in `data.json` as `idleHuman`, and the panel caption shows "more than 14 days". "Over 30 days" equals the cumulative over-30 count.
- **Commit author** (head and recent commits): the GitHub login of the commit's author; when GitHub cannot link the commit to an account, the PR author. A reviewer who pushes a commit is therefore not "someone else active".
- **Last activity**: who (the author, or a login) and what (opened, commit, comment, review) of the latest human activity that sets Idle. On an exact time tie the order is opened, review, comment, commit.
- **Status** (the last column of every PR table; `stage` and `approvals` in `data.json`): one turn pill that says who acts next, then a tag for each kind of current approval. Pills may stack in the cell, as in Checks.
  - **Human reviewer**: a reviewer of the PR (see above), so never a bot or the author, in either pool or none.
  - **Feedback**: a human reviewer whose standing status is commented or changes requested. Its time is that reviewer's newest review. A reviewer whose status is approved gives no feedback, even if they commented after approving. A plain PR comment (not a review) is not feedback, and the page says so in the turn tooltips, the legends and the "needs first review" card: a review without an approval says there is more to do, while a plain comment is too vague to read as feedback. The rule is in one place, `feedback_times()` in `generate.py`.
  - **Current approval**: a standing approval with no non-merge commit later than it, among the newest 10 commits read (commit date, compared on timestamps). A merge commit (two or more parents) does not make an approval stale. Any other approval is **stale**: it gives no tag, and that reviewer's pill reads "approved, stale" in the muted colour in every reviewer pill (their own column, Other reviewers, the Reviewers column and Author View), with when it was given and "code changed since" in its tooltip (`staleApproval` on the reviewer row).
  - **Author active after X**: a comment or review by the PR author, or a non-merge commit by them among the newest 10 commits read (a commit with no linked GitHub user counts as the author's), strictly later than X.
  - **Turn** (`stage`), the first rule that applies:
    1. **Draft** (`draft`): the PR is a draft. The author acts.
    2. **Waiting on merge** (`merge`): a maintainer-pool reviewer has a current approval, no human reviewer's standing status is changes requested (whatever its date), and no feedback is later than the latest current maintainer approval. A maintainer who approves after another reviewer's comment has accepted the PR as it stands. Whoever merges acts; CI and conflicts stay in Checks.
    3. **Waiting on author** (`author`): there is feedback, and the author has not been active after the newest feedback.
    4. **Needs first review** (`first`): no human has reviewed the PR. This is exactly the "no human review (non-draft)" count.
    5. **Waiting on reviewer** (`reviewer`): everything else: the author answered the feedback, the code changed after the approvals, or only a non-maintainer approved.
  - **Approval tags** (`approvals`, in this order): **✓ maintainer** (`maintainer`), **✓ first pass** (`first-pass`), **✓ reviewer** (`reviewer`, a human reviewer outside both pools): a reviewer of that pool has a current approval. A PR can have several tags and any turn. The tag's tooltip names who approved and how long ago, and ends "No commits since, apart from merge commits (such as merging the base branch in)." Each reviewer row says which tag their approval gives (`approvalTag`, `null` when none). When the pools file is unavailable, every current approval shows as ✓ reviewer, so no PR is Waiting on merge, and the page's pools note says so.
- **No human review**: non-draft PRs with no review from a non-bot, non-author account.
- **CI pills**: describe GitHub's check rollup for the head commit, not each check: CI passing (rollup SUCCESS; a rollup of only skipped checks is also SUCCESS), CI failing (FAILURE or ERROR), CI running (PENDING or EXPECTED), no CI (no rollup). A failing pill shows N unsuccessful checks: check runs in FAILURE, TIMED_OUT, CANCELLED, STARTUP_FAILURE or ACTION_REQUIRED plus status contexts in FAILURE or ERROR, read from the rollup's counts by state; its tooltip says "N checks failed, timed out, were cancelled or need action". When every unsuccessful check is ACTION_REQUIRED (for example DCO), the pill reads **CI needs action (N)** instead (`checksNeedAction`); the PR still counts as failing CI in the cards and the filter.
- **Failing CI**: the head commit's status rollup is FAILURE or ERROR. **Merge conflict**: `mergeable` is CONFLICTING; UNKNOWN (GitHub still computing) shows as "merge check pending" and is not counted.
- **Overlaps**: the top cards are separate counts, so one PR can be in several. Failing CI and merge conflicts overlap; both cards show how many PRs are in both (`failingAndConflict`). Drafts, needs first review and the three "waiting on" cards are turns: they never overlap and add up to the open count. The two ✓ cards count approval tags (`summary.approvalTags.maintainer`, and `summary.approvalTagsFirstPassOrReviewer`, PRs with ✓ first pass or ✓ reviewer), which a PR can have with any turn; the second card says how many of its PRs also have ✓ maintainer (`approvalTagsMaintainerAndOther`). The "PRs by whose turn" panel has one bar per turn, adding up to the open count, and its note gives each tag's count (`summary.approvalTags`). Idle ranges do not overlap.
- **Filters (All open PRs)**: "Any turn" or one turn; "Any approvals", one tag, or "No current approval" (no tag). The Status column sorts by turn in rule order, then by the strongest tag (✓ maintainer, ✓ first pass, ✓ reviewer, none), then PR number; the first click sorts in rule order, the next reverses it.
- **Failing / conflicted (per person)**: awaiting rows whose PR is failing CI or has a merge conflict.

### Expanded reviewer rows

Each expanded reviewer's table uses the same columns, cell code and header style as the All open PRs table (one shared row helper, `prCells` in `shared.js`), with two per-reviewer columns in the middle:

`PR | Title | Author | Age | Idle | <login>'s review | Other reviewers | Checks | Status`

- **PR, Title, Author, Age, Idle, Checks, Status**: exactly as in All open PRs. The title shows the partial-data pill; a draft shows the Draft turn.
- **<login>'s review** (the column named after the reviewer, for example "Aksha1812's review"): one pill in the Reviewers-column style with this person's status, the same short label the Reviewers column uses: not reviewed, commented, changes requested, approved or dismissed, plus ", re-requested" when GitHub lists them as requested now and that request (latest request event, or their auto-assign comment when no event was read) is later than their latest review. Its tooltip: the standing review and its time ("Not reviewed yet", "Commented N d ago", "Changes requested N d ago", "Approved N d ago", or "Review dismissed (submitted N d ago)" / "Review dismissed": the query reads when a dismissed review was submitted, not when it was dismissed); the request ("requested N d ago", "re-requested N d ago", "requested N d ago, not after their latest review" when GitHub still lists them but the request is not later than their latest review, "requested, date unknown", or "not requested now" when GitHub does not list them as requested now); then auto-assigned or assigned manually.
- **★ (star)**, only after this reviewer's pill in the column named after them (not in All open PRs, Other reviewers or Author View): the PR author pushed a commit or commented (including replies in review threads, which GitHub records as a review by the author) after this reviewer's latest review of any kind, by the "author active after" rule above (a non-merge commit among the newest 10 commits, a comment, or a review; a commit with no linked GitHub user counts as the author's; strictly later, so the same second does not count). No star on a draft, before their first review, or when their standing review is dismissed. A re-requested reviewer gets the star the same way. Its tooltip names the latest kind ("author pushed 2d ago, after this review", "author commented 5h ago, ...", "author replied in a review thread ...") and the latest of each other kind ("also pushed 3d ago"); "pushed" uses the commit date, which a rebase or amend renews. It has the accessible label "new author activity since this review". `data.json` reviewer rows: `newAuthorActivity` (true when starred), `newAuthorActivityKind` (`commit`, `comment` or `review`), `newAuthorActivityAt`, and `newAuthorActivityAlso` ([kind, time] of the latest of each other kind, newest first). The per-reviewer table keeps its order (awaiting first, longest wait first); starred rows are not moved.
- **Other reviewers**: the Reviewers-column pills for every other reviewer of the PR; "none" when there is no other.

- **Durations**: every age, idle time, wait and "N ago" on the page is the exact time since the event as of the page's generation time (`generatedAtIso`, the "Generated" line, not the reader's clock), cut down to a whole hour under a day ("4h"; "<1h" under an hour, or when the event is later than the generation time), then to a whole day ("1d", "120d"); never with a decimal point. 1.42 hours shows "1h", 22.82 hours "22h", 1.97 days "1d". The page computes it from the event timestamps in `data.json`; medians and the oldest wait come from exact fields in seconds (`medianAgeSeconds`, `oldest.ageSeconds`, `medianIdleHumanSeconds`, `oldestWaitSeconds`, `medianWaitSeconds`). The `...Days` fields in `data.json` are rounded to 0.1 day and are not used for the printed durations.

### Author View

One expandable row per author with at least one open PR, bots and automation accounts (by the Bots rule above, for example `valkeyrie-ops`) included. A bot's name is not linked to a GitHub profile and its row has no GitHub search link, as in the Author column of All open PRs. Above the list, a search box filters by author login (substring, any letter case) and every column heading sorts with the same helper as All open PRs (`sortable` in `shared.js`): the first click sorts numbers largest first and text A to Z, the next flips it. Default order: most open PRs first, then login (case-insensitive). The sort headings are hidden on narrow screens (under 760 px), like the reviewer header row, so the list keeps its default order there.

Summary columns, in this order, each from `authors` in `data.json`:

- **Open PRs** (`open`): the author's open PRs, drafts included.
- **Waiting on author** (`waitingOnAuthor`), **Waiting on reviewer** (`waitingOnReviewer`), **Needs first review** (`needsFirstReview`), **Waiting on merge** (`waitingOnMerge`): the author's PRs with that turn (see Status). Waiting on author comes first because it is the author's own to-do.
- **Drafts** (`drafts`): open PRs that are drafts (the Draft turn).
- **Failing / conflicted** (`failingOrConflict`): PRs failing CI or with a merge conflict; a PR with both counts once. `failing` and `conflicts` hold the two counts on their own (the expanded row's first line shows them).
- **Oldest** (`oldestAgeSeconds`, PR `oldest`) and **Median age** (`medianAgeSeconds`): time since the author's oldest open PR was opened, and the median over all their open PRs, drafts included; exact seconds as of `generatedAtIso`, printed like every duration.

**Overlaps**: Waiting on author, Waiting on reviewer, Needs first review, Waiting on merge and Drafts are the five turns, so they never overlap and add up to Open PRs. Failing / conflicted can overlap any of them, drafts included. Each PR has one author, so the authors' Open PRs add up to the open count.

**Filters**: beside the login search, a turn filter and an approval-tag filter (as on All open PRs) keep only the PRs that match in each author's table, and only the authors who have one. Every summary heading, the turn counts included, sorts with the shared helper.

Expanded rows: `PR | Title | Age | Idle | Reviewers | Checks | Status`, oldest PR first (`prs`, PR numbers), built from the same shared cells as All open PRs (`prCells`, `reviewerCell`) without the Author column.

### In data.json only (not shown on the page)

`move` / `moveWhy` (whose move it is), `lastHuman` (who and what the latest activity was), and the activity fields `authorActiveDays`, `othersActiveDays`, `ownActiveDays`, `activeAfterAuthor`, `mergeSinceReview` stay in `data.json` for later reminder work. Their definitions:

- **Next move** (`move`, `moveWhy`), first rule that applies:
  1. Approved and GitHub lists them as requested with a request later than their latest review: **Author** ("draft") on a draft, otherwise **Reviewer**, "re-requested after their review"; counts still treat it as approved. Every other approval: **No action** ("approved"; `move` is `done` in `data.json`), including an approval still listed with a request that is not later than it or whose time was not read. So No action means: they approved and, as far as the data shows, were not re-requested after that.
  2. Draft PR: **Author**.
  3. Requested now with no review yet: **Reviewer**. Requested now and the request (latest request event, or the auto-assign comment when no event was read) is later than their latest review: **Reviewer**, "re-requested after their review". Requested now but the request is not later than their latest review, or its time is unknown: **Unclear**, "commented; GitHub still lists them as requested" (or "changes requested; ...", "review dismissed; ..." for a dismissed review, "reviewed; ..." otherwise). GitHub keeps a request pending after a COMMENTED review, so a current request plus a review is not by itself a re-request.
  4. Changes requested, not requested now: the author was active (a comment, a review, or a non-merge commit they authored among the newest 10 commits) after the person's latest review: **Reviewer**, unless the person's own latest non-merge activity (comment, review or commit) is later than the author's latest one, compared on timestamps, which is **Unclear**, "author answered, then this reviewer was active again"; only others were active: **Unclear**; others (anyone but this reviewer) added only merge commits since the review among the newest 10 commits read: **Unclear**, "since their review, others added only merge commits (last 10 commits read)"; nobody else was active: **Author**, "nothing from anyone else since their last review" (this reviewer's own activity, including their own merge commit, does not count as anyone else's).
  5. Commented, not requested now: **Unclear**, with "PR active since", "commented, not re-requested; since then others added only merge commits (last 10 commits read)" or "commented, not re-requested, nothing from others since".

  A commit with two or more parents (`parents.totalCount`; the query does not read which branch was merged) is a **merge commit**. The head commit, merge or not, still sets Idle and `lastHuman` (kind `merge`). For who answered a review (`authorActiveDays`, `othersActiveDays`, `ownActiveDays`) the generator reads the newest 10 commits and skips merge commits, so a real commit pushed just before a merge head still counts. A commit older than those 10 is not seen. `mergeSinceReview` is true when, among those 10, others (anyone but the row's reviewer) made at least one merge commit after the person's latest review and no non-merge commit; the reviewer's own commits do not affect it.
  6. Anything else (a dismissed review, not requested): **Unclear**.
- **Last activity** (`lastHuman`): who (a login; `isAuthor` when it is the PR author) and what (opened, commit, merge commit, comment, review) of the latest human activity that sets Idle. A commit's time is its commit date, not its push time.
