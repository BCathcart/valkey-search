# Backport Tracking

A static page (`<out>/backports/index.html`, with `<out>/backports/data.json`
beside it) that shows, per release branch of
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search), which
merged PRs the bot suggested or a maintainer marked for backport, how far each
has got, and what was backported recently.

## How backporting works

The page shows these four steps at the top, one short sentence each with the
state pills that belong to each step, and this full text in a collapsed
"Details and exceptions" block right under them (`#how` lands there). Last
checked 2026-12-10 against [valkey-ci-agent](https://github.com/valkey-io/valkey-ci-agent)'s
[`docs/backport.md`](https://github.com/valkey-io/valkey-ci-agent/blob/main/docs/backport.md),
`scripts/backport/eligibility.py`, `mark_done.py` and `repos.yml`, and this
repository's `BACKPORTING.md`. The process is new and may change.

1. After a PR merges into main, the bot (`valkeyrie-ops`) may comment on it with the release branches it thinks the fix applies to. It looks once a day at PRs merged in the last seven days, comments only when it is highly confident, and adds nothing to a board itself.
2. A maintainer decides: they add the PR to that release's project board with Status "To be backported". That status is the only thing the automated sweep acts on. A maintainer can also backport one PR to one branch at once with the bot's `manual-backport.yml` workflow (it needs write access to valkey-ci-agent; `BACKPORTING.md`, "Manual backports").
3. The bot cherry-picks marked PRs onto `agent/backport/sweep/<release>` and opens or updates one "[backport] Backport sweep for <release>" PR into the release branch. It runs daily and from a poller that starts a new sweep only when none is open for that release. The sweep PR's body lists what was Applied, Skipped or Needs attention. A maintainer reviews and merges it.
4. Once the PR's commits are on the release branch, a bot job changes its board status from "To be backported" to "Done", usually within the hour. It checks the branch itself, so a backport cherry-picked by hand or made with the manual workflow turns Done too.

A release board is the GitHub project board of one release branch in the
valkey-io organisation. A PR is on the board when a maintainer added it there;
its **board status** is the value of the board's Status field ("To be
backported", "Done" or another value).

The page reads the bot's comments (step 1), each PR's board status on each
release board (steps 2 and 4) and the sweep PRs and their bodies (step 3). It
does not read the release branches, so a board status set to Done by hand
counts as backported too. A backport made with the manual workflow is seen only
through its board status.

States and steps: suggested is step 1; waiting is step 2; in open sweep, needs
attention, skipped and sweep merged are step 3 (sweep merged is step 3 done,
step 4 not yet); backported is step 4. Source not merged, not marked, reverted
and sweep closed fit no step and are explained only in the legend.

Window: the bot's comments are read on PRs merged into the default branch in
the last 120 days (`WINDOW_DAYS`) and on every older PR that has board status
"To be backported" or that a sweep tracks. Suggestions on PRs merged more than
120 days ago are not shown unless a board or a sweep tracks them. The page
states the window in the small note under the per-release tables.

Details the page relies on:

- The comment (`render_comment` in `eligibility.py`) starts with the line `<!-- valkey-ci-agent:backport-eligibility -->`, then `This PR looks eligible for backport to `1.2`, `1.1` and `1.0`.` (one name, or "a, b and c"), then an optional quote, optional per-release bullets and a footer naming the boards.
- The bot compares Status case-insensitively; boards 1.0 and 1.1 spell it "To Be Backported".
- A sweep body has up to three tables: **Applied** (`| Source PR | Title | Detail |`), **Skipped** (`| Source PR | Title | Reason |`, no net change on this branch) and **Needs attention** (`| Source PR | Title | Outcome | Reason |` inside a `<details>`, for example `skipped-conflict`). The open sweep's body is rewritten on each run and keeps earlier rows.
- A sweep is reverted with GitHub's Revert button: a PR from `revert-<N>-agent/backport/sweep/<release>` into `<release>`.

Release boards (from `repos.yml`): 1.0 = project 36, 1.1 = 34, 1.2 = 58, 1.3 = 69. The "Valkey-search 2.0" board (project 105) is not in `repos.yml`, so the bot does not sweep it and this page does not read it. A release the bot names that has no board here still gets rows ("suggested", tooltip "no board is configured for this release").

## Files

- `generator/backports.py`: fetches the data (`fetch_raw()`) and builds the page data (`build()`, an ordered list of steps: `read_sweeps`, `read_reverts`, `read_suggestions`, `read_boards`, `classify`, `source_rows`, `open_sweep_rows`, `recently_backported`, `per_release`), then writes `backports/index.html` and `backports/data.json`. The rules: `tracked_pairs()` (which pairs are tracked), `pair_state()` (the state of a pair), `board_problem()` (whether a board's Status data can be used); the release boards are `BOARDS`, the two board status values the bot acts on `MARKED_LABEL` and `DONE_LABEL`. Python 3 standard library only; imports from `generator/generate.py` the HTTP and GraphQL helpers, `parse_ts`, `is_bot`, `fetch_pools`, `shape`, `PR_FIELDS` and `write_page`, so open sweep PRs get exactly the cells of Review Tracking. Where to change what: the Change guide in [`README.md`](README.md).
- `pages/backports.html`: the page template (one `/*__DATA__*/null` placeholder). It loads the site's `../assets/shared.css` and `../assets/shared.js` (with the same `?v=<content hash>` as the other pages, through `generate.version_assets`), so the look, the navigation, `esc`, `since`, `dur`, the sort helpers and the PR cells are the ones of the other pages. Its own styles are in `pages/shared.css` under "Backport Tracking".
- `tests/test_backport_parsing.py` (sweep bodies and format drift, sweep and revert detection, the eligibility comment, renamed board fields and options), `tests/test_backport_states.py` (every state rule, which pairs are tracked), `tests/test_backport_build.py` (the build with and without the boards, the comment window and the older tracked PRs, the release boards) and `tests/test_backport_pages.py` (the page script's release summaries, per-release and All releases tables, the four steps and their details, tooltips and fold, the absence of the word "card", run in node on the shared fake DOM with `shared.js` loaded first, and the Home page's backports number against the rows of this page's per-release tables). The test data builders are in `tests/helpers.py`; the tests use their own release boards (`TEST_BOARDS`), so adding a release to `BOARDS` changes no fixture.

## Run locally

```sh
python3 -m unittest discover -s .github/pr-dashboard/tests
GITHUB_TOKEN=$(gh auth token) PROJECT_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generator/backports.py --out _site [--raw raw.json]
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/generator/generate.py --out _site
```

Run `backports.py` first: `generate.py` then reads `_site/backports/data.json` and puts this page's numbers on the Home page (see `README.md`, "Site").

Env: `GITHUB_TOKEN` (required), `TARGET_REPO` (default `valkey-io/valkey-search`), `PROJECT_TOKEN` (optional: the token that reads the project boards; missing or empty means the boards are not read and the page says so, "no PROJECT_TOKEN was given to this run"). `--raw` also writes every API answer the page was built from, for recounts.

## Token for the project boards

The boards are organisation Projects (v2). GitHub's documentation says the
workflow's `GITHUB_TOKEN` "is scoped to the repository level and cannot access
projects" ([Automating Projects using Actions](https://docs.github.com/en/issues/planning-and-tracking-with-projects/automating-your-project/automating-projects-using-actions)).
Reading them unattended needs a GitHub App installed in the valkey-io
organisation with read access to organisation projects (its installation token
made with `actions/create-github-app-token`), or a personal access token with
`read:project`; either goes in as `PROJECT_TOKEN`. An organisation owner has to
create or install it. The workflow passes the repository secret `PROJECT_READER`
as `PROJECT_TOKEN` to this step only; upstream needs its own secret (an
organisation GitHub App token with "Organization projects: read").

Without such a token the run still publishes: no `PROJECT_TOKEN`, an empty one, or a board read that is refused
(HTTP 401 or 403, a GraphQL error of type FORBIDDEN, INSUFFICIENT_SCOPES or
NOT_FOUND, "not accessible", or no project returned) logs a warning and the
page says at the top that it shows only the bot's comments and the sweep PRs:
it cannot see "To be backported" or "Done", so no row is called waiting or
backported, and the release summaries drop those lines. Any other failure (5xx
after retries, network, another GraphQL error) fails the run so the last good
page stays up.

## Format drift

The bot's formats may change. These log a warning and show a note at the top of the page instead of silently losing rows:

- **Board**: the board has no single-select field named "Status"; its Status field has no option equal to "To be backported" or no option equal to "Done" (case-insensitive, read from the field's options, so a renamed option is caught even while PRs on the board still hold a known value); every PR's board status is empty (`fieldValueByName(name:"Status")` returns null when the field is missing or renamed); or no PR on the board has board status "To be backported" or "Done". That board is not used: its release gets no waiting or backported rows, no line or tooltip states a board status, and the note names the board and the reason.
- **Sweep body**: an unknown `## ` heading, table rows under Applied, Skipped or Needs attention whose first cell is not `#<number>`, every line in a known section with `#<number>` text outside a table row, whether or not the section's other rows parse (for example rows turned into a list, all of them or some); such a PR is not counted, or a non-empty body with none of the three sections. The note names the sweep PR. A known section with no rows and no `#<number>`, a blank line, or prose without `#<number>` is valid.
- **Eligibility comment**: a comment by the bot that has the marker but whose second line is not the sentence above; a comment by the bot that says "eligible for backport" but has no marker (the marker was renamed or dropped); or a source PR with more than 100 comments, where an older comment could name more releases (not said when the comments read already name every release; never for sweep PRs). The note names the PR.
- **Search cap**: the merged-PR search found more than 1000 PRs (GitHub returns at most 1000).

## Data sources

- Eligibility comments: found the way the bot finds PRs (`eligibility.py`: merged into the default branch in a time window): the GraphQL search `repo:<repo> is:pr is:merged base:<default branch> merged:>=<today - 120 days>`, 50 PRs per call, each with its last 100 comments; then the same comments of every older PR a sweep body lists or that has board status "To be backported", read by number, 40 per call. A search `commenter:app/valkeyrie-ops` is not used: on 2026-12-10 it returned 3 of the 11 PRs that carry the comment. A comment counts only when its author is the bot (`Bot`, login `valkeyrie-ops`) and it has the marker; a person's comment with the marker is ignored. Two such comments on one PR give the union of their releases.
- Sweep PRs: search `repo:<repo> is:pr in:title "Backport sweep for"`, kept only when the head is `agent/backport/sweep/<base>`, the author's login starts with `valkeyrie-ops` and the title starts with `[backport] Backport sweep for `.
- Reverts: search `is:pr is:merged in:title "Revert" "Backport sweep for"`, kept when the head is `revert-<N>-agent/backport/sweep/<base>` and N is a sweep into that base.
- Boards (optional): every item of each board, kept when it is a PR of `TARGET_REPO`; its Status value and when that value was last set (`updatedAt` of the field value).
- Source PRs: title, author, state, merge time and base branch, from the board item or read by number.
- Open sweep PRs: read by number with Review Tracking's PR query and shaped by its `shape()`, with the reviewer pools, so the Status cell (turn pill and approval tags) follows the same rules as on Review Tracking.
- Default branch: one small query (`defaultBranchRef`).
- Cost: the footer and `apiCalls` give the API requests of the run: 1 default branch, the sweep and revert searches (one per 50 results), one per 100 items of each board, one per 50 merged PRs in the window, one per 40 older tracked PRs, one per 40 source PRs not on a board, one per 40 open sweeps, and 1 REST read of the reviewer pools. On 2026-12-10 a run made 22 calls with the boards and 17 without them (it made 16 before the merged-PR window replaced the `commenter:` search).

## Which pairs are tracked

The rule is `tracked_pairs()` in `backports.py`, used both to read the comments of older PRs and to make the rows. One row per (source PR, release) pair that the bot's comment names, that is on that release's board with board status "To be backported", or that a sweep body lists. Board status Done alone does not add a row: the boards also hold PRs that were simply part of the release (`perRelease.<release>.doneOutOfScope` counts them). A PR merged into a sweep branch (base `agent/backport/sweep/...`) is a fix to that sweep, not a backport: it is listed apart under the per-release tables and in its open sweep's Source PRs cell, and counted nowhere.

## States (one per pair)

A pair is **backported** only when its board status on that release's board is "Done". First rule that applies (`pair_state()` in `backports.py`, one numbered return per rule; `STATES` holds the states in display order):

1. **backported** (not in the tables, grey in All releases; see Recently backported): the board status is Done. When the only sweeps that listed it were closed without merging, the Recently backported row says "only in closed sweep #N" and its tooltip says the page cannot say the code is on the branch (for example #864 and #936 on 1.3, whose sweep #1761 was closed as "should not be backported").
2. **in open sweep #N**: under Applied in the release's open sweep PR.
3. **sweep merged**: under Applied in a merged sweep that was not reverted, and the board status is not Done (the Done step has not run yet, or the PR is not on the board); **reverted** when every such sweep was reverted.
4. **needs attention** / **skipped**: under Needs attention / Skipped in the open sweep.
5. **waiting**: the board status is "To be backported" and no sweep has it; **source not merged** when GitHub reports the source PR as open or closed without merging (the bot cherry-picks merged PRs only).
6. **not marked**: on the board with any other board status (state key `other-status`).
7. **sweep closed**: under Applied only in a sweep closed without merging.
8. **needs attention** / **skipped** from a merged or closed sweep.
9. **suggested**: only the bot's comment names this release; the PR is not on the board (or the board is not read or not configured). It stays until the PR is added to the board or a sweep lists it.

Without the boards, rules 1, 5 and 6 cannot apply.

## Page

- **Notes** at the top: boards unreadable or not used (format drift), and sweep bodies or comments that did not parse.
- **How backporting works** (`#how`), right under the title: the four steps side by side on wide screens and stacked on narrow ones, each numbered with who acts (Bot; Maintainer; Bot, then a maintainer; Bot), a short title, one sentence and the state pills of that step (see "States and steps" above). Under them, collapsed, "Details and exceptions": the full text of the four steps, what a release board is, with each board linked, and what the page reads.
- **Not backported yet (board status not Done)**: the heading over the tables, then one line saying how the tables add up ("46 (source PR, release) pairs: 4 in 1.3, 17 in 1.2, 13 in 1.1 and 12 in 1.0, one table per release below, which together hold all 46. All releases has one row for each of the N source PRs among them."). When some boards were read and others not, the heading reads "Not backported yet (board status not Done), plus every tracked pair of <releases> (board not read)" and the line under it says the page cannot say which of those pairs are Done; the Home page uses the same words in its tooltip. With no board read the heading is "Tracked backports (boards not read)". The legend says what each state means and, for needs attention, reverted and sweep closed, what a maintainer does next (from the bot's `docs/backport.md`: backport by hand or with `manual-backport.yml`; set its board status to "To be backported" so the next sweep picks it up), and what a release board is.
- **Filters**, once for every table: text (`#number`, title, author) and state. Every table's count follows them ("N of M source PRs", "N of M pairs"); the filter bar's count gives the pairs and the source PRs shown.
- **All releases**, first: one row per source PR with at least one pair not backported yet. Columns: PR, Title, Author, Merged (time since it merged into main; "not merged" otherwise), then one column per release, newest first, with that pair's state pill (the same pill and tooltip as in the release's table); "backported" in grey when the pair is backported; empty when the PR is not tracked for that release. A state filter keeps the PRs that have a pair in that state. A release column sorts by the state's rule order, backported after the states and empty cells last.
- **Per release**, newest first (1.3, 1.2, 1.1, 1.0): the release name with a link to its board, the release summary (the number of pairs in each state; lines with 0 are left out except waiting and in open sweep; the lines "of these, Done in 30d" and "of these, only in a closed sweep" are part of "backported (board status Done)"; with the board read the suggested line reads "suggested, not on the board" and the merged line "sweep merged, board status not Done"; when the board was not read they read "suggested" and "sweep merged", their tooltips say the board was not read, and the backported lines become "board not read"), then a table of that release's pairs not backported yet: PR, Title, Author, Merged, State (pill; tooltip has the sweep, the bot's outcome and reason, whether the bot suggested it, and the board status). A release with nothing outstanding says "Nothing outstanding: every tracked pair of <release> has board status Done." (or "No tracked pair for <release>.") and shows no table. The tables together hold exactly the pairs counted in `overview.unfinished`. A small note under them says how the release summaries count (a PR for two releases counts once in each) and gives the comment window. Then: fix PRs into a sweep branch.
- **Sorting**: every column of every table, with the shared rule (first click: numbers largest first, text A to Z; next click flips it). Default: most recently merged first.
- **Open sweep PRs**: PR, Release, Title, Age, Idle, Reviewers, Checks, Status exactly as on Review Tracking (turn pill and approval tags through the shared `stageCell`), plus Source PRs (counts of Applied, Needs attention and Skipped rows in its body, and fix PRs into the sweep branch).
- **Recently backported**: pairs whose board status was set to Done in the last 30 days, and, whatever their age, Done pairs whose only sweeps were closed unmerged (so that caveat never leaves the page), newest first. The newest 20 rows show; the rest are behind one "Show N more" button. PR, Title, Author, Target release, Set to Done (time since the board status was last set), Sweep (the merged sweep that listed it under Applied, "only in closed sweep #N", or "none listed").
- **Durations**: as on Review Tracking, from timestamps against `generatedAtIso`: whole hours under a day, then whole days.
- Links: only `https://` URLs from the data are put into an `href`.

## data.json

`build()` writes these keys, and `main()` then adds `apiCalls` (the API requests of the run): `generatedAtIso`, `windowDays`, `windowFrom` (the merged-PR window), `defaultBranch`, `recentShown`, `overview` (what the Home page shows: `pairs`, `unfinished` (the rows of the per-release tables added up), `suggested`, `anyBoardRead`, `boardsRead`, `unreadBoards`, `releases`, `openSweeps`), `boardsRead` (every board read and usable), `boardError`, `boardProblems` (`{release: reason}`), `sweepWarnings`, `eligibilityWarnings`, `eligibilityPRs` (PRs whose comments were read), `eligibilityWindowPRs` (of these, merged in the window), `eligibilityExtraPRs` (older tracked PRs), `suggestedPRs`, `processChecked`, `releases`, `perRelease.<release>` (the release summary: `states` counts (state keys as in States; `other-status` is not marked), `boardRead`, `boardProblem`, `marked`, `suggested`, `doneOutOfScope`, `openSweeps`, `mergedSweeps`, `closedSweeps`, `revertedSweeps`, `recentBackported`, `closedOnlyBackported`, `project`, `boardUrl`), `rows` (one per pair: `number`, `release`, `title`, `author`, `mergedAt`, `sourceState`, `base`, `state`, `sweep`, `revert`, `outcome`, `detail`, `marked`, `boardStatus` (the PR's board status on that release's board, `null` when the board was not read, empty when the PR is not on it), `boardStatusAt` (when it was last set), `boardRead`, `suggested`, `closedOnly`, `listedIn`), `sweepFixes` (same fields), `openSweeps` (Review Tracking PR objects plus `release`, `applied`, `fixes`, `attention`, `skipped`), `recent` (`number`, `release` of rows), `sweeps` (every sweep with row counts), `reverts`.

## Not tracked

The page does not read git history, so a PR that neither the bot's comment, board status "To be backported" nor a sweep names is invisible, and a board status set to Done without the change on the branch still counts as backported. The `backport` label on a source PR is not read: the bot does not act on it. An open "[backport][validation failed] Backport sweep for ..." PR is not counted as a sweep.
