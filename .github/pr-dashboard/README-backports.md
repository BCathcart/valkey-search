# Backports dashboard

A static page (`<out>/backports/index.html`, with `<out>/backports/data.json`
beside it) that shows, per release branch of
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search), what is
marked to be backported, what is in an open backport sweep PR, what the bot
could not apply, and what was backported recently.

## How backports work here

Backports are made by [valkey-ci-agent](https://github.com/valkey-io/valkey-ci-agent)
(see `BACKPORTING.md` and the agent's `docs/backport.md`), which runs as the
GitHub App `valkeyrie-ops`:

1. A maintainer adds a merged PR to the release's organisation project board and sets its **Status** to "To be backported" (the agent compares it case-insensitively; boards 1.0 and 1.1 spell it "To Be Backported"). The board is the only mark the agent acts on; the `backport` label is put on the sweep PRs the agent opens.
2. A daily sweep (09:00 UTC) and an hourly poller cherry-pick the marked PRs onto `agent/backport/sweep/<release>` and open or update one PR "[backport] Backport sweep for <release>" into `<release>`. While a sweep PR is open the poller leaves the branch alone.
3. The sweep PR's body has up to three tables: **Applied** (`| Source PR | Title | Detail |`, the cherry-picks on the branch; Detail says when Claude resolved conflicts or ported tests), **Skipped** (`| Source PR | Title | Reason |`, no net change on this branch) and **Needs attention** (`| Source PR | Title | Outcome | Reason |` inside a `<details>`, for example `skipped-conflict`, `skipped-validation-failed`). The body is rewritten on each run and keeps earlier rows.
4. After the sweep PR merges, the agent's reconcile job moves the cards whose commits are on the branch from "To be backported" to "Done".
5. A sweep is reverted with GitHub's Revert button: a PR from `revert-<N>-agent/backport/sweep/<release>` into `<release>`.

Release boards (from `repos.yml` in valkey-ci-agent): 1.0 = project 36, 1.1 = 34, 1.2 = 58, 1.3 = 69. The "Valkey-search 2.0" board (project 105) is not in `repos.yml`, so the agent does not sweep it and this page does not list it.

## Files

- `backports.py`: fetches the data and writes `backports/index.html` and `backports/data.json`. Python 3 standard library only; imports `request`, `graphql`, `parse_ts`, `is_bot`, `fetch_pools`, `shape`, `render` and `PR_QUERY`'s PR fields from `generate.py`, so open sweep PRs get exactly the cells of the reviewers page.
- `backports.html`: the page template (one `/*__DATA__*/null` placeholder). The CSS and the `esc`, `since`, `dur` and PR-cell helpers are a copy of `index.html` at 158b7d0 between `SHARED-BEGIN` and `SHARED-END` markers, to be replaced by shared assets later.
- `tests/test_backports.py`: `unittest` tests for body parsing (escaped pipes, links in Detail, headings, the footer, empty bodies), sweep and revert detection, every state rule, two releases for one PR, and the build with and without the boards.

## Run locally

```sh
python3 -m unittest discover -s .github/pr-dashboard/tests
GITHUB_TOKEN=$(gh auth token) python3 .github/pr-dashboard/backports.py --out _site [--raw raw.json]
```

Env: `GITHUB_TOKEN` (required), `TARGET_REPO` (default `valkey-io/valkey-search`), `PROJECT_TOKEN` (optional; used for the project boards instead of `GITHUB_TOKEN`). `--raw` also writes every API answer the page was built from, for recounts.

## Token for the project boards

The boards are organisation Projects (v2). GitHub's documentation says the
workflow's `GITHUB_TOKEN` "is scoped to the repository level and cannot access
projects" ([Automating Projects using Actions](https://docs.github.com/en/issues/planning-and-tracking-with-projects/automating-your-project/automating-projects-using-actions)).
Reading them unattended needs a GitHub App installed in the valkey-io
organisation with read access to organisation projects (its installation token
made with `actions/create-github-app-token`), or a personal access token with
`read:project`; either goes in as `PROJECT_TOKEN`. An organisation owner has to
create or install it.

Without such a token the run still publishes: a board read that is refused
(HTTP 401 or 403, a GraphQL error of type FORBIDDEN, INSUFFICIENT_SCOPES or
NOT_FOUND, "not accessible", or no project returned) logs a warning, the page
shows a note at the top, no row says "waiting" and the release cards drop the
"waiting" and "card Done" lines. Every other row still comes from the sweep
PRs. Any other failure (5xx after retries, network, another GraphQL error)
fails the run so the last good page stays up.

## Data sources

- Sweep PRs: GraphQL search `repo:<repo> is:pr in:title "Backport sweep for"`, kept only when the head is `agent/backport/sweep/<base>`, the author's login starts with `valkeyrie-ops` and the title starts with `[backport] Backport sweep for `. A person's fix PR into a sweep branch is not a sweep.
- Reverts: search `is:pr is:merged in:title "Revert" "Backport sweep for"`, kept when the head is `revert-<N>-agent/backport/sweep/<base>` and N is a sweep into that base. A `revert-...` branch without a merged PR reverts nothing.
- Boards (optional): every item of each board, kept when it is a PR of `TARGET_REPO`; its Status value.
- Source PRs: title, author, merge time and state, from the board item or read by number.
- Open sweep PRs: read by number with the reviewers page's PR query and shaped by its `shape()`.

## States (one per source PR and release)

First rule that applies:

1. **in open sweep #N**: under Applied in the release's open sweep PR.
2. **backported** (not in the table; see Recently backported): under Applied in a merged sweep that was not reverted.
3. **needs attention**: under Needs attention in the open sweep.
4. **skipped**: under Skipped in the open sweep.
5. **waiting**: the card says "To be backported" (boards only).
6. **card Done** (`board-done`; not in the table, counted on the release card): the card says "Done" but no merged, unreverted sweep carried it, for example a backport by hand such as #1641 for #1621.
7. **reverted**: under Applied only in merged sweeps that were reverted.
8. **sweep closed**: under Applied only in a sweep closed without merging.
9. **needs attention** / **skipped** from a merged or closed sweep, when nothing above applies.

## Page

- **Release cards**: per release, the number of (source PR, release) rows in each state, and "backported by sweeps merged in the last 30 days": distinct source PRs under Applied in sweeps of that release merged in the last 30 days, not reverted (with the number of such sweeps). The states in one card do not overlap.
- **Waiting to be backported**: every row not backported and not card Done. Columns: PR, Title, Author (source PR), Merged (time since it merged into main; "not merged" otherwise), Target release, State (pill; tooltip has the sweep, the bot's outcome and reason, and the card's status). A PR for two releases has two rows. Filters: text (`#number`, title, author), release, state. Sortable on every column.
- **Open sweep PRs**: PR, Release, Title, Age, Idle, Reviewers, Checks, Stage exactly as on the reviewers page, plus Source PRs (counts of Applied, Needs attention and Skipped rows in its body). Author is left out: it is always `valkeyrie-ops`.
- **Recently backported**: sweep PRs merged in the last 30 days, newest first: Sweep, Release, Merged, the source PRs under Applied; a reverted sweep has a "reverted" pill.
- **Durations**: as on the reviewers page, from timestamps against `generatedAtIso`: whole hours under a day, then whole days.

## data.json

`generatedAtIso`, `boardsRead`, `boardError`, `releases`, `perRelease.<release>` (`states` counts, `marked`, `openSweeps`, `mergedSweeps`, `closedSweeps`, `revertedSweeps`, `recentSweeps`, `recentBackported`, `project`, `boardUrl`), `rows` (one per source PR and release: `number`, `release`, `title`, `author`, `mergedAt`, `state`, `sweep`, `revert`, `outcome`, `detail`, `marked`, `card`), `openSweeps` (reviewers-page PR objects plus `release`, `applied`, `attention`, `skipped`), `recent`, `sweeps` (every sweep with row counts), `reverts`.

## Not tracked

Backports opened by hand (for example "1.3 manual backport" #1753) are seen only through their cards turning "Done". Fix PRs by people into a sweep branch (for example #1667 into `agent/backport/sweep/1.0`) are not listed. The `backport` label on a source PR is not read: the agent does not act on it.
