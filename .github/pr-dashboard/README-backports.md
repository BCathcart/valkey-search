# Backports dashboard

A static page (`<out>/backports/index.html`, with `<out>/backports/data.json`
beside it) that shows, per release branch of
[valkey-io/valkey-search](https://github.com/valkey-io/valkey-search), which
merged PRs the bot suggested or a maintainer marked for backport, how far each
has got, and what was backported recently.

## How backporting works

The page shows the same text in its "How backporting works" section. Last
checked 2026-12-10 against [valkey-ci-agent](https://github.com/valkey-io/valkey-ci-agent)'s
[`docs/backport.md`](https://github.com/valkey-io/valkey-ci-agent/blob/main/docs/backport.md),
`scripts/backport/eligibility.py`, `mark_done.py` and `repos.yml`, and this
repository's `BACKPORTING.md`. The process is new and may change.

1. After a PR merges into main, the bot (`valkeyrie-ops`) may comment on it with the release branches it thinks the fix applies to. It looks once a day at PRs merged in the last seven days, comments only when it is highly confident, and adds nothing to a board itself.
2. A maintainer decides: they add the PR to that release's project board with Status "To be backported". That status is the only thing the bot acts on.
3. The bot cherry-picks marked PRs onto `agent/backport/sweep/<release>` and opens or updates one "[backport] Backport sweep for <release>" PR into the release branch. It runs daily and from a poller that starts a new sweep only when none is open for that release. The sweep PR's body lists what was Applied, Skipped or Needs attention. A maintainer reviews and merges it.
4. Once the PR's commits are on the release branch, a bot job moves the card from "To be backported" to "Done", usually within the hour. It checks the branch itself, so a backport cherry-picked by hand turns Done too.

The page reads the bot's comments (step 1), the cards' Status on each release
board (steps 2 and 4) and the sweep PRs and their bodies (step 3). It does not
read the release branches, so a card set to Done by hand counts as backported
too.

Details the page relies on:

- The comment (`render_comment` in `eligibility.py`) starts with the line `<!-- valkey-ci-agent:backport-eligibility -->`, then `This PR looks eligible for backport to `1.2`, `1.1` and `1.0`.` (one name, or "a, b and c"), then an optional quote, optional per-release bullets and a footer naming the boards.
- The bot compares Status case-insensitively; boards 1.0 and 1.1 spell it "To Be Backported".
- A sweep body has up to three tables: **Applied** (`| Source PR | Title | Detail |`), **Skipped** (`| Source PR | Title | Reason |`, no net change on this branch) and **Needs attention** (`| Source PR | Title | Outcome | Reason |` inside a `<details>`, for example `skipped-conflict`). The open sweep's body is rewritten on each run and keeps earlier rows.
- A sweep is reverted with GitHub's Revert button: a PR from `revert-<N>-agent/backport/sweep/<release>` into `<release>`.

Release boards (from `repos.yml`): 1.0 = project 36, 1.1 = 34, 1.2 = 58, 1.3 = 69. The "Valkey-search 2.0" board (project 105) is not in `repos.yml`, so the bot does not sweep it and this page does not read it. A release the bot names that has no board here still gets rows ("suggested", tooltip "no board is configured for this release").

## Files

- `backports.py`: fetches the data and writes `backports/index.html` and `backports/data.json`. Python 3 standard library only; imports `request`, `graphql`, `parse_ts`, `is_bot`, `fetch_pools`, `shape`, `render` and `PR_QUERY`'s PR fields from `generate.py`, so open sweep PRs get exactly the cells of the reviewers page.
- `backports.html`: the page template (one `/*__DATA__*/null` placeholder). The CSS and the `esc`, `since`, `dur` and PR-cell helpers are a copy of `index.html` at 158b7d0 between `SHARED-BEGIN` and `SHARED-END` markers, to be replaced by shared assets later.
- `tests/test_backports.py`: `unittest` tests for body parsing and format drift, the eligibility comment, sweep and revert detection, every state rule, the build with and without the boards, renamed board fields, and the page script's release cards (run in node against a stub DOM; skipped without node).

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
NOT_FOUND, "not accessible", or no project returned) logs a warning and the
page says at the top that it shows only the bot's comments and the sweep PRs:
it cannot see "To be backported" or "Done", so no row is called waiting or
backported, and the release cards drop those lines. Any other failure (5xx
after retries, network, another GraphQL error) fails the run so the last good
page stays up.

## Format drift

The bot's formats may change. These log a warning and show a note at the top of the page instead of silently losing rows:

- **Board**: every card's Status is empty (`fieldValueByName(name:"Status")` returns null when the field is missing or renamed), or no card says "To be backported" or "Done". That board is not used: its release gets no waiting or backported rows, and the note names the board.
- **Sweep body**: an unknown `## ` heading, table rows under Applied, Skipped or Needs attention whose first cell is not `#<number>`, or a non-empty body with none of the three sections. The note names the sweep PR. A known section with no rows is valid.
- **Eligibility comment**: a comment by the bot that has the marker but whose second line is not the sentence above, or a PR with more than 100 comments where the last 100 hold no eligibility comment. The note names the PR.

## Data sources

- Eligibility comments: one GraphQL search `repo:<repo> is:pr commenter:app/valkeyrie-ops` (50 PRs per call, each with its last 100 comments), so the cost is one call per 50 PRs the bot commented on (its own sweeps included), not one per merged PR. A comment counts only when its author is the bot (`Bot`, login `valkeyrie-ops`) and it has the marker; a person's comment with the marker is ignored. Two such comments on one PR give the union of their releases.
- Sweep PRs: search `repo:<repo> is:pr in:title "Backport sweep for"`, kept only when the head is `agent/backport/sweep/<base>`, the author's login starts with `valkeyrie-ops` and the title starts with `[backport] Backport sweep for `.
- Reverts: search `is:pr is:merged in:title "Revert" "Backport sweep for"`, kept when the head is `revert-<N>-agent/backport/sweep/<base>` and N is a sweep into that base.
- Boards (optional): every item of each board, kept when it is a PR of `TARGET_REPO`; its Status value and when that value was last set (`updatedAt` of the field value).
- Source PRs: title, author, state, merge time and base branch, from the board item or read by number.
- Open sweep PRs: read by number with the reviewers page's PR query and shaped by its `shape()`.

## Which pairs are tracked

One row per (source PR, release) pair that the bot's comment names, that has a card with Status "To be backported" on that release's board, or that a sweep body lists. A Done card alone does not add a row: the boards also hold PRs that were simply part of the release (`perRelease.<release>.doneOutOfScope` counts them). A PR merged into a sweep branch (base `agent/backport/sweep/...`) is a fix to that sweep, not a backport: it is listed apart under the table and in its open sweep's Source PRs cell, and counted nowhere.

## States (one per pair)

A pair is **backported** only when its card on that release's board says "Done". First rule that applies:

1. **backported** (not in the table; see Recently backported): the card says Done. When the only sweeps that listed it were closed without merging, the Recently backported row says "only in closed sweep #N" and its tooltip says the page cannot say the code is on the branch (for example #864 and #936 on 1.3, whose sweep #1761 was closed as "should not be backported").
2. **in open sweep #N**: under Applied in the release's open sweep PR.
3. **sweep merged**: under Applied in a merged sweep that was not reverted, and the card does not say Done (the Done step has not run yet, or the PR has no card); **reverted** when every such sweep was reverted.
4. **needs attention** / **skipped**: under Needs attention / Skipped in the open sweep.
5. **waiting**: the card says "To be backported" and no sweep has it; **source not merged** when GitHub reports the source PR as open or closed without merging (the bot cherry-picks merged PRs only).
6. **not marked**: a card in any other status.
7. **sweep closed**: under Applied only in a sweep closed without merging.
8. **needs attention** / **skipped** from a merged or closed sweep.
9. **suggested**: only the bot's comment names this release; the board has no card for it (or the board is not read or not configured).

Without the boards, rules 1, 5 and 6 cannot apply.

## Page

- **Notes** at the top: boards unreadable or not used (format drift), and sweep bodies or comments that did not parse.
- **Release cards**: per release, the number of pairs in each state; lines with 0 are left out except waiting and in open sweep. The last line, "of these, Done in 30d", is part of "backported (card Done)". The tooltip on each line says what it counts.
- **Not backported yet (card not Done)**: every tracked pair that is not backported. Columns: PR, Title, Author (source PR), Merged (time since it merged into main; "not merged" otherwise), Target release, State (pill; tooltip has the sweep, the bot's outcome and reason, whether the bot suggested it, and the card's status). Filters: text (`#number`, title, author), release, state. Sortable on every column. Under it: fix PRs into a sweep branch.
- **Open sweep PRs**: PR, Release, Title, Age, Idle, Reviewers, Checks, Stage exactly as on the reviewers page, plus Source PRs (counts of Applied, Needs attention and Skipped rows in its body, and fix PRs into the sweep branch).
- **Recently backported**: pairs whose card was set to Done in the last 30 days, newest first: PR, Title, Author, Target release, Card Done (time since the Status value was last set), Sweep (the merged sweep that listed it under Applied, "only in closed sweep #N", or "none listed").
- **How backporting works**: the four steps above and what the page reads.
- **Durations**: as on the reviewers page, from timestamps against `generatedAtIso`: whole hours under a day, then whole days.
- Links: only `https://` URLs from the data are put into an `href`.

## data.json

`generatedAtIso`, `boardsRead` (every board read and usable), `boardError`, `boardProblems` (`{release: reason}`), `sweepWarnings`, `eligibilityWarnings`, `eligibilityPRs` (PRs whose comments were read), `suggestedPRs`, `processChecked`, `releases`, `perRelease.<release>` (`states` counts, `boardRead`, `boardProblem`, `marked`, `suggested`, `doneOutOfScope`, `openSweeps`, `mergedSweeps`, `closedSweeps`, `revertedSweeps`, `recentBackported`, `project`, `boardUrl`), `rows` (one per pair: `number`, `release`, `title`, `author`, `mergedAt`, `sourceState`, `base`, `state`, `sweep`, `revert`, `outcome`, `detail`, `marked`, `card`, `cardAt`, `boardRead`, `suggested`, `closedOnly`, `listedIn`), `sweepFixes` (same fields), `openSweeps` (reviewers-page PR objects plus `release`, `applied`, `fixes`, `attention`, `skipped`), `recent` (`number`, `release` of rows), `sweeps` (every sweep with row counts), `reverts`.

## Not tracked

The page does not read git history, so a PR that neither the bot's comment, a board card marked "To be backported" nor a sweep names is invisible, and a card set to Done without the change on the branch still counts as backported. The `backport` label on a source PR is not read: the bot does not act on it. An open "[backport][validation failed] Backport sweep for ..." PR is not counted as a sweep.
