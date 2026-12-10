#!/usr/bin/env python3
"""Build the backport progress page (backports/index.html plus backports/data.json).

The backport bot (valkey-ci-agent, running as the GitHub App valkeyrie-ops)
cherry-picks merged PRs whose card on a release's organisation project board
has Status "To be backported", and opens one "[backport] Backport sweep for
<release>" PR per release from agent/backport/sweep/<release>. This page joins
three sources per release branch:

- the sweep PRs and the tables in their bodies (Applied, Skipped, Needs attention),
- revert PRs of a sweep (head revert-<N>-agent/backport/sweep/<release>),
- the project boards (optional: they need a token that can read organisation
  projects; without one the page says so and shows everything else).

Standard library only. Env: GITHUB_TOKEN (required), TARGET_REPO (default
valkey-io/valkey-search), PROJECT_TOKEN (optional, used for the boards
instead of GITHUB_TOKEN). Definitions: README-backports.md.
"""

import argparse
import json
import os
import re
import sys
import urllib.error
from datetime import datetime, timedelta, timezone

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import generate  # noqa: E402  (request, graphql, parse_ts, shape, fetch_pools, render)

# Release branch -> project number in the valkey-io organisation. Source of
# truth: repos.yml in valkey-io/valkey-ci-agent (also BACKPORTING.md). The
# "Valkey-search 2.0" board (project 105) is not in repos.yml, so the bot does
# not sweep it and it is not listed here.
BOARDS = {"1.0": 36, "1.1": 34, "1.2": 58, "1.3": 69}
PROJECT_OWNER = "valkey-io"
SWEEP_HEAD = "agent/backport/sweep/"
SWEEP_TITLE = "[backport] Backport sweep for "
BOT_LOGIN = "valkeyrie-ops"
# The bot compares the Status value case-insensitively (1.0 and 1.1 say "To Be Backported").
MARKED = "to be backported"
RECENT_DAYS = 30

STATES = ("open-sweep", "attention", "skipped", "waiting", "reverted", "closed", "board-done", "backported")
DONE = "done"

SWEEP_SEARCH = """
query($q:String!, $cursor:String) {
  search(query:$q, type:ISSUE, first:50, after:$cursor) {
    pageInfo { hasNextPage endCursor }
    nodes { ... on PullRequest {
      number title url state body createdAt mergedAt closedAt headRefName baseRefName
      author { __typename login }
    } }
  }
}"""

BOARD_QUERY = """
query($owner:String!, $number:Int!, $cursor:String) {
  organization(login:$owner) {
    projectV2(number:$number) {
      title url
      items(first:100, after:$cursor) {
        pageInfo { hasNextPage endCursor }
        nodes {
          updatedAt
          status: fieldValueByName(name:"Status") { ... on ProjectV2ItemFieldSingleSelectValue { name } }
          content { __typename ... on PullRequest {
            number title url state mergedAt repository { nameWithOwner } author { __typename login } } }
        }
      }
    }
  }
}"""

SOURCE_FIELDS = "number title url state mergedAt author { __typename login }"


class BoardUnavailable(Exception):
    """The token cannot read organisation project boards (permission or scope)."""


def pr_fields():
    """The PR node selection of generate.PR_QUERY, so open sweeps get the same cells as the reviewers page."""
    q = generate.PR_QUERY
    start = q.index("{", q.index("nodes", q.index("pullRequests(")))
    depth = 0
    for i in range(start, len(q)):
        depth += {"{": 1, "}": -1}.get(q[i], 0)
        if depth == 0:
            return q[start + 1:i]
    raise RuntimeError("cannot find the PR fields in generate.PR_QUERY")


# --- parsing sweep bodies -------------------------------------------------

def split_row(line):
    """Cells of one markdown table row; "\\|" inside a cell is a literal pipe (the bot escapes it so)."""
    s = line.strip()
    if s.startswith("|"):
        s = s[1:]
    if s.endswith("|") and not s.endswith("\\|"):
        s = s[:-1]
    cells, cur, i = [], "", 0
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s) and s[i + 1] == "|":
            cur += "|"
            i += 2
            continue
        if s[i] == "|":
            cells.append(cur.strip())
            cur = ""
        else:
            cur += s[i]
        i += 1
    cells.append(cur.strip())
    return cells


def parse_sweep_body(body):
    """{"applied": [...], "skipped": [...], "attention": [...]}: rows of the three sections.

    Each row: {"number", "title", "detail"} (attention rows also "outcome").
    A section starts at its "## " heading and ends at the next "## " heading
    or the "---" footer; rows whose first cell has no "#<number>" are ignored.
    """
    out = {"applied": [], "skipped": [], "attention": []}
    heads = {"## applied": "applied", "## skipped": "skipped", "## needs attention": "attention"}
    cur = None
    for line in (body or "").splitlines():
        s = line.strip()
        if s.startswith("## ") or s == "---":
            cur = heads.get(s.lower())
            continue
        if not cur or not s.startswith("|"):
            continue
        cells = split_row(s)
        m = re.match(r"^\[?#(\d+)\b", cells[0]) if cells else None
        if not m or len(cells) < 3:
            continue
        row = {"number": int(m.group(1)), "title": cells[1]}
        if cur == "attention":
            row["outcome"] = cells[2] if len(cells) > 3 else ""
            row["detail"] = cells[3] if len(cells) > 3 else cells[2]
        else:
            row["detail"] = re.sub(r"^\[(.*)\]\([^)]*\)$", r"\1", cells[2])
        out[cur].append(row)
    return out


def release_of(pr):
    """Release branch of a sweep PR, or None when it is not a bot sweep into its own release."""
    head, base = pr.get("headRefName") or "", pr.get("baseRefName") or ""
    login = ((pr.get("author") or {}).get("login") or "").lower()
    if head.startswith(SWEEP_HEAD) and head[len(SWEEP_HEAD):] == base and login.startswith(BOT_LOGIN) \
            and (pr.get("title") or "").startswith(SWEEP_TITLE):
        return base
    return None


def reverted_sweep(pr):
    """(sweep number, release) when pr is a merged GitHub "Revert" PR of a sweep, else None."""
    m = re.match(r"^revert-(\d+)-" + re.escape(SWEEP_HEAD) + r"(.+)$", pr.get("headRefName") or "")
    if m and pr.get("mergedAt") and m.group(2) == pr.get("baseRefName"):
        return int(m.group(1)), m.group(2)
    return None


def sweep_state(pr):
    return "merged" if pr.get("mergedAt") else ("open" if pr.get("state") == "OPEN" else "closed")


# --- state rules ----------------------------------------------------------

def classify(sweeps, reverts, status):
    """One row per (source PR, release).

    sweeps: list of {"number", "release", "state" (open/merged/closed), "at" (time
      merged, closed or opened), "rows" (parse_sweep_body output)}.
    reverts: {sweep number: revert PR {"number", "mergedAt"}}.
    status: {release: {source PR number: the card's Status value}}, or None
      when the boards were not read.
    Returns {(number, release): {"state", "sweep", "outcome", "detail", "marked"}}.
    First rule that applies:
      1. listed under Applied in the release's open sweep: open-sweep
      2. under Applied in a merged sweep: backported (latest such sweep), or
         reverted when that sweep was reverted and no later merged sweep has it
      3. under Needs attention in the open sweep: attention
      4. under Skipped in the open sweep: skipped
      5. marked on the board: waiting
      6. its card's Status is "Done": board-done (it reached the branch some
         other way, for example a backport by hand; the bot's own reconcile job
         moves a card to Done only once the commits are on the branch)
      7. under Applied in a merged sweep that was reverted: reverted
      8. under Applied in a closed (unmerged) sweep: closed (latest)
      9. under Needs attention or Skipped in a merged or closed sweep: attention / skipped (latest)
    Rules 2 and 7 split one case: rule 2 takes a reverted sweep only when the
    card is not Done.
    """
    keys = set()
    for s in sweeps:
        for sec in ("applied", "skipped", "attention"):
            keys.update((r["number"], s["release"]) for r in s["rows"][sec])
    for rel, cards in (status or {}).items():
        keys.update((n, rel) for n, v in cards.items() if (v or "").strip().lower() == MARKED)

    def latest(rel, states, sec, n):
        hits = [(s, r) for s in sweeps if s["release"] == rel and s["state"] in states
                for r in s["rows"][sec] if r["number"] == n]
        return max(hits, key=lambda h: (h[0]["at"] or "", h[0]["number"])) if hits else (None, None)

    out = {}
    for n, rel in keys:
        card = None if status is None else ((status.get(rel) or {}).get(n) or "").strip().lower()
        is_marked = None if status is None else card == MARKED
        reverted_hit = None
        res = None
        s, r = latest(rel, ("open",), "applied", n)
        if s:
            res = ("open-sweep", s, r)
        if not res:
            merged = [(sw, row) for sw in sweeps if sw["release"] == rel and sw["state"] == "merged"
                      for row in sw["rows"]["applied"] if row["number"] == n]
            live = [h for h in merged if h[0]["number"] not in reverts]
            if live:
                res = ("backported",) + max(live, key=lambda h: (h[0]["at"], h[0]["number"]))
            elif merged:
                reverted_hit = max(merged, key=lambda h: (h[0]["at"], h[0]["number"]))
                if card != DONE:
                    res = ("reverted",) + reverted_hit
        for state, sec in (("attention", "attention"), ("skipped", "skipped")):
            if not res:
                s, r = latest(rel, ("open",), sec, n)
                if s:
                    res = (state, s, r)
        if not res and is_marked:
            res = ("waiting", None, None)
        if not res and card == DONE:
            res = ("board-done", None, None)
        if not res and reverted_hit:
            res = ("reverted",) + reverted_hit
        if not res:
            s, r = latest(rel, ("closed",), "applied", n)
            if s:
                res = ("closed", s, r)
        for state, sec in (("attention", "attention"), ("skipped", "skipped")):
            if not res:
                s, r = latest(rel, ("merged", "closed"), sec, n)
                if s:
                    res = (state, s, r)
        state, s, r = res
        out[(n, rel)] = {
            "state": state, "sweep": s["number"] if s else None,
            "revert": reverts.get(s["number"], {}).get("number") if s and state == "reverted" else None,
            "outcome": (r or {}).get("outcome"), "detail": (r or {}).get("detail"),
            "rowTitle": (r or {}).get("title"), "marked": is_marked,
            "card": None if status is None else ((status.get(rel) or {}).get(n)),
        }
    return out


# --- fetching -------------------------------------------------------------

def search_all(token, q):
    nodes, cursor = [], None
    while True:
        conn = generate.graphql(token, SWEEP_SEARCH, {"q": q, "cursor": cursor})["search"]
        nodes.extend(n for n in conn["nodes"] if n)
        if not conn["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = conn["pageInfo"]["endCursor"]


def fetch_board(token, number, repo_full):
    """(title, url, [{"number", "status", "updatedAt", "pr"}]) for PR cards of repo_full.

    Raises BoardUnavailable when the token may not read organisation projects;
    any other failure (5xx after retries, network) propagates and fails the run.
    """
    items, cursor, title, url = [], None, None, None
    while True:
        try:
            data = generate.request(f"{generate.API}/graphql", token, json.dumps(
                {"query": BOARD_QUERY, "variables": {"owner": PROJECT_OWNER, "number": number, "cursor": cursor}}).encode())
        except urllib.error.HTTPError as e:
            if e.code in (401, 403):
                raise BoardUnavailable(f"HTTP {e.code} reading project {number}")
            raise
        errs = data.get("errors") or []
        if errs:
            kinds = {e.get("type") for e in errs}
            if kinds & {"FORBIDDEN", "INSUFFICIENT_SCOPES", "NOT_FOUND"} or any(
                    "not accessible" in (e.get("message") or "").lower() for e in errs):
                raise BoardUnavailable(f"project {number}: {errs[0].get('type')}: {errs[0].get('message')}")
            raise RuntimeError(f"GraphQL errors: {errs}")
        proj = ((data.get("data") or {}).get("organization") or {}).get("projectV2")
        if proj is None:
            raise BoardUnavailable(f"project {number} not visible to this token")
        title, url = proj["title"], proj["url"]
        conn = proj["items"]
        for it in conn["nodes"]:
            c = it.get("content") or {}
            if c.get("__typename") != "PullRequest" or (c.get("repository") or {}).get("nameWithOwner") != repo_full:
                continue
            items.append({"number": c["number"], "status": (it.get("status") or {}).get("name"),
                          "updatedAt": it.get("updatedAt"), "pr": c})
        if not conn["pageInfo"]["hasNextPage"]:
            return title, url, items
        cursor = conn["pageInfo"]["endCursor"]


def fetch_by_number(token, owner, repo, numbers, fields):
    out = {}
    nums = sorted(set(numbers))
    for i in range(0, len(nums), 40):
        chunk = nums[i:i + 40]
        q = "query($owner:String!, $repo:String!) { repository(owner:$owner, name:$repo) { " + " ".join(
            f"p{n}: pullRequest(number:{n}) {{ {fields} }}" for n in chunk) + " } }"
        data = generate.graphql(token, q, {"owner": owner, "repo": repo})["repository"]
        out.update({n: data[f"p{n}"] for n in chunk if data.get(f"p{n}")})
    return out


def fetch_raw(token, owner, repo, board_token):
    """Every API answer the page is built from, kept as-is so it can be recounted."""
    full = f"{owner}/{repo}"
    sweeps = search_all(token, f'repo:{full} is:pr in:title "Backport sweep for"')
    reverts = search_all(token, f'repo:{full} is:pr is:merged in:title "Revert" "Backport sweep for"')
    boards, board_error = {}, None
    try:
        for rel, num in BOARDS.items():
            title, url, items = fetch_board(board_token, num, full)
            boards[rel] = {"project": num, "title": title, "url": url, "items": items}
    except BoardUnavailable as e:
        board_error = str(e)
        boards = {}
        print(f"warning: project boards unavailable ({board_error}); the page shows sweep data only", file=sys.stderr)
    return {"sweeps": sweeps, "reverts": reverts, "boards": boards, "boardError": board_error}


# --- building -------------------------------------------------------------

def build(raw, now, token=None, owner=None, repo=None, fetch=None):
    """Page data from raw API answers. fetch(numbers, fields) -> {number: node} reads PRs by number."""
    fetch = fetch or (lambda nums, fields: fetch_by_number(token, owner, repo, nums, fields))
    sweeps = []
    for pr in raw["sweeps"]:
        rel = release_of(pr)
        if not rel:
            continue
        st = sweep_state(pr)
        sweeps.append({"number": pr["number"], "release": rel, "state": st, "url": pr["url"],
                       "title": pr["title"], "createdAt": pr["createdAt"], "mergedAt": pr.get("mergedAt"),
                       "closedAt": pr.get("closedAt"),
                       "at": pr.get("mergedAt") or pr.get("closedAt") or pr["createdAt"],
                       "rows": parse_sweep_body(pr.get("body"))})
    by_num = {s["number"]: s for s in sweeps}
    reverts = {}
    for pr in raw["reverts"]:
        hit = reverted_sweep(pr)
        if hit and hit[0] in by_num and by_num[hit[0]]["release"] == hit[1]:
            reverts[hit[0]] = {"number": pr["number"], "url": pr["url"], "mergedAt": pr["mergedAt"]}
    boards_ok = raw.get("boardError") is None
    status = None
    board_prs = {}
    if boards_ok:
        status = {}
        for rel, b in raw["boards"].items():
            for it in b["items"]:
                board_prs[it["number"]] = it["pr"]
                status.setdefault(rel, {})[it["number"]] = it["status"]
    states = classify(sweeps, reverts, status)

    need = {n for n, _ in states} - set(board_prs)
    sources = dict(board_prs)
    sources.update(fetch(need, SOURCE_FIELDS) if need else {})

    rows = []
    for (n, rel), st in sorted(states.items(), key=lambda kv: (kv[0][1], kv[0][0])):
        src = sources.get(n) or {}
        author = src.get("author") or {}
        rows.append({
            "number": n, "release": rel, "url": src.get("url") or f"https://github.com/{raw.get('repo', '')}/pull/{n}",
            "title": src.get("title") or st["rowTitle"] or "", "author": author.get("login") or "(ghost)",
            "authorKind": "user" if author and not generate.is_bot(author) else ("ghost" if not author else "bot"),
            "mergedAt": src.get("mergedAt"), "sourceState": src.get("state"), **st,
        })
        rows[-1].pop("rowTitle")

    open_nums = [s["number"] for s in sweeps if s["state"] == "open"]
    open_prs = []
    if open_nums:
        pools = generate.fetch_pools(token, owner, repo) if token else None
        fp, mt = pools or ([], [])
        nodes = fetch(open_nums, pr_fields())
        for num in sorted(open_nums):
            p = generate.shape(nodes[num], set(fp), set(mt), now)
            p["release"] = by_num[num]["release"]
            p["applied"] = [r["number"] for r in by_num[num]["rows"]["applied"]]
            p["attention"] = [r["number"] for r in by_num[num]["rows"]["attention"]]
            p["skipped"] = [r["number"] for r in by_num[num]["rows"]["skipped"]]
            open_prs.append(p)

    cutoff = now - timedelta(days=RECENT_DAYS)
    recent = [{"number": s["number"], "url": s["url"], "release": s["release"], "mergedAt": s["mergedAt"],
               "createdAt": s["createdAt"], "reverted": reverts.get(s["number"]),
               "applied": [r["number"] for r in s["rows"]["applied"]]}
              for s in sweeps if s["state"] == "merged" and generate.parse_ts(s["mergedAt"]) >= cutoff]
    recent.sort(key=lambda s: s["mergedAt"], reverse=True)

    releases = sorted({s["release"] for s in sweeps} | set(BOARDS), key=lambda r: [int(x) for x in r.split(".")])
    per = {}
    for rel in releases:
        rr = [r for r in rows if r["release"] == rel]
        ss = [s for s in sweeps if s["release"] == rel]
        per[rel] = {
            "states": {k: sum(1 for r in rr if r["state"] == k) for k in STATES},
            "marked": None if status is None else sum(
                1 for v in (status.get(rel) or {}).values() if (v or "").strip().lower() == MARKED),
            "openSweeps": [s["number"] for s in ss if s["state"] == "open"],
            "mergedSweeps": sum(1 for s in ss if s["state"] == "merged"),
            "closedSweeps": sum(1 for s in ss if s["state"] == "closed"),
            "revertedSweeps": sum(1 for s in ss if s["number"] in reverts),
            "recentSweeps": sum(1 for s in recent if s["release"] == rel),
            "recentBackported": len({n for s in recent if s["release"] == rel and not s["reverted"] for n in s["applied"]}),
            "project": BOARDS.get(rel),
            "boardUrl": (raw["boards"].get(rel) or {}).get("url"),
        }
    return {
        "repo": raw.get("repo"), "generatedAt": now.strftime("%Y-%m-%d %H:%M UTC"),
        "generatedAtIso": now.strftime("%Y-%m-%dT%H:%M:%SZ"), "recentDays": RECENT_DAYS,
        "boardsRead": boards_ok, "boardError": raw.get("boardError"),
        "releases": releases, "perRelease": per, "rows": rows, "openSweeps": open_prs, "recent": recent,
        "sweeps": [{k: v for k, v in s.items() if k != "rows"} | {"counts": {k: len(v) for k, v in s["rows"].items()}}
                   for s in sorted(sweeps, key=lambda s: s["number"])],
        "reverts": reverts, "stageLabels": generate.STAGES,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="_site", help="output directory; the page goes to <out>/backports/")
    ap.add_argument("--raw", help="also write the raw API answers to this file (for recounts)")
    args = ap.parse_args()
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        sys.exit("GITHUB_TOKEN is required")
    owner, repo = os.environ.get("TARGET_REPO", "valkey-io/valkey-search").split("/")
    now = datetime.now(timezone.utc)
    raw = fetch_raw(token, owner, repo, os.environ.get("PROJECT_TOKEN") or token)
    raw["repo"] = f"{owner}/{repo}"
    data = build(raw, now, token, owner, repo)
    with open(os.path.join(HERE, "backports.html"), encoding="utf-8") as f:
        page = generate.render(f.read(), data)
    out = os.path.join(args.out, "backports")
    os.makedirs(out, exist_ok=True)
    with open(os.path.join(out, "index.html"), "w", encoding="utf-8") as f:
        f.write(page)
    with open(os.path.join(out, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    if args.raw:
        with open(args.raw, "w", encoding="utf-8") as f:
            json.dump(raw | {"generatedAtIso": data["generatedAtIso"]}, f, indent=1)
    waiting = sum(1 for r in data["rows"] if r["state"] == "waiting")
    print(f"{len(data['rows'])} source PR rows ({waiting} waiting), {len(data['openSweeps'])} open sweeps, "
          f"boards {'read' if data['boardsRead'] else 'NOT read'} -> {out}/")


if __name__ == "__main__":
    main()
