#!/usr/bin/env python3
"""Build the PR review-queue dashboard (one static HTML page plus data.json).

Reads open PRs, the reviewer pools and the Reviewer Triage Board state
(issue #1346) from the upstream repo and writes <out>/index.html and
<out>/data.json. Definitions follow .github/scripts/reviewer-dashboard.js so
the per-person counts line up with the issue board; see README.md.

Standard library only. Env: GITHUB_TOKEN (required), TARGET_REPO
(default valkey-io/valkey-search), BOARD_ISSUE (default 1346).
"""

import argparse
import base64
import json
import math
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "https://api.github.com"
HERE = os.path.dirname(os.path.abspath(__file__))
PLACEHOLDER = "/*__DATA__*/null"

# Nested connection sizes. A PR past one of these is flagged as truncated.
# Reviews use last:100 (newest kept), not latestReviews: latestReviews drops a
# person's review once they are re-requested, which the board still counts.
REQ_MAX, REVIEWS_MAX, COMMENTS_MAX, RECENT_MAX, EVENTS_MAX = 30, 100, 100, 50, 100

PR_QUERY = """
query($owner:String!, $repo:String!, $cursor:String) {
  repository(owner:$owner, name:$repo) {
    pullRequests(states:OPEN, first:25, after:$cursor, orderBy:{field:CREATED_AT, direction:ASC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number title url isDraft createdAt updatedAt mergeable
        author { __typename login }
        reviewRequests(first:30) { totalCount nodes { requestedReviewer {
          __typename ... on User { login } ... on Bot { login } } } }
        reviews(last:100) { totalCount nodes { author { __typename login } state submittedAt } }
        comments(first:100) { totalCount nodes { author { __typename login } body createdAt } }
        recentComments: comments(last:50) { nodes { author { __typename login } createdAt } }
        commits(last:1) { nodes { commit { committedDate statusCheckRollup { state } } } }
        timelineItems(itemTypes:[REVIEW_REQUESTED_EVENT], last:100) { totalCount nodes {
          ... on ReviewRequestedEvent { createdAt requestedReviewer {
            __typename ... on User { login } ... on Bot { login } } } } }
      }
    }
  }
}"""

# Same patterns and bot stems as the issue board generator.
FP_RE = re.compile(r"\*\*First Pass Reviewer:\s*@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)\*\*")
MT_RE = re.compile(r"\*\*Maintainer Reviewer:\s*@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)\*\*")
BOT_STEMS = ("coderabbit", "greptile", "sonarcloud", "codecov", "dependabot", "github-actions")
STATE_MAP = {"APPROVED": "Approved", "CHANGES_REQUESTED": "Changes requested", "COMMENTED": "Commented"}
STAGES = {
    "draft": "Draft",
    "review": "Ready to review",
    "changes": "Changes requested",
    "maintainer": "Ready for maintainer",
    "approved": "Approved",
}
STALE_DAYS = 7  # the board's "stale" badge: floor(days since updatedAt) >= 7
IDLE_BUCKETS = (7, 14, 30)


class BoardStateError(RuntimeError):
    """The board issue has no usable BOARD_STATE; publishing would erase it."""


def is_bot(actor):
    """actor: a GraphQL {__typename, login} dict, or a bare login."""
    if not actor:
        return True
    if isinstance(actor, dict):
        if actor.get("__typename") == "Bot":
            return True
        actor = actor.get("login")
        if not actor:
            return True
    low = actor.lower()
    # GraphQL drops the "[bot]" suffix; the stems catch apps that post as users.
    return low.endswith("[bot]") or any(s in low for s in BOT_STEMS)


def request(url, token, body=None, attempts=3):
    req = urllib.request.Request(url, data=body, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "valkey-search-pr-dashboard",
    })
    for attempt in range(1, attempts + 1):
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                return json.load(resp)
        except urllib.error.HTTPError as e:
            detail = e.read().decode("utf-8", "replace")[:2000]
            print(f"HTTP {e.code} from {url} (attempt {attempt}): {detail}", file=sys.stderr)
            if e.code < 500 or attempt == attempts:
                raise
        except urllib.error.URLError as e:
            print(f"{e.reason} from {url} (attempt {attempt})", file=sys.stderr)
            if attempt == attempts:
                raise
        time.sleep(2 ** attempt)


def graphql(token, query, variables):
    data = request(f"{API}/graphql", token, json.dumps({"query": query, "variables": variables}).encode())
    if data.get("errors"):
        raise RuntimeError(f"GraphQL errors: {data['errors']}")
    return data["data"]


def fetch_prs(token, owner, repo):
    nodes, cursor = [], None
    while True:
        conn = graphql(token, PR_QUERY, {"owner": owner, "repo": repo, "cursor": cursor})["repository"]["pullRequests"]
        nodes.extend(conn["nodes"])
        if not conn["pageInfo"]["hasNextPage"]:
            return nodes
        cursor = conn["pageInfo"]["endCursor"]


def fetch_pools(token, owner, repo):
    data = request(f"{API}/repos/{owner}/{repo}/contents/.github/reviewer-pools.json", token)
    pools = json.loads(base64.b64decode(data["content"]))
    return [x for x in pools.get("firstPass", []) if x], [x for x in pools.get("maintainers", []) if x]


def parse_board(body):
    """Return (state, last_run, warnings) from the board issue body.

    Fails closed: a missing or unreadable state block raises BoardStateError so
    the run fails and the last good page stays deployed.
    """
    m = re.search(r"Last run: \*\*([^*]+)\*\*", body)
    last_run = m.group(1) if m else None
    i, j = body.rfind("<!--BOARD_STATE"), body.rfind("BOARD_STATE-->")
    if i == -1 or j < i:
        raise BoardStateError("board issue has no BOARD_STATE block")
    payload = body[i + len("<!--BOARD_STATE"):j].strip()
    try:
        state = json.loads(payload)
    except ValueError:
        try:
            state = json.loads(urllib.parse.unquote(payload))
        except ValueError as e:
            raise BoardStateError(f"BOARD_STATE is not valid JSON: {e}") from e
    if not isinstance(state, dict):
        raise BoardStateError("BOARD_STATE is not a JSON object")
    out, warnings = {}, []
    for key in ("priority", "stage", "reviewed", "claims"):
        val = state.get(key)
        val = {} if val is None else val
        if not isinstance(val, dict):
            raise BoardStateError(f"BOARD_STATE.{key} is not an object")
        out[key] = val
    # Unknown values are treated as unset, as the board treats an unknown stage.
    for n, p in list(out["priority"].items()):
        if p is not None and p not in (1, 2, 3, 4):
            warnings.append(f"#{n}: priority {p!r} ignored")
            out["priority"][n] = None
    for n, s in list(out["stage"].items()):
        if s not in STAGES:
            warnings.append(f"#{n}: stage {s!r} ignored")
            del out["stage"][n]
    for n, v in list(out["reviewed"].items()):
        if not isinstance(v, dict):
            raise BoardStateError(f"BOARD_STATE.reviewed[{n}] is not an object")
    for n, v in list(out["claims"].items()):
        if not isinstance(v, list):
            raise BoardStateError(f"BOARD_STATE.claims[{n}] is not a list")
    return out, last_run, warnings


def fetch_board(token, owner, repo, issue):
    body = request(f"{API}/repos/{owner}/{repo}/issues/{issue}", token).get("body") or ""
    return parse_board(body)


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def days(now, ts):
    return (now - parse_ts(ts)).total_seconds() / 86400


def rnd(x):
    return None if x is None else round(x, 1)


def shape(node, fp_pool, mt_pool, state, now):
    num = node["number"]
    author_actor = node.get("author") or {}
    author = author_actor.get("login") or "(ghost)"
    author_kind = "ghost" if not author_actor else ("bot" if is_bot(author_actor) else "user")

    # Track each auto-assign comment's time separately: the first-pass and
    # maintainer picks can come from different comments.
    auto_fp = auto_mt = auto_fp_at = auto_mt_at = None
    for c in node["comments"]["nodes"]:
        body = c.get("body") or ""
        fp, mt = FP_RE.search(body), MT_RE.search(body)
        if fp:
            auto_fp, auto_fp_at = fp.group(1), c["createdAt"]
        if mt:
            auto_mt, auto_mt_at = mt.group(1), c["createdAt"]

    requested = []
    for r in node["reviewRequests"]["nodes"]:
        rr = r.get("requestedReviewer")
        if rr and rr.get("login") and not is_bot(rr):
            requested.append(rr["login"])

    latest = {}
    human_times = []
    for r in node["reviews"]["nodes"]:
        actor = r.get("author")
        if not actor or is_bot(actor):
            continue
        login = actor["login"]
        if r.get("submittedAt"):
            human_times.append(r["submittedAt"])
        if login not in latest or (r.get("submittedAt") or "") >= (latest[login].get("submittedAt") or ""):
            latest[login] = r
    reviewed_by_human = any(login != author for login in latest)

    for c in node["comments"]["nodes"] + node["recentComments"]["nodes"]:
        if c.get("author") and not is_bot(c["author"]):
            human_times.append(c["createdAt"])
    commit = (node["commits"]["nodes"] or [{}])[0].get("commit") or {}
    if commit.get("committedDate"):
        human_times.append(commit["committedDate"])
    last_human = max(human_times, key=parse_ts) if human_times else None

    last_request = {}
    for ev in node["timelineItems"]["nodes"]:
        login = ((ev or {}).get("requestedReviewer") or {}).get("login")
        if login and (login not in last_request or parse_ts(ev["createdAt"]) > parse_ts(last_request[login])):
            last_request[login] = ev["createdAt"]

    truncated = []
    if node["reviewRequests"]["totalCount"] > REQ_MAX:
        truncated.append("review requests")
    if node["reviews"]["totalCount"] > REVIEWS_MAX:
        truncated.append("reviews")
    if node["comments"]["totalCount"] > COMMENTS_MAX:
        truncated.append("comments")
    if node["timelineItems"]["totalCount"] > EVENTS_MAX:
        truncated.append("request events")

    manual_reviewed = sorted(k for k, v in (state["reviewed"].get(str(num)) or {}).items() if v)
    reviewers = []
    for login in sorted({x for x in requested + list(latest) if x and x != author}):
        via = "auto" if login in (auto_fp, auto_mt) else "manual"
        review = latest.get(login) or {}
        status = STATE_MAP.get(review.get("state"), "Pending")
        if login == auto_fp or (via == "manual" and login in fp_pool):
            pool = "first-pass"
        elif login == auto_mt or (via == "manual" and login in mt_pool):
            pool = "maintainer"
        else:
            pool = "other"
        requested_now = login in requested
        wait = None
        if requested_now:
            # The last request event; an auto pick with no event (older than the
            # newest 100 events) falls back to its own auto-assign comment.
            since = last_request.get(login) or (auto_fp_at if login == auto_fp else None) \
                or (auto_mt_at if login == auto_mt else None)
            wait = rnd(days(now, since)) if since else None
        reviewers.append({
            "login": login, "via": via, "pool": pool, "status": status,
            "reviewed": status == "Approved" or login in manual_reviewed,
            "requestedNow": requested_now, "waitDays": wait,
            "lastReviewDays": rnd(days(now, review["submittedAt"])) if review.get("submittedAt") else None,
        })

    if node["isDraft"]:
        stage = "draft"
    elif any(r["status"] == "Changes requested" for r in reviewers if r["pool"] != "other"):
        stage = "changes"
    elif any(r["status"] == "Approved" for r in reviewers if r["pool"] == "maintainer"):
        stage = "approved"
    elif any(r["status"] == "Approved" for r in reviewers if r["pool"] == "first-pass"):
        stage = "maintainer"
    else:
        stage = "review"
    override = state["stage"].get(str(num))
    if override in STAGES:
        stage = override

    rollup = (commit.get("statusCheckRollup") or {}).get("state")
    checks = {"SUCCESS": "pass", "FAILURE": "fail", "ERROR": "fail",
              "PENDING": "pending", "EXPECTED": "pending"}.get(rollup, "none")
    updated = days(now, node["updatedAt"])

    return {
        "number": num, "title": node["title"], "url": node["url"],
        "author": author, "authorKind": author_kind,
        "draft": node["isDraft"], "createdAt": node["createdAt"], "updatedAt": node["updatedAt"],
        "lastHumanActivityAt": last_human,
        "ageDays": rnd(days(now, node["createdAt"])),
        "updatedDays": rnd(updated),
        "boardStale": math.floor(updated) >= STALE_DAYS,
        "idleDays": rnd(days(now, last_human)) if last_human else None,
        "checks": checks, "mergeable": node.get("mergeable") or "UNKNOWN",
        "conflict": node.get("mergeable") == "CONFLICTING",
        "priority": state["priority"].get(str(num)),
        "stage": stage, "stageOverride": override in STAGES,
        "humanReviewed": reviewed_by_human, "reviewers": reviewers,
        "manualReviewed": manual_reviewed,
        "claims": list(state["claims"].get(str(num)) or []),
        "truncated": truncated,
    }


def median(xs):
    return rnd(statistics.median(xs)) if xs else None


def summarize(prs):
    ages = [p["ageDays"] for p in prs]
    oldest = max(prs, key=lambda p: p["ageDays"], default=None)
    pri = {"P1": 0, "P2": 0, "P3": 0, "P4": 0, "unset": 0}
    for p in prs:
        pri[f"P{p['priority']}" if p["priority"] else "unset"] += 1
    idle = [p["idleDays"] for p in prs if p["idleDays"] is not None]
    return {
        "open": len(prs),
        "medianAge": median(ages),
        "oldest": {"number": oldest["number"], "ageDays": oldest["ageDays"], "url": oldest["url"]} if oldest else None,
        "noHumanReview": sum(1 for p in prs if not p["draft"] and not p["humanReviewed"]),
        "failing": sum(1 for p in prs if p["checks"] == "fail"),
        "conflicts": sum(1 for p in prs if p["conflict"]),
        "mergePending": sum(1 for p in prs if p["mergeable"] == "UNKNOWN"),
        "drafts": sum(1 for p in prs if p["draft"]),
        "priority": pri,
        "stages": {k: sum(1 for p in prs if p["stage"] == k) for k in STAGES},
        "idleHuman": {f">{d}d": sum(1 for x in idle if x > d) for d in IDLE_BUCKETS},
        "medianIdleHuman": median(idle),
        "boardStale": sum(1 for p in prs if p["boardStale"]),
        "truncated": sum(1 for p in prs if p["truncated"]),
    }


def people(prs, fp_pool, mt_pool):
    """Per-person queues, matching the issue board's 'Your queue' rows."""
    q = {}
    for p in prs:
        for r in p["reviewers"]:
            q.setdefault(r["login"], {})[p["number"]] = dict(r, claim=False)
        for login in p["claims"]:
            # A claim carries no timestamp, so a claim-only row has no wait.
            row = q.setdefault(login, {}).setdefault(p["number"], {
                "login": login, "via": "claim", "pool": "other", "status": "Pending",
                "reviewed": login in p["manualReviewed"], "requestedNow": False,
                "waitDays": None, "lastReviewDays": None})
            row["claim"] = True
    by_num = {p["number"]: p for p in prs}
    order = fp_pool + mt_pool + sorted(x for x in q if x not in fp_pool and x not in mt_pool)
    out = []
    for login in order:
        if login not in q:
            continue
        rows = q[login]
        awaiting = [n for n, r in rows.items() if not r["reviewed"]]
        requested = [n for n in awaiting if rows[n]["requestedNow"]]
        waits = [rows[n]["waitDays"] for n in requested if rows[n]["waitDays"] is not None]

        def order_key(item):
            n, r = item
            # Awaiting first, longest wait first, then not-re-requested, then reviewed.
            return (r["reviewed"], not r["requestedNow"], -(r["waitDays"] or 0), n)

        out.append({
            "login": login,
            "pool": "first-pass" if login in fp_pool else "maintainer" if login in mt_pool else "other",
            "total": len(rows),
            "awaiting": len(awaiting),
            "requestedNow": len(requested),
            "unknownWait": len(requested) - len(waits),
            "oldestWait": max(waits) if waits else None,
            "medianWait": median(waits),
            "auto": sum(1 for r in rows.values() if r["via"] == "auto"),
            "manual": sum(1 for r in rows.values() if r["via"] == "manual"),
            "claimed": sum(1 for r in rows.values() if r["claim"]),
            "unhealthy": sum(1 for n in awaiting if by_num[n]["checks"] == "fail" or by_num[n]["conflict"]),
            "prs": [{"number": n, "via": r["via"], "claim": r["claim"], "status": r["status"],
                     "reviewed": r["reviewed"], "requestedNow": r["requestedNow"],
                     "waitDays": r["waitDays"], "lastReviewDays": r["lastReviewDays"]}
                    for n, r in sorted(rows.items(), key=order_key)],
        })
    return out


def render(template, data):
    if template.count(PLACEHOLDER) != 1:
        raise RuntimeError(f"template must contain exactly one {PLACEHOLDER}")
    # Escaping every "<" keeps a title like "<!--<script>" or "</script>" from
    # changing how the HTML parser reads the <script> block.
    blob = json.dumps(data, separators=(",", ":")).replace("<", "\\u003c")
    return template.replace(PLACEHOLDER, blob)


def build(token, owner, repo, issue, now):
    fp_pool, mt_pool = fetch_pools(token, owner, repo)
    state, board_run, warnings = fetch_board(token, owner, repo, issue)
    for w in warnings:
        print(f"board state: {w}", file=sys.stderr)
    prs = [shape(n, set(fp_pool), set(mt_pool), state, now) for n in fetch_prs(token, owner, repo)]
    return {
        "repo": f"{owner}/{repo}", "boardIssue": issue, "boardLastRun": board_run,
        "generatedAt": now.strftime("%Y-%m-%d %H:%M UTC"),
        "generatedAtIso": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "stageLabels": STAGES,
        "summary": summarize(prs), "people": people(prs, fp_pool, mt_pool), "prs": prs,
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="_site", help="output directory")
    args = ap.parse_args()
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        sys.exit("GITHUB_TOKEN is required")
    owner, repo = os.environ.get("TARGET_REPO", "valkey-io/valkey-search").split("/")
    issue = int(os.environ.get("BOARD_ISSUE", "1346"))

    data = build(token, owner, repo, issue, datetime.now(timezone.utc))
    with open(os.path.join(HERE, "index.html"), encoding="utf-8") as f:
        page = render(f.read(), data)
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "index.html"), "w", encoding="utf-8") as f:
        f.write(page)
    with open(os.path.join(args.out, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    s = data["summary"]
    print(f"{s['open']} open PRs, {len(data['people'])} people, median age {s['medianAge']}d -> {args.out}/")


if __name__ == "__main__":
    main()
