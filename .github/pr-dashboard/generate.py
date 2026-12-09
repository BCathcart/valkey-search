#!/usr/bin/env python3
"""Build the PR review-queue dashboard (one static HTML page).

Reads open PRs, the reviewer pools and the Reviewer Triage Board state
(issue #1346) from the upstream repo and writes <out>/index.html.
Definitions follow .github/scripts/reviewer-dashboard.js so the numbers line
up with the issue board; see README.md for each one.

Standard library only. Env: GITHUB_TOKEN (required), TARGET_REPO
(default valkey-io/valkey-search), BOARD_ISSUE (default 1346).
"""

import argparse
import base64
import json
import os
import re
import statistics
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timezone

API = "https://api.github.com"
HERE = os.path.dirname(os.path.abspath(__file__))

PR_QUERY = """
query($owner:String!, $repo:String!, $cursor:String) {
  repository(owner:$owner, name:$repo) {
    pullRequests(states:OPEN, first:25, after:$cursor, orderBy:{field:CREATED_AT, direction:ASC}) {
      pageInfo { hasNextPage endCursor }
      nodes {
        number title url isDraft createdAt updatedAt mergeable
        author { login }
        reviewRequests(first:30) { nodes { requestedReviewer { __typename ... on User { login } } } }
        reviews(first:100) { nodes { author { login } state submittedAt } }
        comments(first:100) { nodes { author { login } body createdAt } }
        commits(last:1) { nodes { commit { statusCheckRollup { state } } } }
        timelineItems(itemTypes:[REVIEW_REQUESTED_EVENT], last:100) {
          nodes { ... on ReviewRequestedEvent { createdAt requestedReviewer { ... on User { login } } } }
        }
      }
    }
  }
}"""

# Same patterns and bot list as the issue board generator.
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


def is_bot(login):
    if not login:
        return True
    low = login.lower()
    return low.endswith("[bot]") or any(s in low for s in BOT_STEMS)


def request(url, token, body=None):
    req = urllib.request.Request(url, data=body, headers={
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "User-Agent": "valkey-search-pr-dashboard",
    })
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)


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


def fetch_board(token, owner, repo, issue):
    """Return (state, last_run) from the issue board's hidden BOARD_STATE block."""
    body = request(f"{API}/repos/{owner}/{repo}/issues/{issue}", token).get("body") or ""
    empty = {"priority": {}, "stage": {}, "reviewed": {}, "claims": {}}
    m = re.search(r"Last run: \*\*([^*]+)\*\*", body)
    last_run = m.group(1) if m else None
    i, j = body.rfind("<!--BOARD_STATE"), body.rfind("BOARD_STATE-->")
    if i == -1 or j < i:
        return empty, last_run
    payload = body[i + len("<!--BOARD_STATE"):j].strip()
    try:
        state = json.loads(payload)
    except ValueError:
        try:
            state = json.loads(urllib.parse.unquote(payload))
        except ValueError:
            return empty, last_run
    return {k: state.get(k) or {} for k in empty}, last_run


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def days(now, ts):
    return (now - parse_ts(ts)).total_seconds() / 86400


def shape(node, fp_pool, mt_pool, state, now):
    author = (node.get("author") or {}).get("login") or "(ghost)"
    num = node["number"]

    auto_fp = auto_mt = None
    auto_at = None
    for c in node["comments"]["nodes"]:
        body = c.get("body") or ""
        fp, mt = FP_RE.search(body), MT_RE.search(body)
        if fp:
            auto_fp, auto_at = fp.group(1), c["createdAt"]
        if mt:
            auto_mt, auto_at = mt.group(1), c["createdAt"]

    requested = [r["requestedReviewer"].get("login") for r in node["reviewRequests"]["nodes"]
                 if r.get("requestedReviewer")]
    requested = [x for x in requested if x and not is_bot(x)]

    latest = {}
    reviewed_by_human = False
    for r in node["reviews"]["nodes"]:
        login = (r.get("author") or {}).get("login")
        if not login or is_bot(login):
            continue
        if login != author:
            reviewed_by_human = True
        if login not in latest or (r.get("submittedAt") or "") >= (latest[login].get("submittedAt") or ""):
            latest[login] = r

    last_request = {}
    for ev in node["timelineItems"]["nodes"]:
        login = ((ev or {}).get("requestedReviewer") or {}).get("login")
        if login:
            last_request[login] = max(last_request.get(login, ""), ev["createdAt"])

    universe = sorted({x for x in requested + list(latest) if x and x != author})
    manual_reviewed = (state["reviewed"].get(str(num)) or {})
    reviewers = []
    for login in universe:
        via = "auto" if login in (auto_fp, auto_mt) else "manual"
        status = STATE_MAP.get((latest.get(login) or {}).get("state"), "Pending")
        if login == auto_fp or (via == "manual" and login in fp_pool):
            pool = "first-pass"
        elif login == auto_mt or (via == "manual" and login in mt_pool):
            pool = "maintainer"
        else:
            pool = "other"
        # Waiting since this person's latest review request; auto-assignments
        # without a request event fall back to the bot comment, then PR creation.
        since = last_request.get(login) or (auto_at if via == "auto" else None) or node["createdAt"]
        reviewers.append({
            "login": login, "via": via, "pool": pool, "status": status,
            "reviewed": status == "Approved" or bool(manual_reviewed.get(login)),
            "waitDays": round(days(now, since), 1),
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

    commit = (node["commits"]["nodes"] or [{}])[0].get("commit") or {}
    rollup = (commit.get("statusCheckRollup") or {}).get("state")
    checks = {"SUCCESS": "pass", "FAILURE": "fail", "ERROR": "fail",
              "PENDING": "pending", "EXPECTED": "pending"}.get(rollup, "none")

    return {
        "number": num, "title": node["title"], "url": node["url"], "author": author,
        "draft": node["isDraft"], "createdAt": node["createdAt"], "updatedAt": node["updatedAt"],
        "ageDays": round(days(now, node["createdAt"]), 1),
        "idleDays": round(days(now, node["updatedAt"]), 1),
        "checks": checks, "conflict": node.get("mergeable") == "CONFLICTING",
        "priority": state["priority"].get(str(num)),
        "stage": stage, "stageLabel": STAGES[stage], "stageOverride": override in STAGES,
        "humanReviewed": reviewed_by_human, "reviewers": reviewers,
        "claims": [c for c in (state["claims"].get(str(num)) or [])],
    }


def median(xs):
    return round(statistics.median(xs), 1) if xs else None


def summarize(prs):
    ages = [p["ageDays"] for p in prs]
    oldest = max(prs, key=lambda p: p["ageDays"], default=None)
    pri = {"P1": 0, "P2": 0, "P3": 0, "P4": 0, "unset": 0}
    for p in prs:
        pri[f"P{p['priority']}" if p["priority"] else "unset"] += 1
    stages = {k: sum(1 for p in prs if p["stage"] == k) for k in STAGES}
    return {
        "open": len(prs),
        "medianAge": median(ages),
        "oldest": {"number": oldest["number"], "ageDays": oldest["ageDays"], "url": oldest["url"]} if oldest else None,
        "noHumanReview": sum(1 for p in prs if not p["draft"] and not p["humanReviewed"]),
        "failing": sum(1 for p in prs if p["checks"] == "fail"),
        "conflicts": sum(1 for p in prs if p["conflict"]),
        "drafts": sum(1 for p in prs if p["draft"]),
        "priority": pri,
        "stages": stages,
        "idle": {f">{d}d": sum(1 for p in prs if p["idleDays"] > d) for d in (7, 14, 30)},
    }


def people(prs, fp_pool, mt_pool):
    """Per-person queues, matching the issue board's 'Your queue' rows."""
    q = {}
    for p in prs:
        for r in p["reviewers"]:
            q.setdefault(r["login"], {})[p["number"]] = dict(r, claim=False)
        for login in p["claims"]:
            row = q.setdefault(login, {}).setdefault(p["number"], {
                "login": login, "via": "claim", "pool": "other", "status": "Pending",
                "reviewed": False, "waitDays": p["ageDays"]})
            row["claim"] = True
    by_num = {p["number"]: p for p in prs}
    order = fp_pool + mt_pool + sorted(x for x in q if x not in fp_pool and x not in mt_pool)
    out = []
    for login in order:
        if login not in q:
            continue
        rows = q[login]
        waiting = [r["waitDays"] for r in rows.values() if not r["reviewed"]]
        nums = list(rows)
        out.append({
            "login": login,
            "pool": "first-pass" if login in fp_pool else "maintainer" if login in mt_pool else "other",
            "total": len(rows),
            "awaiting": len(waiting),
            "oldestWait": max(waiting) if waiting else None,
            "medianWait": median(waiting),
            "auto": sum(1 for r in rows.values() if r["via"] == "auto"),
            "manual": sum(1 for r in rows.values() if r["via"] == "manual"),
            "claimed": sum(1 for r in rows.values() if r["claim"]),
            "unhealthy": sum(1 for n in nums if by_num[n]["checks"] == "fail" or by_num[n]["conflict"]),
            "prs": [{"number": n, "via": r["via"], "claim": r["claim"], "status": r["status"],
                     "reviewed": r["reviewed"], "waitDays": r["waitDays"]}
                    for n, r in sorted(rows.items())],
        })
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--out", default="_site", help="output directory")
    args = ap.parse_args()
    token = os.environ.get("GITHUB_TOKEN")
    if not token:
        sys.exit("GITHUB_TOKEN is required")
    owner, repo = os.environ.get("TARGET_REPO", "valkey-io/valkey-search").split("/")
    issue = int(os.environ.get("BOARD_ISSUE", "1346"))

    now = datetime.now(timezone.utc)
    fp_pool, mt_pool = fetch_pools(token, owner, repo)
    state, board_run = fetch_board(token, owner, repo, issue)
    prs = [shape(n, set(fp_pool), set(mt_pool), state, now) for n in fetch_prs(token, owner, repo)]

    data = {
        "repo": f"{owner}/{repo}", "boardIssue": issue, "boardLastRun": board_run,
        "generatedAt": now.strftime("%Y-%m-%d %H:%M UTC"),
        "summary": summarize(prs), "people": people(prs, fp_pool, mt_pool), "prs": prs,
    }
    with open(os.path.join(HERE, "index.html"), encoding="utf-8") as f:
        template = f.read()
    # "</" is escaped so a PR title can never close the <script> block.
    blob = json.dumps(data, separators=(",", ":")).replace("</", "<\\/")
    os.makedirs(args.out, exist_ok=True)
    with open(os.path.join(args.out, "index.html"), "w", encoding="utf-8") as f:
        f.write(template.replace("/*__DATA__*/null", blob, 1))
    with open(os.path.join(args.out, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, indent=1)
    s = data["summary"]
    print(f"{s['open']} open PRs, {len(data['people'])} people, median age {s['medianAge']}d -> {args.out}/")


if __name__ == "__main__":
    main()
