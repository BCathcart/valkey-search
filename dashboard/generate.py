#!/usr/bin/env python3
"""Generate the static PR review-queue dashboard for valkey-io/valkey-search.

Reads OPEN pull requests from the UPSTREAM repo (default valkey-io/valkey-search)
via the GitHub GraphQL API, classifies each reviewer the same way the upstream
"Reviewer Triage Board" issue (#1346) does, and renders a single self-contained
HTML page (data embedded, no server, no runtime dependencies).

Definitions are kept in lock-step with the board's generator
(.github/scripts/reviewer-dashboard.js in valkey-io/valkey-search):
  * reviewer universe = currently-requested reviewers + anyone who submitted a
    review, excluding AI/bot reviewers and the PR author;
  * first-pass / maintainer / other pools from .github/reviewer-pools.json;
  * "auto" if the login matches the auto-assign comment, else "manual";
  * "awaiting you" = assigned and not yet reviewed, where reviewed = approved on
    GitHub OR flagged via /reviewed in the board's hidden state;
  * priority / reviewed / stage overrides are read from the board issue's hidden
    BOARD_STATE block so counts line up with #1346 (best-effort).

Auth: token from GH_TOKEN / GITHUB_TOKEN, else `gh auth token`. Only public read
is needed. The fork's own PRs are never read -- all data is upstream.

Usage: python3 generate.py [--out <dir>]
Env:   TARGET_REPO (default valkey-io/valkey-search),
       DASHBOARD_ISSUE (default 1346), POOLS_PATH (optional local fallback).
"""
import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from datetime import datetime, timezone
from statistics import median

API = "https://api.github.com"
GRAPHQL = "https://api.github.com/graphql"
STALE_DAYS = 7

# AI / automated reviewers to exclude -- they do not owe a human review.
# GitHub Apps post as "<name>[bot]"; some (e.g. greptile) appear as a plain
# login, so also match known vendor stems as substrings. Mirrors the board.
BOT_STEMS = ["coderabbit", "greptile", "sonarcloud", "codecov", "dependabot",
             "github-actions"]

FP_RE = re.compile(r"\*\*First Pass Reviewer:\s*@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)\*\*")
MT_RE = re.compile(r"\*\*Maintainer Reviewer:\s*@([A-Za-z0-9](?:[A-Za-z0-9-]*[A-Za-z0-9])?)\*\*")

STAGES = {
    "draft":      {"label": "Draft",                "emoji": "📝"},
    "review":     {"label": "Ready to review",      "emoji": "🆕"},
    "changes":    {"label": "Changes requested",    "emoji": "🔴"},
    "maintainer": {"label": "Ready for maintainer",  "emoji": "🧑‍⚖️"},
    "approved":   {"label": "Approved",             "emoji": "✅"},
}


def token():
    for var in ("GH_TOKEN", "GITHUB_TOKEN"):
        if os.environ.get(var):
            return os.environ[var]
    try:
        return subprocess.check_output(["gh", "auth", "token"], text=True).strip()
    except Exception:
        sys.exit("No token: set GH_TOKEN/GITHUB_TOKEN or run `gh auth login`.")


def _req(url, tok, data=None):
    headers = {"Authorization": f"Bearer {tok}", "Accept": "application/vnd.github+json",
               "User-Agent": "valkey-search-pr-dashboard"}
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, data=body, headers=headers,
                                 method="POST" if data is not None else "GET")
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read().decode())


def graphql(query, variables, tok):
    out = _req(GRAPHQL, tok, {"query": query, "variables": variables})
    if "errors" in out:
        raise RuntimeError(json.dumps(out["errors"]))
    return out["data"]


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
        comments(first:100) { nodes { author { login } body } }
        commits(last:1) { nodes { commit { statusCheckRollup { state } } } }
      }
    }
  }
}"""


def gather_prs(owner, repo, tok):
    nodes, cursor = [], None
    while True:
        data = graphql(PR_QUERY, {"owner": owner, "repo": repo, "cursor": cursor}, tok)
        conn = data["repository"]["pullRequests"]
        nodes.extend(conn["nodes"])
        if conn["pageInfo"]["hasNextPage"]:
            cursor = conn["pageInfo"]["endCursor"]
        else:
            break
    return nodes


def is_bot(login):
    if not login:
        return True
    l = login.lower()
    return l.endswith("[bot]") or any(s in l for s in BOT_STEMS)


def map_state(state):
    return {"APPROVED": "Approved", "CHANGES_REQUESTED": "Changes req.",
            "COMMENTED": "Commented"}.get(state, "Pending")


def load_pools(owner, repo, tok, local_fallback):
    """Fetch reviewer-pools.json from the TARGET repo so pools match upstream."""
    try:
        c = _req(f"{API}/repos/{owner}/{repo}/contents/.github/reviewer-pools.json", tok)
        import base64
        p = json.loads(base64.b64decode(c["content"]).decode())
    except Exception as e:
        print(f"pools: falling back to local ({e})", file=sys.stderr)
        if local_fallback and os.path.exists(local_fallback):
            p = json.load(open(local_fallback))
        else:
            p = {}
    return ([x for x in p.get("firstPass", []) if x],
            [x for x in p.get("maintainers", []) if x])


def load_board_state(owner, repo, issue_num, tok):
    """Best-effort read of the board issue's hidden BOARD_STATE JSON block."""
    empty = {"notes": {}, "priority": {}, "stage": {}, "reviewed": {}, "claims": {}}
    if not issue_num:
        return empty
    try:
        issue = _req(f"{API}/repos/{owner}/{repo}/issues/{issue_num}", tok)
        body = issue.get("body") or ""
        o = body.rfind("<!--BOARD_STATE")
        c = body.rfind("BOARD_STATE-->")
        if o == -1 or c == -1 or c < o:
            return empty
        payload = body[o + len("<!--BOARD_STATE"):c].strip()
        try:
            p = json.loads(payload)
        except Exception:
            from urllib.parse import unquote
            p = json.loads(unquote(payload))
        for k in empty:
            empty[k] = p.get(k, {}) or {}
        return empty
    except Exception as e:
        print(f"board state: unavailable ({e})", file=sys.stderr)
        return empty


def age_days(iso, now):
    return (now - datetime.fromisoformat(iso.replace("Z", "+00:00"))).days


def shape(node, fp_pool, mt_pool, now):
    author = (node.get("author") or {}).get("login") or "(ghost)"

    auto_fp = auto_mt = None
    for c in (node["comments"]["nodes"] or []):
        body = c.get("body") or ""
        m = FP_RE.search(body)
        if m:
            auto_fp = m.group(1)
        m = MT_RE.search(body)
        if m:
            auto_mt = m.group(1)

    requested = [r["requestedReviewer"]["login"]
                 for r in (node["reviewRequests"]["nodes"] or [])
                 if r.get("requestedReviewer") and r["requestedReviewer"].get("login")
                 and not is_bot(r["requestedReviewer"]["login"])]

    latest = {}
    human_review = False
    for r in (node["reviews"]["nodes"] or []):
        login = (r.get("author") or {}).get("login")
        if not login or is_bot(login) or login == author:
            continue
        human_review = True
        if login not in latest or (r.get("submittedAt") or "") >= (latest[login].get("submittedAt") or ""):
            latest[login] = r

    universe = {l for l in (requested + list(latest.keys())) if l and l != author}

    fp_set, mt_set = set(fp_pool), set(mt_pool)
    first_pass, maintainers, other = [], [], []
    for login in sorted(universe):
        via = "auto" if (login == auto_fp or login == auto_mt) else "manual"
        status = map_state(latest[login]["state"]) if login in latest else "Pending"
        entry = {"login": login, "via": via, "status": status}
        if login == auto_fp or (via == "manual" and login in fp_set):
            first_pass.append(entry)
        elif login == auto_mt or (via == "manual" and login in mt_set):
            maintainers.append(entry)
        else:
            other.append(entry)

    rollup = (((node.get("commits") or {}).get("nodes") or [{}])[0].get("commit") or {}).get("statusCheckRollup")
    ci = rollup["state"] if rollup else None
    mergeable = node.get("mergeable") or "UNKNOWN"

    idle = age_days(node["updatedAt"], now)
    return {
        "number": node["number"], "title": node["title"], "url": node["url"],
        "author": author, "isDraft": node["isDraft"],
        "createdAt": node["createdAt"], "updatedAt": node["updatedAt"],
        "ageDays": age_days(node["createdAt"], now), "idleDays": idle,
        "stale": idle >= STALE_DAYS,
        "firstPass": first_pass, "maintainers": maintainers, "other": other,
        "ci": ci, "mergeable": mergeable, "humanReview": human_review,
    }


def checks_bad(pr):
    return pr["ci"] in ("FAILURE", "ERROR") or pr["mergeable"] == "CONFLICTING"


def auto_stage(pr):
    if pr["isDraft"]:
        return "draft"
    allr = pr["firstPass"] + pr["maintainers"]
    if any(e["status"] == "Changes req." for e in allr):
        return "changes"
    if any(e["status"] == "Approved" for e in pr["maintainers"]):
        return "approved"
    if any(e["status"] == "Approved" for e in pr["firstPass"]):
        return "maintainer"
    return "review"


def build(target, issue_num, pools_local, out_dir):
    tok = token()
    owner, repo = target.split("/")
    now = datetime.now(timezone.utc)

    fp_pool, mt_pool = load_pools(owner, repo, tok, pools_local)
    state = load_board_state(owner, repo, issue_num, tok)
    priority = {int(k): v for k, v in state["priority"].items()}
    stage_ov = {int(k): v for k, v in state["stage"].items()}
    reviewed_state = {int(k): v for k, v in state["reviewed"].items()}

    nodes = gather_prs(owner, repo, tok)
    prs = [shape(n, fp_pool, mt_pool, now) for n in nodes]
    print(f"Gathered {len(prs)} open PRs from {target}.", file=sys.stderr)

    # Enrich with human state + derived fields.
    for pr in prs:
        n = pr["number"]
        pr["priority"] = priority.get(n)
        ov = stage_ov.get(n)
        pr["stage"] = ov if ov in STAGES else auto_stage(pr)
        pr["stageOverridden"] = bool(ov in STAGES)
        pr["checksBad"] = checks_bad(pr)

    def reviewed_by(pr, login):
        # Approved on GitHub, OR flagged via /reviewed in the board state.
        for pool in (pr["firstPass"], pr["maintainers"], pr["other"]):
            for e in pool:
                if e["login"] == login and e["status"] == "Approved":
                    return True
        rv = reviewed_state.get(pr["number"]) or {}
        return bool(rv.get(login))

    # Per-person aggregation.
    people = {}
    order = list(fp_pool) + list(mt_pool)
    seen = set(order)

    def ensure(login):
        if login not in people:
            pool = "first-pass" if login in fp_pool else ("maintainer" if login in mt_pool else "other")
            people[login] = {"login": login, "pool": pool, "prs": [],
                             "auto": 0, "manual": 0}
        return people[login]

    for pr in prs:
        for poolname, lst in (("firstPass", pr["firstPass"]),
                              ("maintainers", pr["maintainers"]),
                              ("other", pr["other"])):
            for e in lst:
                p = ensure(e["login"])
                if e["login"] not in seen:
                    order.append(e["login"])
                    seen.add(e["login"])
                rb = reviewed_by(pr, e["login"])
                p["prs"].append({
                    "number": pr["number"], "title": pr["title"], "url": pr["url"],
                    "author": pr["author"], "ageDays": pr["ageDays"],
                    "waitingDays": pr["idleDays"], "ci": pr["ci"],
                    "mergeable": pr["mergeable"], "checksBad": pr["checksBad"],
                    "priority": pr["priority"], "via": e["via"],
                    "reviewed": rb, "status": e["status"],
                })
                if e["via"] == "auto":
                    p["auto"] += 1
                else:
                    p["manual"] += 1

    person_list = []
    for login in order:
        if login not in people:
            continue
        p = people[login]
        awaiting = [x for x in p["prs"] if not x["reviewed"]]
        waits = [x["waitingDays"] for x in awaiting]
        p["awaiting"] = len(awaiting)
        p["oldestWait"] = max(waits) if waits else 0
        p["medianWait"] = int(median(waits)) if waits else 0
        p["failing"] = sum(1 for x in awaiting if x["checksBad"])
        p["prs"].sort(key=lambda x: (x["priority"] or 4, x["number"]))
        person_list.append(p)

    # Top-level stats.
    ages = [pr["ageDays"] for pr in prs]
    by_pri = {"1": 0, "2": 0, "3": 0, "4": 0, "none": 0}
    for pr in prs:
        key = "none" if pr["priority"] is None else str(pr["priority"])
        by_pri[key] += 1
    stats = {
        "openCount": len(prs),
        "drafts": sum(1 for pr in prs if pr["isDraft"]),
        "medianAge": int(median(ages)) if ages else 0,
        "oldestAge": max(ages) if ages else 0,
        "noHumanReview": sum(1 for pr in prs if not pr["humanReview"] and not pr["isDraft"]),
        "checksBad": sum(1 for pr in prs if pr["checksBad"]),
        "conflicts": sum(1 for pr in prs if pr["mergeable"] == "CONFLICTING"),
        "failingCI": sum(1 for pr in prs if pr["ci"] in ("FAILURE", "ERROR")),
        "needsFirstPass": sum(1 for pr in prs if not pr["firstPass"] and not pr["isDraft"]),
        "byPriority": by_pri,
        "staleGt7": sum(1 for pr in prs if pr["idleDays"] > 7),
        "staleGt14": sum(1 for pr in prs if pr["idleDays"] > 14),
        "staleGt30": sum(1 for pr in prs if pr["idleDays"] > 30),
    }

    data = {
        "generatedAt": now.strftime("%Y-%m-%d %H:%M UTC"),
        "target": target, "issueUrl": f"https://github.com/{target}/issues/{issue_num}",
        "staleDays": STALE_DAYS, "stats": stats, "people": person_list, "prs": prs,
        "stages": STAGES, "pools": {"firstPass": fp_pool, "maintainers": mt_pool},
    }

    tpl_path = os.path.join(os.path.dirname(__file__), "template.html")
    html = open(tpl_path, encoding="utf-8").read()
    payload = json.dumps(data, ensure_ascii=False).replace("</", "<\\/")
    html = html.replace("/*__DATA__*/null", payload)

    os.makedirs(out_dir, exist_ok=True)
    out_file = os.path.join(out_dir, "index.html")
    with open(out_file, "w", encoding="utf-8") as f:
        f.write(html)
    # Also emit the raw data for debugging / reuse.
    with open(os.path.join(out_dir, "data.json"), "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    print(f"Wrote {out_file} ({len(html)} bytes) and data.json.", file=sys.stderr)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default=os.path.join(os.path.dirname(__file__), "site"))
    ap.add_argument("--target", default=os.environ.get("TARGET_REPO", "valkey-io/valkey-search"))
    ap.add_argument("--issue", type=int, default=int(os.environ.get("DASHBOARD_ISSUE", "1346")))
    ap.add_argument("--pools", default=os.environ.get("POOLS_PATH", ".github/reviewer-pools.json"))
    args = ap.parse_args()
    build(args.target, args.issue, args.pools, args.out)
