"""Stdlib tests for generate.py: python3 -m unittest discover -s .github/pr-dashboard/tests"""

import json
import os
import re
import sys
import unittest
import urllib.parse
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import generate as g  # noqa: E402

NOW = datetime(2026, 12, 10, tzinfo=timezone.utc)
FP, MT = {"fp1", "fp2"}, {"mt1", "mt2"}


def user(login):
    return {"__typename": "User", "login": login}


def bot(login):
    return {"__typename": "Bot", "login": login}


def review(actor, state, at):
    return {"author": actor, "state": state, "submittedAt": at}


def node(number=1, author="alice", draft=False, requested=(), reviews=(), comments=(), events=(),
         rollup="SUCCESS", mergeable="MERGEABLE", committed="2026-11-01T00:00:00Z",
         created="2026-11-01T00:00:00Z", updated="2026-12-09T00:00:00Z", totals=None):
    totals = totals or {}
    return {
        "number": number, "title": f"PR {number}", "url": f"https://x/{number}", "isDraft": draft,
        "createdAt": created, "updatedAt": updated, "mergeable": mergeable,
        "author": user(author) if author else None,
        "reviewRequests": {"totalCount": totals.get("req", len(requested)),
                           "nodes": [{"requestedReviewer": r} for r in requested]},
        "reviews": {"totalCount": totals.get("reviews", len(reviews)), "nodes": list(reviews)},
        "comments": {"totalCount": totals.get("comments", len(comments)), "nodes": list(comments)},
        "recentComments": {"nodes": list(comments)},
        "commits": {"nodes": [{"commit": {"committedDate": committed, "statusCheckRollup": {"state": rollup}}}]},
        "timelineItems": {"totalCount": totals.get("events", len(events)),
                          "nodes": [{"createdAt": at, "requestedReviewer": r} for r, at in events]},
    }


def state(**kw):
    s = {"priority": {}, "stage": {}, "reviewed": {}, "claims": {}}
    s.update(kw)
    return s


def auto_comment(fp=None, mt=None, at="2026-11-01T01:00:00Z"):
    body = ""
    if fp:
        body += f"**First Pass Reviewer: @{fp}**\n"
    if mt:
        body += f"**Maintainer Reviewer: @{mt}**\n"
    return {"author": bot("valkey-bot"), "body": body, "createdAt": at}


def board_body(st, encode=True):
    payload = json.dumps(st)
    if encode:
        payload = urllib.parse.quote(payload)
    return f"# Board\n_Last run: **2026-12-09 21:00 UTC**._\n<!--BOARD_STATE\n{payload}\nBOARD_STATE-->"


class BoardStateTest(unittest.TestCase):
    def test_parses_encoded_and_raw(self):
        st = {"priority": {"5": 2}, "stage": {}, "reviewed": {"5": {"fp1": True}}, "claims": {"5": ["x"]}}
        for enc in (True, False):
            out, run, warn = g.parse_board(board_body(st, enc))
            self.assertEqual(out["priority"], {"5": 2})
            self.assertEqual(out["claims"], {"5": ["x"]})
            self.assertEqual(run, "2026-12-09 21:00 UTC")
            self.assertEqual(warn, [])

    def test_last_marker_wins(self):
        body = "<!--BOARD_STATE junk BOARD_STATE-->\n" + board_body({"priority": {"1": 1}})
        self.assertEqual(g.parse_board(body)[0]["priority"], {"1": 1})

    def test_missing_state_fails_closed(self):
        with self.assertRaises(g.BoardStateError):
            g.parse_board("# Board without state")

    def test_invalid_json_fails_closed(self):
        with self.assertRaises(g.BoardStateError):
            g.parse_board("<!--BOARD_STATE {not json BOARD_STATE-->")

    def test_non_object_fails_closed(self):
        for payload in ("[1,2]", "42", '{"priority": []}', '{"claims": {"1": "x"}}', '{"reviewed": {"1": 3}}'):
            with self.assertRaises(g.BoardStateError, msg=payload):
                g.parse_board(f"<!--BOARD_STATE {payload} BOARD_STATE-->")

    def test_bad_domains_become_unset(self):
        out, _, warn = g.parse_board(board_body({"priority": {"1": 7, "2": None, "3": "P1"},
                                                 "stage": {"1": "bogus", "2": "approved"}}))
        self.assertEqual(out["priority"], {"1": None, "2": None, "3": None})
        self.assertEqual(out["stage"], {"2": "approved"})
        self.assertEqual(len(warn), 3)


class ShapeTest(unittest.TestCase):
    def shape(self, n, st=None):
        return g.shape(n, FP, MT, st or state(), NOW)

    def test_bots_excluded_by_typename_and_stem(self):
        n = node(requested=[bot("copilot"), user("fp1")],
                 reviews=[review(bot("newapp"), "APPROVED", "2026-11-02T00:00:00Z"),
                          review(user("coderabbitai"), "COMMENTED", "2026-11-02T00:00:00Z"),
                          review(user("greptile-apps"), "COMMENTED", "2026-11-02T00:00:00Z")])
        p = self.shape(n)
        self.assertEqual([r["login"] for r in p["reviewers"]], ["fp1"])
        self.assertFalse(p["humanReviewed"])

    def test_author_review_does_not_count(self):
        p = self.shape(node(reviews=[review(user("alice"), "COMMENTED", "2026-11-02T00:00:00Z")]))
        self.assertEqual(p["reviewers"], [])
        self.assertFalse(p["humanReviewed"])

    def test_ghost_author(self):
        p = self.shape(node(author=None))
        self.assertEqual((p["author"], p["authorKind"]), ("(ghost)", "ghost"))

    def test_auto_manual_and_pools_from_separate_comments(self):
        n = node(requested=[user("fp1"), user("mt1"), user("fp2"), user("zed")],
                 comments=[auto_comment(fp="fp1", at="2026-11-01T01:00:00Z"),
                           auto_comment(mt="mt1", at="2026-11-20T00:00:00Z")])
        r = {x["login"]: x for x in self.shape(n)["reviewers"]}
        self.assertEqual((r["fp1"]["via"], r["fp1"]["pool"]), ("auto", "first-pass"))
        self.assertEqual((r["mt1"]["via"], r["mt1"]["pool"]), ("auto", "maintainer"))
        self.assertEqual((r["fp2"]["via"], r["fp2"]["pool"]), ("manual", "first-pass"))
        self.assertEqual(r["zed"]["pool"], "other")
        # No request events: each auto pick waits from its own comment.
        self.assertEqual(r["fp1"]["waitDays"], 39.0)
        self.assertEqual(r["mt1"]["waitDays"], 20.0)
        self.assertIsNone(r["fp2"]["waitDays"])

    def test_wait_from_last_request_event(self):
        n = node(requested=[user("fp1")],
                 events=[(user("fp1"), "2026-11-01T00:00:00Z"), (user("fp1"), "2026-12-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertTrue(r["requestedNow"])
        self.assertEqual(r["waitDays"], 5.0)

    def test_reviewed_without_request_has_no_wait(self):
        n = node(reviews=[review(user("mt1"), "COMMENTED", "2026-12-01T00:00:00Z")],
                 events=[(user("mt1"), "2026-11-01T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertFalse(r["requestedNow"])
        self.assertIsNone(r["waitDays"])
        self.assertEqual(r["lastReviewDays"], 9.0)
        self.assertFalse(r["reviewed"])

    def test_latest_review_wins_and_manual_reviewed(self):
        n = node(number=7, reviews=[review(user("mt1"), "CHANGES_REQUESTED", "2026-11-02T00:00:00Z"),
                                    review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                                    review(user("fp1"), "COMMENTED", "2026-11-03T00:00:00Z")])
        p = self.shape(n, state(reviewed={"7": {"fp1": True}}))
        r = {x["login"]: x for x in p["reviewers"]}
        self.assertEqual(r["mt1"]["status"], "Approved")
        self.assertTrue(r["mt1"]["reviewed"])
        self.assertTrue(r["fp1"]["reviewed"])
        self.assertEqual(p["manualReviewed"], ["fp1"])

    def test_stage_precedence(self):
        rv = lambda who, st: review(user(who), st, "2026-11-02T00:00:00Z")
        cases = [
            (dict(draft=True, reviews=[rv("mt1", "APPROVED")]), "draft"),
            (dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "CHANGES_REQUESTED")]), "changes"),
            (dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "APPROVED")]), "approved"),
            (dict(reviews=[rv("fp1", "APPROVED")]), "maintainer"),
            (dict(reviews=[rv("zed", "CHANGES_REQUESTED")]), "review"),  # "other" pool ignored
            (dict(), "review"),
        ]
        for kw, want in cases:
            self.assertEqual(self.shape(node(**kw))["stage"], want, kw)
        self.assertEqual(self.shape(node(number=3), state(stage={"3": "approved"}))["stage"], "approved")

    def test_checks_and_mergeable(self):
        self.assertEqual(self.shape(node(rollup="ERROR"))["checks"], "fail")
        self.assertEqual(self.shape(node(rollup="EXPECTED"))["checks"], "pending")
        p = self.shape(node(mergeable="UNKNOWN"))
        self.assertEqual((p["mergeable"], p["conflict"]), ("UNKNOWN", False))
        self.assertTrue(self.shape(node(mergeable="CONFLICTING"))["conflict"])

    def test_human_idle_ignores_bots(self):
        n = node(committed="2026-11-01T00:00:00Z", updated="2026-12-09T23:00:00Z",
                 comments=[{"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-09T23:00:00Z"},
                           {"author": user("bob"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}],
                 reviews=[review(user("greptile-apps"), "COMMENTED", "2026-12-09T22:00:00Z")])
        p = self.shape(n)
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T00:00:00Z")
        self.assertEqual(p["idleDays"], 20.0)
        self.assertEqual(p["updatedDays"], 0.0)
        self.assertFalse(p["boardStale"])

    def test_board_stale_uses_floor(self):
        self.assertTrue(self.shape(node(updated="2026-12-02T23:00:00Z"))["boardStale"])  # 7.04 days
        self.assertFalse(self.shape(node(updated="2026-12-03T01:00:00Z"))["boardStale"])  # 6.96 days

    def test_truncation_flagged(self):
        p = self.shape(node(totals={"req": 31, "reviews": 101, "comments": 101, "events": 101}))
        self.assertEqual(p["truncated"], ["review requests", "reviews", "comments", "request events"])
        self.assertEqual(self.shape(node())["truncated"], [])


class PeopleTest(unittest.TestCase):
    def test_claims_and_reviewed_match_board(self):
        st = state(claims={"1": ["mt2"], "2": ["mt2"]}, reviewed={"1": {"mt2": True}})
        prs = [g.shape(node(number=1), FP, MT, st, NOW), g.shape(node(number=2), FP, MT, st, NOW)]
        u = {x["login"]: x for x in g.people(prs, sorted(FP), sorted(MT))}["mt2"]
        self.assertEqual((u["total"], u["awaiting"], u["claimed"]), (2, 1, 2))
        self.assertEqual((u["auto"], u["manual"], u["requestedNow"]), (0, 0, 0))
        self.assertIsNone(u["oldestWait"])  # a claim has no timestamp

    def test_waits_only_over_requested_rows(self):
        n1 = node(number=1, requested=[user("fp1")], events=[(user("fp1"), "2026-11-30T00:00:00Z")])
        n2 = node(number=2, reviews=[review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")])
        n3 = node(number=3, reviews=[review(user("fp1"), "APPROVED", "2026-12-01T00:00:00Z")])
        prs = [g.shape(n, FP, MT, state(), NOW) for n in (n1, n2, n3)]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["total"], u["awaiting"], u["requestedNow"]), (3, 2, 1))
        self.assertEqual((u["oldestWait"], u["medianWait"]), (10.0, 10.0))
        self.assertEqual([r["number"] for r in u["prs"]], [1, 2, 3])  # requested, not re-requested, reviewed


class RenderTest(unittest.TestCase):
    TEMPLATE = "<html><script>const DATA = /*__DATA__*/null;</script></html>"

    def test_hostile_title_cannot_touch_script_block(self):
        hostile = 'fix `<!--<script>` and </script><img src=x onerror=alert(1)> "\'`${x}`'
        page = g.render(self.TEMPLATE, {"prs": [{"title": hostile}]})
        inner = page[page.index("<script>") + 8:page.rindex("</script>")]
        self.assertNotIn("<", inner)
        self.assertEqual(page.count("</script>"), 1)
        blob = re.search(r"const DATA = (.*);</script>", page).group(1)
        self.assertEqual(json.loads(blob)["prs"][0]["title"], hostile)

    def test_placeholder_must_appear_once(self):
        for t in ("<script></script>", self.TEMPLATE.replace("null;", "null;/*__DATA__*/null;")):
            with self.assertRaises(RuntimeError):
                g.render(t, {})

    def test_real_template_has_one_placeholder(self):
        with open(os.path.join(g.HERE, "index.html"), encoding="utf-8") as f:
            self.assertEqual(f.read().count(g.PLACEHOLDER), 1)


if __name__ == "__main__":
    unittest.main()
