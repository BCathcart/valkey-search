"""Stdlib tests for generate.py: python3 -m unittest discover -s .github/pr-dashboard/tests"""

import functools
import hashlib
import io
import html
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
import urllib.error
from contextlib import redirect_stderr
from unittest import mock
from datetime import datetime, timezone

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import generate as g  # noqa: E402

NOW = datetime(2026, 12, 10, tzinfo=timezone.utc)
FP, MT = {"fp1", "fp2"}, {"mt1", "mt2"}
NODE_MISSING = "node not installed"


def needs_node(test):
    """Skip a test that runs node when node is missing, but fail it on GitHub Actions,
    so a runner image without node cannot silently drop these tests."""
    if shutil.which("node"):
        return test
    if os.environ.get("GITHUB_ACTIONS"):
        @functools.wraps(test)
        def fail(self):
            self.fail(f"{NODE_MISSING} on GitHub Actions; this test must run there")
        return fail
    return unittest.skip(NODE_MISSING)(test)


def user(login):
    return {"__typename": "User", "login": login}


def bot(login):
    return {"__typename": "Bot", "login": login}


def review(actor, state, at):
    return {"author": actor, "state": state, "submittedAt": at}


def node(number=1, author="alice", draft=False, requested=(), reviews=(), comments=(), events=(),
         rollup="SUCCESS", mergeable="MERGEABLE", committed="2026-11-01T00:00:00Z",
         created="2026-11-01T00:00:00Z", totals=None, commit_author=None, contexts=None, parents=None,
         recent=None):
    totals = totals or {}
    commit = {"committedDate": committed, "statusCheckRollup": {"state": rollup}}
    if commit_author is not None:
        commit["author"] = {"user": {"login": commit_author} if commit_author else None}
    if parents is not None:
        commit["parents"] = {"totalCount": parents}
    if contexts is not None:
        commit["statusCheckRollup"]["contexts"] = contexts
    return {
        "number": number, "title": f"PR {number}", "url": f"https://x/{number}", "isDraft": draft,
        "createdAt": created, "mergeable": mergeable,
        "author": user(author) if author else None,
        "reviewRequests": {"totalCount": totals.get("req", len(requested)),
                           "nodes": [{"requestedReviewer": r} for r in requested]},
        "reviews": {"totalCount": totals.get("reviews", len(reviews)), "nodes": list(reviews)},
        "comments": {"totalCount": totals.get("comments", len(comments)), "nodes": list(comments)},
        "recentComments": {"nodes": list(comments)},
        "commits": {"nodes": [{"commit": commit}]},
        **({"recentCommits": {"nodes": [{"commit": {"committedDate": t, "author": {"user": {"login": who} if who else None},
                                                    "parents": {"totalCount": np}}} for t, who, np in recent]}}
           if recent is not None else {}),
        "timelineItems": {"totalCount": totals.get("events", len(events)),
                          "nodes": [{"createdAt": at, "requestedReviewer": r} for r, at in events]},
    }


def auto_comment(fp=None, mt=None, at="2026-11-01T01:00:00Z", author=None, association="NONE"):
    body = ""
    if fp:
        body += f"**First Pass Reviewer: @{fp}**\n"
    if mt:
        body += f"**Maintainer Reviewer: @{mt}**\n"
    return {"author": author or bot("github-actions"), "authorAssociation": association, "body": body, "createdAt": at}


class ShapeTest(unittest.TestCase):
    def shape(self, n):
        return g.shape(n, FP, MT, NOW)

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

    def test_latest_review_wins(self):
        n = node(reviews=[review(user("mt1"), "CHANGES_REQUESTED", "2026-11-02T00:00:00Z"),
                          review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("fp1"), "COMMENTED", "2026-11-03T00:00:00Z")])
        r = {x["login"]: x for x in self.shape(n)["reviewers"]}
        self.assertEqual(r["mt1"]["status"], "Approved")
        self.assertTrue(r["mt1"]["reviewed"])
        self.assertEqual(r["fp1"]["status"], "Commented")
        self.assertFalse(r["fp1"]["reviewed"])

    def test_comment_after_approval_keeps_approval(self):
        n = node(reviews=[review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        p = self.shape(n)
        r = p["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Approved", True))
        self.assertEqual(r["lastReviewDays"], 35.0)  # the comment (Nov 5) is still the latest review
        self.assertEqual((p["stage"], p["approvals"]), ("merge", ["maintainer"]))  # their own comment is not feedback

    def test_later_changes_request_replaces_approval(self):
        n = node(reviews=[review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "CHANGES_REQUESTED", "2026-11-04T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Changes requested", False))

    def test_later_approval_outranks_dismissed_review(self):
        # As on #1700: the dismissed review keeps its own (earlier) time.
        n = node(reviews=[review(user("mt1"), "DISMISSED", "2026-11-13T03:49:36Z"),
                          review(user("mt1"), "APPROVED", "2026-11-13T23:31:04Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Approved", True))

    def test_dismissed_approval_is_not_reviewed(self):
        n = node(reviews=[review(user("mt1"), "DISMISSED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["status"], r["reviewed"]), ("Pending", False))

    def test_auto_comment_needs_trusted_author(self):
        rv = [review(user("outsider"), "APPROVED", "2026-11-02T00:00:00Z")]
        forged = auto_comment(mt="outsider", author=user("mallory"), association="NONE")
        for assoc in ("NONE", "CONTRIBUTOR", "FIRST_TIME_CONTRIBUTOR", None):
            p = self.shape(node(reviews=rv, comments=[dict(forged, authorAssociation=assoc)]))
            r = p["reviewers"][0]
            self.assertEqual((r["via"], r["pool"], p["stage"], p["approvals"]), ("manual", "other", "reviewer", ["reviewer"]), assoc)
        for assoc in ("OWNER", "MEMBER", "COLLABORATOR"):
            p = self.shape(node(reviews=rv, comments=[dict(forged, authorAssociation=assoc)]))
            r = p["reviewers"][0]
            self.assertEqual((r["via"], r["pool"], p["stage"], p["approvals"]), ("auto", "maintainer", "merge", ["maintainer"]), assoc)
        # A GraphQL Bot counts whatever its association.
        p = self.shape(node(reviews=rv, comments=[auto_comment(mt="outsider", association="NONE")]))
        self.assertEqual(p["reviewers"][0]["via"], "auto")

    def test_quoted_auto_comment_does_not_count(self):
        quoted = dict(auto_comment(fp="fp2", author=user("m"), association="MEMBER"))
        quoted["body"] = "> **First Pass Reviewer: @fp2**\n\nThanks!"
        n = node(requested=[user("fp2")], comments=[quoted])
        self.assertEqual(self.shape(n)["reviewers"][0]["via"], "manual")
        quoted["body"] = "> - **First Pass Reviewer: @fp2** — please review"
        n = node(requested=[user("fp2")], comments=[quoted])
        self.assertEqual(self.shape(n)["reviewers"][0]["via"], "manual")
        # The workflow's real format is a bulleted line.
        indented = dict(quoted, body="**Reviewers for this PR**\n\n- **First Pass Reviewer: @fp2** — please review")
        n = node(requested=[user("fp2")], comments=[indented])
        self.assertEqual(self.shape(n)["reviewers"][0]["via"], "auto")

    def test_others_active_ignores_reviewers_own_activity(self):
        rv = [review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")]
        own = {"author": user("fp1"), "body": "", "createdAt": "2026-12-05T00:00:00Z"}
        other = {"author": user("alice"), "body": "", "createdAt": "2026-12-03T00:00:00Z"}
        bot_c = {"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-08T00:00:00Z"}
        r = self.shape(node(reviews=rv, comments=[own, bot_c]))["reviewers"][0]
        self.assertIsNone(r["othersActiveDays"])  # only their own comment and a bot since
        r = self.shape(node(reviews=rv, comments=[own, other]))["reviewers"][0]
        self.assertEqual(r["othersActiveDays"], 7.0)
        r = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z"))["reviewers"][0]
        self.assertEqual(r["othersActiveDays"], 4.0)  # a head commit counts as the author's

    def test_last_human_activity_actor_and_kind(self):
        rv = [review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")]
        bob = {"author": user("bob"), "body": "", "createdAt": "2026-12-03T00:00:00Z"}
        lh = lambda **kw: self.shape(node(**kw))["lastHuman"]
        self.assertEqual(lh(), {"login": "alice", "kind": "opened", "isAuthor": True})  # commit ties creation
        self.assertEqual(lh(reviews=rv), {"login": "fp1", "kind": "review", "isAuthor": False})
        self.assertEqual(lh(reviews=rv, comments=[bob]), {"login": "bob", "kind": "comment", "isAuthor": False})
        self.assertEqual(lh(reviews=rv, comments=[bob], committed="2026-12-04T00:00:00Z"),
                         {"login": "alice", "kind": "commit", "isAuthor": True})
        bot_c = {"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-09T00:00:00Z"}
        self.assertEqual(lh(reviews=rv, comments=[bot_c])["login"], "fp1")  # bots never count

    def test_head_commit_attributed_to_its_author(self):
        rv = [review(user("fp1"), "CHANGES_REQUESTED", "2026-12-01T00:00:00Z")]
        # The reviewer pushed the head commit themselves: nobody else was active.
        p = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z", commit_author="fp1"))
        r = p["reviewers"][0]
        self.assertEqual(p["lastHuman"], {"login": "fp1", "kind": "commit", "isAuthor": False})
        self.assertEqual((r["othersActiveDays"], r["authorActiveDays"]), (None, None))
        self.assertEqual(r["move"], "author")
        # A third person's commit counts as someone else, not as the author.
        r = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z", commit_author="carol"))["reviewers"][0]
        self.assertEqual((r["othersActiveDays"], r["authorActiveDays"], r["move"]), (4.0, None, "unclear"))
        # GitHub could not resolve a login: the PR author.
        p = self.shape(node(reviews=rv, committed="2026-12-06T00:00:00Z", commit_author=""))
        self.assertEqual(p["lastHuman"]["login"], "alice")
        self.assertEqual(p["reviewers"][0]["authorActiveDays"], 4.0)

    def test_whose_move(self):
        cr = lambda at="2026-12-01T00:00:00Z": [review(user("fp1"), "CHANGES_REQUESTED", at)]
        cm = [review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")]
        bob = {"author": user("bob"), "body": "", "createdAt": "2026-12-03T00:00:00Z"}
        cases = [
            (dict(requested=[user("fp1")]), "reviewer", "requested, no review yet"),
            (dict(requested=[user("fp1")], draft=True), "author", "draft"),
            (dict(requested=[user("fp1")], reviews=cm, events=[(user("fp1"), "2026-12-02T00:00:00Z")]),
             "reviewer", "re-requested after their review"),
            (dict(requested=[user("fp1")], reviews=cm, events=[(user("fp1"), "2026-11-20T00:00:00Z")]),
             "unclear", "commented; GitHub still lists them as requested"),
            (dict(requested=[user("fp1")], reviews=cm), "unclear", "commented; GitHub still lists them as requested"),
            (dict(reviews=[review(user("fp1"), "APPROVED", "2026-12-01T00:00:00Z")], draft=True), "done", "approved"),
            (dict(reviews=cr(), committed="2026-12-05T00:00:00Z"), "reviewer", "author active since their last review"),
            (dict(reviews=cr()), "author", "nothing from anyone else since their last review"),
            (dict(reviews=cr(), comments=[bob]), "unclear", "others active since their last review, author not"),
            (dict(reviews=cm, comments=[bob]), "unclear", "commented, not re-requested, PR active since"),
            (dict(reviews=cm), "unclear", "commented, not re-requested, nothing from others since"),
            (dict(reviews=[review(user("fp1"), "DISMISSED", "2026-12-01T00:00:00Z")]), "unclear",
             "no standing review and not requested"),
        ]
        for kw, who, why in cases:
            r = self.shape(node(**kw))["reviewers"][0]
            self.assertEqual((r["move"], r["moveWhy"]), (who, why), kw)

    def test_re_request_needs_request_after_latest_review(self):
        # #1714-like: requested, then a COMMENTED review; GitHub keeps the request.
        n = node(requested=[user("fp1")], events=[(user("fp1"), "2026-11-13T23:41:48Z")],
                 reviews=[review(user("fp1"), "COMMENTED", "2026-11-17T23:15:07Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["requestedNow"], r["reRequested"], r["requestedAt"]), (True, False, "2026-11-13T23:41:48Z"))
        self.assertEqual(r["waitDays"], 26.0)  # wait still measured from that request
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "commented; GitHub still lists them as requested"))
        # #1256 / #1570-like: reviewed, then requested again later.
        n = node(requested=[user("fp1")], events=[(user("fp1"), "2026-11-01T00:00:00Z"), (user("fp1"), "2026-11-25T00:00:00Z")],
                 reviews=[review(user("fp1"), "COMMENTED", "2026-11-20T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["reRequested"], r["waitDays"], r["move"]), (True, 15.0, "reviewer"))
        # CHANGES_REQUESTED: re-requested after the changes request, and the reverse order.
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-20T00:00:00Z")]
        r = self.shape(node(requested=[user("fp1")], reviews=cr, events=[(user("fp1"), "2026-11-25T00:00:00Z")]))["reviewers"][0]
        self.assertEqual((r["reRequested"], r["move"], r["moveWhy"]), (True, "reviewer", "re-requested after their review"))
        r = self.shape(node(requested=[user("fp1")], reviews=cr, events=[(user("fp1"), "2026-11-10T00:00:00Z")]))["reviewers"][0]
        self.assertEqual((r["reRequested"], r["move"], r["moveWhy"]),
                         (False, "unclear", "changes requested; GitHub still lists them as requested"))
        # Same instant is not "later".
        r = self.shape(node(requested=[user("fp1")], reviews=cr, events=[(user("fp1"), "2026-11-20T00:00:00Z")]))["reviewers"][0]
        self.assertFalse(r["reRequested"])
        # The auto-assign comment stands in for a missing request event.
        n = node(requested=[user("fp1")], comments=[auto_comment(fp="fp1", at="2026-11-25T00:00:00Z")], reviews=cr)
        self.assertTrue(self.shape(n)["reviewers"][0]["reRequested"])

    def test_merge_head_commit_is_not_an_answer(self):
        # #1744-like: changes requested, then only a 2-parent "Merge branch main" head commit.
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        kw = dict(reviews=cr, committed="2026-11-21T00:00:00Z", commit_author="alice")
        p = self.shape(node(parents=2, **kw))
        r = p["reviewers"][0]
        self.assertEqual(p["lastHuman"], {"login": "alice", "kind": "merge", "isAuthor": True})
        self.assertEqual((p["lastHumanActivityAt"], p["idleDays"]), ("2026-11-21T00:00:00Z", 19.0))  # idle unchanged
        self.assertEqual((r["authorActiveDays"], r["othersActiveDays"], r["mergeSinceReview"]), (None, None, True))
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "since their review, others added only merge commits (last 10 commits read)"))
        # The same commit with one parent is an answer.
        r = self.shape(node(parents=1, **kw))["reviewers"][0]
        self.assertEqual((r["authorActiveDays"], r["move"]), (19.0, "reviewer"))
        # A merge plus an author comment: the comment still counts.
        c = {"author": user("alice"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}
        r = self.shape(node(parents=2, comments=[c], **kw))["reviewers"][0]
        self.assertEqual((r["authorActiveDays"], r["move"]), (20.0, "reviewer"))
        # Commented, only a merge since.
        cm = [review(user("fp1"), "COMMENTED", "2026-11-19T00:00:00Z")]
        r = self.shape(node(parents=2, reviews=cm, committed="2026-11-21T00:00:00Z"))["reviewers"][0]
        self.assertEqual(r["moveWhy"], "commented, not re-requested; since then others added only merge commits (last 10 commits read)")

    def test_reviewer_spoke_after_author_answer(self):
        # #1744-like: changes requested, author replies in a review, reviewer comments again later.
        n = node(reviews=[review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:17:05Z"),
                          review(user("alice"), "COMMENTED", "2026-11-19T00:28:50Z")],
                 comments=[{"author": user("fp1"), "body": "", "createdAt": "2026-11-20T19:51:14Z"}],
                 committed="2026-11-20T18:46:55Z", parents=2)
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "author answered, then this reviewer was active again"))
        # Without the reviewer's later comment the author's reply makes it the reviewer's move.
        n["comments"]["nodes"] = n["recentComments"]["nodes"] = []
        self.assertEqual(self.shape(n)["reviewers"][0]["move"], "reviewer")

    def test_checks_need_action(self):
        only_action = {"checkRunCountsByState": [{"state": "ACTION_REQUIRED", "count": 1}, {"state": "SUCCESS", "count": 9}]}
        p = self.shape(node(rollup="FAILURE", contexts=only_action))
        self.assertEqual((p["checks"], p["failedChecks"], p["checksNeedAction"]), ("fail", 1, True))
        self.assertEqual(g.summarize([p], NOW)["failing"], 1)  # still failing CI in the counts
        mixed = {"checkRunCountsByState": [{"state": "ACTION_REQUIRED", "count": 1}, {"state": "FAILURE", "count": 4}]}
        p = self.shape(node(rollup="FAILURE", contexts=mixed))
        self.assertEqual((p["failedChecks"], p["checksNeedAction"]), (5, False))
        ctx_err = {"checkRunCountsByState": [{"state": "ACTION_REQUIRED", "count": 1}],
                   "statusContextCountsByState": [{"state": "ERROR", "count": 1}]}
        self.assertFalse(self.shape(node(rollup="FAILURE", contexts=ctx_err))["checksNeedAction"])
        self.assertFalse(self.shape(node(rollup="SUCCESS", contexts=only_action))["checksNeedAction"])

    def test_status_time_is_the_standing_review(self):
        n = node(reviews=[review(user("mt1"), "APPROVED", "2026-11-03T00:00:00Z"),
                          review(user("mt1"), "COMMENTED", "2026-11-05T00:00:00Z")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["statusDays"], r["lastReviewDays"], r["dismissed"]), (37.0, 35.0, False))
        r = self.shape(node(reviews=[review(user("mt1"), "DISMISSED", "2026-11-03T00:00:00Z")]))["reviewers"][0]
        self.assertEqual((r["status"], r["dismissed"]), ("Pending", True))

    def test_failed_check_count(self):
        ctx = {"checkRunCountsByState": [{"state": "FAILURE", "count": 2}, {"state": "TIMED_OUT", "count": 1},
                                         {"state": "SUCCESS", "count": 9}, {"state": "SKIPPED", "count": 3}],
               "statusContextCountsByState": [{"state": "ERROR", "count": 1}, {"state": "PENDING", "count": 4}]}
        self.assertEqual(self.shape(node(rollup="FAILURE", contexts=ctx))["failedChecks"], 4)
        self.assertIsNone(self.shape(node())["failedChecks"])  # no counts read

    def test_forged_comment_gives_no_wait_fallback(self):
        n = node(requested=[user("fp2")],
                 comments=[auto_comment(fp="fp2", author=user("mallory"), association="NONE")])
        r = self.shape(n)["reviewers"][0]
        self.assertEqual((r["via"], r["waitDays"]), ("manual", None))

    def test_stage_precedence(self):
        rv = lambda who, st: review(user(who), st, "2026-11-02T00:00:00Z")
        cases = [
            (dict(draft=True, reviews=[rv("mt1", "APPROVED")]), "draft"),
            (dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "CHANGES_REQUESTED")]), "author"),
            (dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "APPROVED")]), "merge"),
            (dict(reviews=[rv("fp1", "APPROVED")]), "reviewer"),
            (dict(reviews=[rv("zed", "CHANGES_REQUESTED")]), "author"),  # any human reviewer's feedback counts
            (dict(), "first"),
        ]
        for kw, want in cases:
            self.assertEqual(self.shape(node(**kw))["stage"], want, kw)

    def test_checks_and_mergeable(self):
        self.assertEqual(self.shape(node(rollup="ERROR"))["checks"], "fail")
        self.assertEqual(self.shape(node(rollup="EXPECTED"))["checks"], "pending")
        p = self.shape(node(mergeable="UNKNOWN"))
        self.assertEqual((p["mergeable"], p["conflict"]), ("UNKNOWN", False))
        self.assertTrue(self.shape(node(mergeable="CONFLICTING"))["conflict"])

    def test_human_idle_ignores_bots(self):
        n = node(committed="2026-11-01T00:00:00Z",
                 comments=[{"author": bot("coderabbitai"), "body": "", "createdAt": "2026-12-09T23:00:00Z"},
                           {"author": user("bob"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}],
                 reviews=[review(user("greptile-apps"), "COMMENTED", "2026-12-09T22:00:00Z")])
        p = self.shape(n)
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T00:00:00Z")
        self.assertEqual(p["idleDays"], 20.0)

    def test_idle_never_exceeds_age(self):
        # Head commit made long before the PR was opened, and no other activity.
        p = self.shape(node(created="2026-11-20T00:00:00Z", committed="2026-09-01T00:00:00Z"))
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T00:00:00Z")
        self.assertEqual((p["ageDays"], p["idleDays"]), (20.0, 20.0))

    def test_idle_buckets_compare_unrounded(self):
        # 7.04 and 6.96 days both round to 7.0; only the first is over 7.
        prs = [self.shape(node(number=n, created=c, committed=c))
               for n, c in ((1, "2026-12-02T23:00:00Z"), (2, "2026-12-03T01:00:00Z"))]
        self.assertEqual([p["idleDays"] for p in prs], [7.0, 7.0])
        self.assertEqual(g.summarize(prs, NOW)["idleHuman"][">7d"], 1)

    def test_idle_ranges_exclusive_and_sum_to_open(self):
        # Idle exactly 7, 14 and 30 days, a hair over each, 0 and 100 days.
        idle_days = (0, 7, 7.01, 14, 14.01, 30, 30.01, 100)
        prs = []
        for i, d in enumerate(idle_days):
            ts = datetime.fromtimestamp(NOW.timestamp() - d * 86400, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
            prs.append(self.shape(node(number=i, created=ts, committed=ts)))
        s = g.summarize(prs, NOW)
        self.assertEqual(s["idleHumanRanges"], {"<=7d": 2, "7-14d": 2, "14-30d": 2, ">30d": 2})
        self.assertEqual(sum(s["idleHumanRanges"].values()), s["open"])
        self.assertEqual(s["idleHuman"], {">7d": 6, ">14d": 4, ">30d": 2})  # cumulative figures unchanged
        self.assertEqual(s["idleHumanRanges"][">30d"], s["idleHuman"][">30d"])

    def test_failing_and_conflict_overlap_count(self):
        prs = [self.shape(node(number=1, rollup="FAILURE", mergeable="CONFLICTING")),
               self.shape(node(number=2, rollup="FAILURE")), self.shape(node(number=3, mergeable="CONFLICTING"))]
        s = g.summarize(prs, NOW)
        self.assertEqual((s["failing"], s["conflicts"], s["failingAndConflict"]), (2, 2, 1))

    def test_truncation_flagged(self):
        p = self.shape(node(totals={"req": 31, "reviews": 101, "comments": 101, "events": 101}))
        self.assertEqual(p["truncated"], ["review requests", "reviews", "comments", "request events"])
        self.assertEqual(self.shape(node())["truncated"], [])


class PeopleTest(unittest.TestCase):
    def test_waits_only_over_requested_rows(self):
        n1 = node(number=1, requested=[user("fp1")], events=[(user("fp1"), "2026-11-30T00:00:00Z")])
        n2 = node(number=2, reviews=[review(user("fp1"), "COMMENTED", "2026-12-01T00:00:00Z")])
        n3 = node(number=3, reviews=[review(user("fp1"), "APPROVED", "2026-12-01T00:00:00Z")])
        prs = [g.shape(n, FP, MT, NOW) for n in (n1, n2, n3)]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["total"], u["awaiting"], u["requestedNow"]), (3, 2, 1))
        self.assertEqual((u["oldestWait"], u["medianWait"]), (10.0, 10.0))
        self.assertEqual([r["number"] for r in u["prs"]], [1, 2, 3])  # requested, not re-requested, reviewed

    def test_drafts_left_out_of_waits(self):
        n1 = node(number=1, requested=[user("fp1")], events=[(user("fp1"), "2026-11-30T00:00:00Z")])
        n2 = node(number=2, draft=True, requested=[user("fp1")], events=[(user("fp1"), "2026-09-01T00:00:00Z")])
        n3 = node(number=3, draft=True, requested=[user("fp1")])  # no request date, but a draft
        prs = [g.shape(n, FP, MT, NOW) for n in (n1, n2, n3)]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["awaiting"], u["requestedNow"]), (3, 3))  # drafts still on the queue
        self.assertEqual((u["oldestWait"], u["medianWait"], u["unknownWait"]), (10.0, 10.0, 0))

    def test_no_pools_puts_everyone_outside_a_pool(self):
        prs = [g.shape(node(requested=[user("fp1"), user("mt1")]), set(), set(), NOW)]
        self.assertEqual({u["pool"] for u in g.people(prs, [], [])}, {"other"})


class PoolsTest(unittest.TestCase):
    def fetch(self, result):
        orig = g.request

        def fake(url, token, body=None, attempts=3):
            self.assertIn("/contents/.github/reviewer-pools.json", url)
            if isinstance(result, Exception):
                raise result
            return result
        g.request = fake
        err = io.StringIO()
        try:
            with redirect_stderr(err):
                return g.fetch_pools("t", "o", "r"), err.getvalue()
        finally:
            g.request = orig

    @staticmethod
    def content(obj):
        raw = obj if isinstance(obj, str) else json.dumps(obj)
        return {"content": __import__("base64").b64encode(raw.encode()).decode()}

    @staticmethod
    def http(code):
        return urllib.error.HTTPError("u", code, "err", {}, io.BytesIO(b""))

    def test_reads_pools(self):
        out, err = self.fetch(self.content({"firstPass": ["a"], "maintainers": ["b", "c"]}))
        self.assertEqual((out, err), ((["a"], ["b", "c"]), ""))

    def test_missing_file_degrades(self):
        out, err = self.fetch(self.http(404))
        self.assertIsNone(out)
        self.assertIn("warning: reviewer pools unavailable (file not found", err)

    def test_unusable_content_degrades(self):
        for result in ({}, {"content": "!!"}, self.content("not json"), self.content([1]), self.content("null"),
                       self.content({}), self.content({"firstPass": ["a"]}), self.content({"maintainers": ["b"]}),
                       self.content({"firstPass": "a", "maintainers": []}),
                       self.content({"firstPass": ["a", ""], "maintainers": []}),
                       self.content({"firstPass": [], "maintainers": [{"login": "x"}]})):
            out, err = self.fetch(result)
            self.assertIsNone(out, result)
            self.assertIn("warning: reviewer pools unavailable (unusable content", err)

    def test_invalid_trailing_base64_degrades(self):
        good = self.content({"firstPass": ["a"], "maintainers": ["b"]})["content"]
        out, err = self.fetch({"content": good + "!!!"})
        self.assertIsNone(out)
        self.assertIn("warning: reviewer pools unavailable (unusable content: Error(", err)

    def test_repeat_inside_a_pool_is_dropped(self):
        out, err = self.fetch(self.content({"firstPass": ["a", "b", "a"], "maintainers": ["c"]}))
        self.assertEqual((out, err), ((["a", "b"], ["c"]),
                                      "warning: reviewer pools: login 'a' in firstPass is already in firstPass, "
                                      "dropped the repeat\n"))

    def test_repeat_across_pools_stays_first_pass(self):
        out, err = self.fetch(self.content({"firstPass": ["a", "b"], "maintainers": ["c", "a"]}))
        self.assertEqual((out, err), ((["a", "b"], ["c"]),
                                      "warning: reviewer pools: login 'a' in maintainers is already in firstPass, "
                                      "dropped the repeat\n"))

    def test_case_only_variant_keeps_both(self):
        out, err = self.fetch(self.content({"firstPass": ["Alice"], "maintainers": ["alice"]}))
        self.assertEqual((out, err), ((["Alice"], ["alice"]),
                                      "warning: reviewer pools: login 'alice' in maintainers differs only in case "
                                      "from 'Alice' in firstPass, kept both\n"))

    def test_padded_login_is_stripped_then_a_repeat(self):
        out, err = self.fetch(self.content({"firstPass": ["alice", "alice "], "maintainers": [" bob\t"]}))
        self.assertEqual(out, (["alice"], ["bob"]))
        self.assertEqual(err.splitlines(), [
            "warning: reviewer pools: login 'alice ' in firstPass has surrounding whitespace, using 'alice'",
            "warning: reviewer pools: login 'alice' in firstPass is already in firstPass, dropped the repeat",
            "warning: reviewer pools: login ' bob\\t' in maintainers has surrounding whitespace, using 'bob'"])

    def test_blank_login_is_unusable(self):
        for blank in (" ", "\t "):
            out, err = self.fetch(self.content({"firstPass": ["a", blank], "maintainers": []}))
            self.assertIsNone(out)
            self.assertEqual(err, "warning: reviewer pools unavailable (unusable content: ValueError('firstPass must "
                                  "be a list of non-empty logins')), everyone is shown as not in a pool\n")

    def test_wrapped_base64_is_accepted(self):
        pools = {"firstPass": [f"reviewer-{i}" for i in range(9)], "maintainers": ["m1", "m2", "m3", "m4"]}
        flat = self.content(pools)["content"]
        wrapped = "\n".join(flat[i:i + 60] for i in range(0, len(flat), 60)) + "\n"
        self.assertGreater(wrapped.count("\n"), 2)
        out, err = self.fetch({"content": wrapped})
        self.assertEqual((out, err), ((pools["firstPass"], pools["maintainers"]), ""))

    def test_other_failures_fail_the_run(self):
        for exc in (self.http(503), self.http(500), self.http(403), self.http(429),
                    urllib.error.URLError("down"), TimeoutError("slow")):
            with self.assertRaises(type(exc), msg=repr(exc)):
                self.fetch(exc)

    def test_build_marks_pools_missing(self):
        orig = (g.fetch_pools, g.fetch_prs)
        g.fetch_pools = lambda *a: None
        g.fetch_prs = lambda *a: [node(requested=[user("fp1")])]
        try:
            data = g.build("t", "o", "r", NOW)
        finally:
            g.fetch_pools, g.fetch_prs = orig
        self.assertTrue(data["poolsMissing"])
        self.assertEqual([u["pool"] for u in data["people"]], ["other"])


class IndependenceTest(unittest.TestCase):
    def test_no_issue_reads(self):
        with open(os.path.join(g.HERE, "generate.py"), encoding="utf-8") as f:
            src = f.read()
        self.assertNotIn("/issues", src)
        self.assertNotIn("BOARD", src)
        self.assertNotIn("1346", src)


def read_src(name):
    with open(os.path.join(g.HERE, name), encoding="utf-8") as f:
        return f.read()


def reviewers_src():
    """The reviewers page's code: the shared script it loads, then its own template."""
    return read_src("shared.js") + read_src("reviewers.html")


def page_script(template, data, root="../"):
    """A rendered page's scripts in load order, with the shared script it loads put inline."""
    page = g.render(read_src(template), data)
    blocks = re.findall(r'<script(?: src="([^"]+)")?>(.*?)</script>', page, re.S)
    # Every page: its DATA block, the shared script, its own code; the main page has its old-link redirect first.
    want = ([""] if template == "main.html" else []) + ["", root + "assets/shared.js", ""]
    assert [src for src, _ in blocks] == want, blocks
    return "\n".join(read_src(os.path.basename(src)) if src else body for src, body in blocks)


def _page_js(names):
    page = reviewers_src()
    src = []
    for name in names:
        m = re.search(rf"^(?:const|function) {name}\b.*?(?=^(?:const|function|//|for|\$)|\Z)", page, re.S | re.M)
        src.append(m.group(0))
    return "\n".join(src)


LAYOUT_FNS = ("esc", "GEN", "since", "dur", "STAGE_CLASS", "STAGE_TIP", "TAG_ORDER", "TAG_LABEL", "TAG_WHO", "STATUS", "person",
              "prLink", "CHECKS", "checksCell", "stageCell", "revLabel", "revClass", "staleNote", "ACT", "starCell",
              "reviewerCell", "prCells", "truncCell", "ago", "reviewStatus", "requestText", "theirReviewCell",
              "personHead", "NUM_HEAD")


def js_prefix(gen="2026-12-10T00:00:00Z"):
    """What the page's functions read from DATA: the stage labels and the generation time."""
    return f"const DATA = {json.dumps({'generatedAtIso': gen})};\nconst L = {json.dumps(g.STAGES)};\n"


def layout(items):
    """Run the page's own cell functions in node. items: [(row, pr, login)].

    Returns, per item, this reviewer's review pill (class, text, tooltip), the
    Other reviewers cell, the shared cells, and the per-reviewer header for that login."""
    js = js_prefix() + _page_js(LAYOUT_FNS) + """
const items = JSON.parse(process.argv[1]);
console.log(JSON.stringify(items.map(([r, p, login]) => {
  const pill = theirReviewCell(r).match(/<span class="pill (\\w+)" title="([^"]*)">([^<]*)<\\/span>/);
  return {cls: pill[1], tip: pill[2], label: pill[3], others: reviewerCell(p, login),
          shared: prCells(p), head: personHead(login)};
})));"""
    out = subprocess.run(["node", "-e", js, json.dumps(items)], capture_output=True, text=True, check=True)
    return json.loads(out.stdout)


class RoundSixTest(unittest.TestCase):
    """Rows must never contradict themselves or say more than the data."""
    AP = "2026-11-20T00:00:00Z"

    def row(self, **kw):
        return g.shape(node(**kw), FP, MT, NOW)

    def test_approved_then_re_requested_is_reviewers_move(self):
        n1 = dict(number=1, requested=[user("fp1")], reviews=[review(user("fp1"), "APPROVED", self.AP)],
                  events=[(user("fp1"), "2026-11-01T00:00:00Z"), (user("fp1"), "2026-11-25T00:00:00Z")])
        p = self.row(**n1)
        r = p["reviewers"][0]
        self.assertEqual((r["status"], r["reRequested"], r["reviewed"]), ("Approved", True, True))
        self.assertEqual((r["move"], r["moveWhy"]), ("reviewer", "re-requested after their review"))
        self.assertEqual((p["stage"], p["approvals"]), ("reviewer", ["first-pass"]))  # the turn still reads the approval
        u = g.people([p], sorted(FP), sorted(MT))[0]
        # Counts unchanged: Awaiting is "not approved".
        self.assertEqual((u["awaiting"], u["requestedNow"], u["oldestWait"], u["unhealthy"]), (0, 0, None, 0))
        self.assertEqual(u["prs"][0]["move"], "reviewer")
        # On a draft the same row is the author's move.
        r = self.row(draft=True, **n1)["reviewers"][0]
        self.assertEqual((r["reviewed"], r["move"], r["moveWhy"]), (True, "author", "draft"))

    def test_layout_template(self):
        page = reviewers_src()
        # Both tables build their shared cells from one helper, in the same order.
        shared_head = "${c.pr}${c.title}${c.author}${c.age}${c.idle}"
        self.assertEqual(page.count(shared_head), 2)
        self.assertEqual(page.count("${c.checks}${c.stage}</tr>"), 2)
        self.assertEqual(page.count('<td class="pr-title">'), 1)  # only inside prCells
        self.assertIn("<td>${reviewerCell(p, u.login)}</td>", page)
        for gone in ("Next move", "On the PR", "lastActivity", "othersText", 'class="sr"', 'class="meta"',
                     'tr class="${r.move', "Approved, no action.", "Approved, then re-requested.", "yellow bar",
                     "grey rows", "as far as the data shows", "not re-requested\"", "table.ptable td"):
            self.assertNotIn(gone, page)
        self.assertIn("over awaiting, requested-now, non-draft PRs with a known date.", page)

    def test_real_commit_before_merge_head_counts(self):
        # #1744-like: changes requested, author commit, then a merge head 27 s later.
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:17:05Z")]
        recent = [("2026-11-18T00:00:00Z", "alice", 1), ("2026-11-20T18:46:28Z", "alice", 1),
                  ("2026-11-20T18:46:55Z", "alice", 2)]
        p = self.row(reviews=cr, committed="2026-11-20T18:46:55Z", commit_author="alice", parents=2, recent=recent)
        r = p["reviewers"][0]
        self.assertEqual(p["lastHuman"]["kind"], "merge")  # head still sets last activity and idle
        self.assertEqual(p["lastHumanActivityAt"], "2026-11-20T18:46:55Z")
        self.assertEqual((r["authorActiveDays"], r["mergeSinceReview"], r["move"]), (19.2, False, "reviewer"))

    def test_only_merges_among_fetched_commits(self):
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        recent = [("2026-11-10T00:00:00Z", "alice", 1), ("2026-11-20T00:00:00Z", "alice", 2), ("2026-11-21T00:00:00Z", "bob", 2)]
        r = self.row(reviews=cr, committed="2026-11-21T00:00:00Z", parents=2, recent=recent)["reviewers"][0]
        self.assertEqual((r["authorActiveDays"], r["othersActiveDays"], r["mergeSinceReview"]), (None, None, True))
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "since their review, others added only merge commits (last 10 commits read)"))
        # A reviewer's own non-merge commit after the review means it is not "only merges".
        recent.append(("2026-11-22T00:00:00Z", "fp1", 1))
        # The reviewer's own non-merge commit does not hide the others' merges.
        r = self.row(reviews=cr, committed="2026-11-22T00:00:00Z", recent=recent)["reviewers"][0]
        self.assertTrue(r["mergeSinceReview"])
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "since their review, others added only merge commits (last 10 commits read)"))

    def test_round7_others_axis_wording(self):
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        cm = [review(user("fp1"), "COMMENTED", "2026-11-19T00:00:00Z")]
        own_c = {"author": user("fp1"), "body": "", "createdAt": "2026-11-25T00:00:00Z"}
        # Reviewer's own later comment, nobody else.
        for rv, want in ((cr, ("author", "nothing from anyone else since their last review")),
                         (cm, ("unclear", "commented, not re-requested, nothing from others since"))):
            p = self.row(reviews=rv, comments=[own_c])
            r = p["reviewers"][0]
            self.assertEqual((r["move"], r["moveWhy"]), want)
            self.assertEqual(p["lastHuman"]["login"], "fp1")  # the last-activity line names this reviewer
        # Reviewer's own non-merge commit, then the author's merge.
        recent = [("2026-11-20T00:00:00Z", "fp1", 1), ("2026-11-21T00:00:00Z", "alice", 2)]
        for rv, want in ((cr, ("unclear", "since their review, others added only merge commits (last 10 commits read)")), (cm, ("unclear", "commented, not re-requested; since then others added only merge commits (last 10 commits read)"))):
            r = self.row(reviews=rv, committed="2026-11-21T00:00:00Z", commit_author="alice", parents=2,
                         recent=recent)["reviewers"][0]
            self.assertEqual((r["mergeSinceReview"], r["move"], r["moveWhy"]), (True,) + want)
        # Reviewer's own merge is the only later commit: nobody else was active.
        recent = [("2026-11-10T00:00:00Z", "alice", 1), ("2026-11-21T00:00:00Z", "fp1", 2)]
        for rv, want in ((cr, ("author", "nothing from anyone else since their last review")),
                         (cm, ("unclear", "commented, not re-requested, nothing from others since"))):
            r = self.row(reviews=rv, committed="2026-11-21T00:00:00Z", commit_author="fp1", parents=2,
                         recent=recent)["reviewers"][0]
            self.assertEqual((r["mergeSinceReview"], r["move"], r["moveWhy"]), (False,) + want)

    def test_after_author_uses_timestamps_not_rounded_days(self):
        # Reviewer comment 65 minutes after the author's commit: Unclear at every generation time.
        n = node(reviews=[review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")],
                 comments=[{"author": user("fp1"), "body": "", "createdAt": "2026-11-20T19:51:00Z"}],
                 committed="2026-11-20T18:46:00Z", commit_author="alice")
        for minutes in range(0, 240, 6):
            now = datetime.fromtimestamp(NOW.timestamp() + minutes * 60, timezone.utc)
            r = g.shape(n, FP, MT, now)["reviewers"][0]
            self.assertEqual((r["activeAfterAuthor"], r["move"]), (True, "unclear"), minutes)

    def test_approved_with_older_request_stays_no_action(self):
        for at in ("2026-11-10T00:00:00Z", self.AP):  # earlier, and the same instant
            p = self.row(requested=[user("fp1")], reviews=[review(user("fp1"), "APPROVED", self.AP)],
                         events=[(user("fp1"), at)])
            r = p["reviewers"][0]
            self.assertEqual((r["reRequested"], r["reviewed"], r["move"]), (False, True, "done"), at)
            self.assertEqual(g.people([p], sorted(FP), sorted(MT))[0]["awaiting"], 0)

    def test_reviewer_commit_after_author_answer(self):
        # Changes requested, author comments, then the reviewer pushes the head commit.
        n = node(reviews=[review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")],
                 comments=[{"author": user("alice"), "body": "", "createdAt": "2026-11-20T00:00:00Z"}],
                 committed="2026-11-22T00:00:00Z", commit_author="fp1")
        r = g.shape(n, FP, MT, NOW)["reviewers"][0]
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "author answered, then this reviewer was active again"))

    def test_merge_reason_does_not_name_a_branch(self):
        cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-19T00:00:00Z")]
        r = g.shape(node(reviews=cr, committed="2026-11-21T00:00:00Z", parents=2), FP, MT, NOW)["reviewers"][0]
        self.assertEqual(r["moveWhy"], "since their review, others added only merge commits (last 10 commits read)")

    def test_dismissed_and_still_requested_says_dismissed(self):
        r = self.row(requested=[user("fp1")], reviews=[review(user("fp1"), "DISMISSED", self.AP)],
                     events=[(user("fp1"), "2026-11-10T00:00:00Z")])["reviewers"][0]
        self.assertEqual((r["move"], r["moveWhy"]), ("unclear", "review dismissed; GitHub still lists them as requested"))

    @needs_node
    def test_rendered_per_reviewer_cells(self):
        ev = lambda *ts: [(user("fp1"), t) for t in ts]
        AP = self.AP
        cases = [
            ("not reviewed, requested", dict(requested=[user("fp1"), user("mt1")], events=ev("2026-11-30T00:00:00Z")),
             dict(cls="mute", label="not reviewed", tip="Not reviewed yet \u00b7 requested 10d ago \u00b7 assigned manually")),
            ("commented, re-requested", dict(requested=[user("fp1")], reviews=[review(user("fp1"), "COMMENTED", AP)],
                                              events=ev("2026-11-25T00:00:00Z")),
             dict(cls="info", label="commented, re-requested",
                  tip="Commented 20d ago \u00b7 re-requested 15d ago \u00b7 assigned manually")),
            ("approved", dict(reviews=[review(user("fp1"), "APPROVED", AP)]),
             dict(cls="ok", label="approved", tip="Approved 20d ago \u00b7 assigned manually")),
            ("dismissed", dict(reviews=[review(user("fp1"), "DISMISSED", "2026-11-03T00:00:00Z")]),
             dict(cls="mute", label="dismissed", tip="Review dismissed (submitted 37d ago) \u00b7 not requested now \u00b7 assigned manually")),
            ("requested, no date", dict(requested=[user("fp1")]),
             dict(cls="mute", label="not reviewed", tip="Not reviewed yet \u00b7 requested, date unknown \u00b7 assigned manually")),
        ]
        items = []
        for _, kw, _ in cases:
            p = g.shape(node(**kw), FP, MT, NOW)
            r = g.people([p], sorted(FP), sorted(MT))
            row = next(u for u in r if u["login"] == "fp1")["prs"][0]
            items.append((row, p, "fp1"))
        got = layout(items)
        for (name, _, want), o in zip(cases, got):
            self.assertEqual({k: o[k] for k in want}, want, name)
            self.assertNotRegex(o["tip"], r"Review dismissed \d")
        # Other reviewers: same pills as the Reviewers column, minus this person; "none" when alone.
        self.assertIn("mt1: not reviewed", got[0]["others"])
        self.assertNotIn("fp1", got[0]["others"])
        self.assertEqual(got[1]["others"], '<span class="mute">none</span>')
        # Headers: ten columns, the review column named after the reviewer.
        heads = layout([(items[0][0], items[0][1], "Aksha1812"), (items[0][0], items[0][1], "allenss-amazon")])
        base = ["PR", "Title", "Author", "Age", "Idle", None, "Other reviewers", "Checks", "Status"]
        for o, login in zip(heads, ("Aksha1812", "allenss-amazon")):
            self.assertEqual(o["head"], [h or f"{login}'s review" for h in base])
        self.assertEqual(layout([(items[0][0], items[0][1], "<b>x</b>")])[0]["head"][5], "&lt;b&gt;x&lt;/b&gt;'s review")

GEN_ISO = "2026-12-10T00:00:00Z"
# The fetch time keeps its microseconds; generatedAtIso (and every exact value) uses the whole second.
FIXTURE_NOW = datetime(2026, 12, 10, 0, 0, 0, 654321, tzinfo=timezone.utc)
# Nearby inputs: (event timestamp, what the page prints) as of GEN_ISO.
NEARBY = [
    ("2026-12-10T00:00:00Z", "<1h"),       # exactly 0 seconds
    ("2026-12-09T23:00:01Z", "<1h"),       # 59 min 59 s
    ("2026-12-09T23:00:00Z", "1h"),        # exactly 1 hour
    ("2026-12-09T00:01:00Z", "23h"),       # 23 h 59 min
    ("2026-12-09T00:00:00Z", "1d"),        # exactly 24 hours
    ("2026-12-08T00:01:00Z", "1d"),        # 47 h 59 min
    ("2026-12-09T22:59:59.999Z", "1h"),    # fractional seconds, 1 h 0 min 0.001 s
    ("2026-12-09T23:00:00.001Z", "<1h"),   # fractional seconds, 59 min 59.999 s
    (None, "-"),                           # null timestamp
    ("2026-12-10T00:05:00Z", "<1h"),       # 5 minutes after the generation time
    ("2026-12-09T22:34:48Z", "1h"),        # 1.42 hours
    ("2026-12-09T01:10:48Z", "22h"),       # 22.82 hours
    ("2026-12-08T00:43:12Z", "1d"),        # 1.97 days
]


def fixture_nodes():
    """PRs whose rounded day values print a different hour or day than the exact time."""
    ev = lambda login, at: (user(login), at)
    return [
        node(number=1, created="2026-12-09T22:34:48Z", committed="2026-12-09T22:34:48Z",
             requested=[user("fp1")], events=[ev("fp1", "2026-12-09T22:40:00.250Z")]),
        node(number=2, created="2026-12-08T00:43:12Z", committed="2026-12-09T22:51:00Z",
             requested=[user("fp1"), user("mt1")], reviews=[review(user("mt1"), "COMMENTED", "2026-12-09T00:00:01Z")],
             events=[ev("fp1", "2026-12-09T01:10:48Z"), ev("mt1", "2026-12-09T12:00:00Z")]),
        node(number=3, created="2026-11-01T00:00:00Z", committed="2026-11-02T00:00:00Z",
             requested=[user("mt1")],
             reviews=[review(user("fp1"), "APPROVED", "2026-12-10T00:05:00Z"),
                      review(user("fp2"), "DISMISSED", "2026-12-08T00:01:00Z")]),
        node(number=4, draft=True, created="2026-12-09T00:00:00Z", committed="2026-12-09T00:00:00Z",
             requested=[user("fp2")], events=[ev("fp2", "2026-12-09T00:00:00Z")]),
    ]


def fixture_data():
    prs = [g.shape(n, FP, MT, FIXTURE_NOW) for n in fixture_nodes()]
    return {"summary": g.summarize(prs, FIXTURE_NOW), "people": g.people(prs, sorted(FP), sorted(MT)), "prs": prs}


STATUS_ADDED = {"staleApproval", "approvalTag", "newAuthorActivity", "newAuthorActivityKind", "newAuthorActivityAt",
                "newAuthorActivityAlso"}
ADDED = {"reviewer": {"statusAt", "waitSeconds"} | STATUS_ADDED, "row": {"statusAt", "waitSeconds"} | STATUS_ADDED,
         "person": {"oldestWaitSeconds", "medianWaitSeconds"}, "pr": {"approvals"},
         "summary": {"medianAgeSeconds", "medianIdleHumanSeconds", "approvalTags", "approvalTagsFirstPassOrReviewer",
                     "approvalTagsMaintainerAndOther"}, "oldest": {"ageSeconds"}}
# Values the Status change replaced on purpose (the turn keys); compared on their own in test_turn_values.
CHANGED = {"pr": {"stage"}, "summary": {"stages"}}


def drop_changed(d):
    for k in CHANGED["summary"]:
        d["summary"].pop(k)
    for p in d["prs"]:
        for k in CHANGED["pr"]:
            p.pop(k)
    return d


def strip_added(d):
    """fixture_data() minus the fields this change added, to compare with 51eaadb's output."""
    d = json.loads(json.dumps(d))
    for k in ADDED["summary"]:
        d["summary"].pop(k)
    for k in ADDED["oldest"]:
        d["summary"]["oldest"].pop(k)
    for u in d["people"]:
        for k in ADDED["person"]:
            u.pop(k)
        for r in u["prs"]:
            for k in ADDED["row"]:
                r.pop(k)
    for p in d["prs"]:
        for k in ADDED["pr"]:
            p.pop(k)
        for r in p["reviewers"]:
            for k in ADDED["reviewer"]:
                r.pop(k)
    return drop_changed(d)


class ExactFieldsTest(unittest.TestCase):
    """Exact fields beside the rounded ones; the rounded ones stay as they were."""

    def test_existing_fields_unchanged(self):
        # Golden: 51eaadb's generator on the same fixture (tests/fixtures/exact_hours_51eaadb.json).
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "exact_hours_51eaadb.json")) as f:
            golden = json.load(f)
        data = fixture_data()
        self.assertEqual(strip_added(data), drop_changed(json.loads(json.dumps(golden))))
        # And nothing else was added.
        self.assertEqual(set(data["summary"]) - set(golden["summary"]), ADDED["summary"])
        self.assertEqual(set(data["people"][0]) - set(golden["people"][0]), ADDED["person"])
        self.assertEqual(set(data["prs"][0]["reviewers"][0]) - set(golden["prs"][0]["reviewers"][0]), ADDED["reviewer"])
        self.assertEqual(set(data["prs"][0]) - set(golden["prs"][0]), ADDED["pr"])

    def test_turn_values(self):
        # The old stages of the same fixture were review, review, approved, draft.
        d = fixture_data()
        self.assertEqual([(p["number"], p["stage"], p["approvals"]) for p in d["prs"]],
                         [(1, "first", []), (2, "reviewer", []), (3, "reviewer", ["first-pass"]), (4, "draft", [])])
        # #2: mt1 commented, then the head commit (no linked user, so the author's) answered it.
        self.assertEqual(d["summary"]["stages"], {"draft": 1, "merge": 0, "author": 0, "first": 1, "reviewer": 2})

    def test_exact_values(self):
        d = fixture_data()
        s = d["summary"]
        ages = sorted([1.42 * 3600, 47.28 * 3600, 39 * 86400, 24 * 3600])
        self.assertAlmostEqual(s["medianAgeSeconds"], (ages[1] + ages[2]) / 2, places=3)
        self.assertEqual(s["oldest"]["number"], 3)
        self.assertEqual(s["oldest"]["ageSeconds"], 39 * 86400.0)
        # PR 3's latest activity is an approval 5 minutes after the generation time: -300 seconds.
        idle = sorted([1.42 * 3600, 1.15 * 3600, -300.0, 24 * 3600])
        self.assertAlmostEqual(s["medianIdleHumanSeconds"], (idle[1] + idle[2]) / 2, places=3)
        r = {(p["number"], x["login"]): x for p in d["prs"] for x in p["reviewers"]}
        self.assertEqual(r[(1, "fp1")]["waitSeconds"], 4799.75)  # fractional request time
        self.assertEqual(r[(2, "mt1")]["statusAt"], "2026-12-09T00:00:01Z")
        self.assertEqual(r[(3, "fp1")]["statusAt"], "2026-12-10T00:05:00Z")
        self.assertEqual(r[(3, "fp2")]["statusAt"], "2026-12-08T00:01:00Z")  # dismissed: submitted time
        self.assertIsNone(r[(3, "mt1")]["waitSeconds"])
        self.assertIsNone(r[(3, "mt1")]["statusAt"])
        fp1 = next(u for u in d["people"] if u["login"] == "fp1")
        self.assertEqual(fp1["oldestWaitSeconds"], 82152.0)  # 22.82 hours
        self.assertEqual(fp1["medianWaitSeconds"], (4799.75 + 82152.0) / 2)
        fp2 = next(u for u in d["people"] if u["login"] == "fp2")  # only a draft: no wait statistics
        self.assertEqual((fp2["oldestWaitSeconds"], fp2["medianWaitSeconds"]), (None, None))

    def test_exact_median_straddling_a_day(self):
        # Two waits, 23 h 30 min and 24 h 10 min: the exact median is 23 h 50 min (rounded fields say 1.0 day).
        prs = [g.shape(node(number=n, requested=[user("fp1")], events=[(user("fp1"), at)]), FP, MT, NOW)
               for n, at in ((1, "2026-12-09T00:30:00Z"), (2, "2026-12-08T23:50:00Z"))]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        self.assertEqual((u["medianWait"], u["oldestWait"]), (1.0, 1.0))
        self.assertEqual(u["medianWaitSeconds"], 85800.0)
        self.assertEqual(u["oldestWaitSeconds"], 87000.0)


class DurationTest(unittest.TestCase):
    """Every duration: exact time from the event to generatedAtIso, whole hours under a day, then whole days."""
    DECIMAL = re.compile(r"\d\.\d+\s*[dh]\b|NaN")

    def run_js(self, body, names=LAYOUT_FNS, gen=GEN_ISO, pre=""):
        js = js_prefix(gen) + pre + _page_js(names) + "\n" + body
        return json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)

    @needs_node
    def test_nearby_inputs(self):
        got = self.run_js(f"console.log(JSON.stringify({json.dumps([t for t, _ in NEARBY])}.map(t => dur(since(t)))));")
        self.assertEqual(got, [want for _, want in NEARBY])
        # The generation time, not the browser clock: a page generated a day later prints a day more.
        got = self.run_js('console.log(JSON.stringify(dur(since("2026-12-09T00:00:00Z"))));', gen="2026-12-11T00:00:00Z")
        self.assertEqual(got, "2d")

    @needs_node
    def test_table_cells_and_tooltips(self):
        d = fixture_data()
        prs = {p["number"]: p for p in d["prs"]}
        rows = {(u["login"], r["number"]): r for u in d["people"] for r in u["prs"]}
        items = [(rows[("fp1", 1)], prs[1], "fp1"), (rows[("fp1", 2)], prs[2], "fp1"), (rows[("mt1", 2)], prs[2], "mt1"),
                 (rows[("fp1", 3)], prs[3], "fp1"), (rows[("fp2", 3)], prs[3], "fp2"), (rows[("mt1", 3)], prs[3], "mt1"),
                 (rows[("fp2", 4)], prs[4], "fp2")]
        got = layout(items)
        cells = [(o["shared"]["age"], o["shared"]["idle"]) for o in got]
        td = lambda x: f'<td class="num">{x}</td>'
        self.assertEqual(cells[0], (td("1h"), td("1h")))      # opened 1.42 h ago (rounded data: "2h")
        self.assertEqual(cells[1], (td("1d"), td("1h")))      # 1.97 days ("2d"); idle 1.15 h ("<1h")
        self.assertEqual(cells[3], (td("39d"), td("<1h")))  # idle: an approval 5 minutes after the generation time
        self.assertEqual(cells[6], (td("1d"), td("1d")))      # exactly 24 hours
        tips = [o["tip"] for o in got]
        self.assertEqual(tips[0], "Not reviewed yet \u00b7 requested 1h ago \u00b7 assigned manually")  # fractional seconds
        self.assertEqual(tips[1], "Not reviewed yet \u00b7 requested 22h ago \u00b7 assigned manually")  # 22.82 h ("1d")
        self.assertEqual(tips[2], "Commented 23h ago \u00b7 re-requested 12h ago \u00b7 assigned manually")  # 23 h 59 min 59 s
        self.assertEqual(tips[3], "Approved &lt;1h ago \u00b7 assigned manually")  # 5 minutes after the generation time
        self.assertEqual(tips[4], "Review dismissed (submitted 1d ago) \u00b7 not requested now \u00b7 assigned manually")  # 47 h 59 min
        self.assertEqual(tips[5], "Not reviewed yet \u00b7 requested, date unknown \u00b7 assigned manually")  # null
        for o in got:
            self.assertIsNone(self.DECIMAL.search(json.dumps(o)), o)

    @needs_node
    def test_cards_and_person_summary(self):
        d = fixture_data()
        names = LAYOUT_FNS + ("nPRs", "REVIEW_COL", "personHtml", "cards")
        pre = f"""const S = {json.dumps(d["summary"])};
const prByNum = Object.fromEntries({json.dumps(d["prs"])}.map(p => [p.number, p]));
DATA.repo = "o/r";
"""
        got = self.run_js(f"""const people = {json.dumps(d["people"])};
console.log(JSON.stringify({{cards: cards.map(c => c[0]),
  people: people.map(u => [u.login, ...[...personHtml(u).matchAll(/<b>([^<]*)<\\/b><span class="lbl">(oldest|median) wait/g)].map(m => m[1])])}}));""",
                          names=names, pre=pre)
        # median age: (24 h + 47.28 h) / 2 = 35.64 h; oldest 39 days; median idle (1.15 h + 1.42 h) / 2 = 1.29 h.
        self.assertEqual([got["cards"][1], got["cards"][2], got["cards"][-1]],
                         ["1d", '<a href="https://x/3">39d</a>', "1h"])
        # fp1: waits 1.33 h and 22.82 h, oldest 22h, median 12.08 h. mt1: one wait (re-request, 12 h).
        self.assertEqual(got["people"], [["fp1", "22h", "12h"], ["fp2", "-", "-"], ["mt1", "12h", "12h"]])
        self.assertIsNone(self.DECIMAL.search(json.dumps(got)))
        # Median of two waits straddling 24 hours (23 h 30 min, 24 h 10 min): exact median 23 h 50 min.
        prs = [g.shape(node(number=n, requested=[user("fp1")], events=[(user("fp1"), at)]), FP, MT, NOW)
               for n, at in ((1, "2026-12-09T00:30:00Z"), (2, "2026-12-08T23:50:00Z"))]
        u = g.people(prs, sorted(FP), sorted(MT))[0]
        got = self.run_js(f"console.log(JSON.stringify([dur({json.dumps(u['oldestWaitSeconds'])}), dur({json.dumps(u['medianWaitSeconds'])})]));")
        self.assertEqual(got, ["1d", "23h"])

    def test_every_duration_goes_through_the_formatter(self):
        page = reviewers_src()
        for expr in ("dur(S.medianAgeSeconds)", "dur(S.oldest.ageSeconds)", "dur(S.medianIdleHumanSeconds)",
                     "dur(u.oldestWaitSeconds)", "dur(u.medianWaitSeconds)", "dur(since(p.createdAt))",
                     "dur(since(p.lastHumanActivityAt))", "${dur(x)} ago", "${dur(since(r.statusAt))} ago",
                     "ago(since(r.statusAt))", "ago(since(r.requestedAt))", "const GEN = Date.parse(DATA.generatedAtIso);"):
            self.assertIn(expr, page)
        # No duration is printed from a rounded ...Days field any more.
        self.assertNotRegex(page, r"dur\([^)]*Days|dur\(S\.medianAge\)|dur\(u\.(oldest|median)Wait\)|ago\(r\.\w+Days\)")
        self.assertNotRegex(page, r"\bd1\(|\bdd\(|toFixed")
        # Sorting reads the same exact seconds the cells print.
        self.assertIn('const sortState = {key: "ageSort", dir: -1};', page)
        self.assertIn('data-k="ageSort"><button type="button">Age</button>', page)
        self.assertIn("p.ageSort = since(p.createdAt);", page)
        self.assertIn("p.idleSort = since(p.lastHumanActivityAt) ?? -Infinity;", page)
        self.assertIn('<button type="button">Idle</button>', page)
        self.assertNotRegex(page, r"key: \"\w*Days\"|data-k=\"\w*Days\"|Sort = p\.\w*Days")

    @needs_node
    def test_sort_follows_printed_values(self):
        # Pairs in the same 0.1-day step that print different values. In each pair the lower PR number is the
        # one a rounded sort (tie, then PR number) puts first: #1 22.5 h above #2 21.5 h (both 0.9 d) is wrong
        # youngest first; #3 167 h ("6d") above #4 169 h ("7d"), both 7.0 d, is wrong oldest first.
        hours = {1: 22.5, 2: 21.5, 3: 167, 4: 169, 5: 400}
        iso = lambda h: datetime.fromtimestamp(NOW.timestamp() - h * 3600, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        prs = [g.shape(node(number=n, created=iso(h), committed=iso(h)), FP, MT, NOW) for n, h in hours.items()]
        self.assertEqual([p["ageDays"] for p in prs[:4]], [0.9, 0.9, 7.0, 7.0])
        self.assertEqual([p["idleDays"] for p in prs[:4]], [0.9, 0.9, 7.0, 7.0])
        data = {"repo": "o/r", "poolsMissing": False, "generatedAt": "2026-12-10 00:00 UTC",
                "generatedAtIso": "2026-12-10T00:00:00Z", "stageLabels": g.STAGES,
                "summary": g.summarize(prs, NOW), "people": g.people(prs, sorted(FP), sorted(MT)), "prs": prs}
        heads = re.findall(r'<th( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("reviewers.html"))
        script = page_script("reviewers.html", data)
        # A fake DOM with just what the page script touches; header clicks call the page's own handlers.
        js = """globalThis.FAKE = (() => {
  const el = () => ({value: "", checked: true, innerHTML: "", textContent: "", hidden: false, addEventListener() {}});
  const els = {}, tbody = el();
  const heads = JSON.parse(process.argv[1]).map(([num, k, label]) => { const h = {label, dataset: {k},
    classList: {contains: c => c === "num" && !!num}, setAttribute() {}, removeAttribute() {}};
    h.querySelector = () => ({addEventListener: (e, f) => { h.click = f; }}); return h; });
  globalThis.document = {getElementById: id => els[id] ??= el(), querySelectorAll: () => heads, querySelector: () => tbody};
  return {heads, tbody};
})();
""" + script + """
{
  const rows = () => FAKE.tbody.innerHTML.split("<tr>").slice(1).map(r =>
    [+r.match(/>#(\\d+)</)[1], ...[...r.matchAll(/<td class="num">([^<]*)<\\/td>/g)].map(m => m[1])]);
  const click = label => FAKE.heads.find(h => h.label === label).click();
  const out = {initial: rows()};
  click("Age"); out.ageAsc = rows(); click("Age"); out.ageDesc = rows();
  click("Idle"); out.idleDesc = rows(); click("Idle"); out.idleAsc = rows();
  console.log(JSON.stringify(out));
  process.exit(0);  // the page's freshness setInterval would keep node running
}"""
        got = json.loads(subprocess.run(["node", "-e", js, json.dumps(heads)], capture_output=True, text=True,
                                        check=True).stdout)
        oldest_first = [5, 4, 3, 1, 2]
        self.assertEqual([r[0] for r in got["initial"]], oldest_first)  # default view: Age, oldest first
        self.assertEqual([r[0] for r in got["ageDesc"]], oldest_first)
        self.assertEqual([r[0] for r in got["idleDesc"]], oldest_first)
        self.assertEqual([r[0] for r in got["ageAsc"]], oldest_first[::-1])
        self.assertEqual([r[0] for r in got["idleAsc"]], oldest_first[::-1])
        self.assertEqual(got["ageAsc"][:2], [[2, "21h", "21h"], [1, "22h", "22h"]])
        self.assertEqual(got["ageDesc"][1:3], [[4, "7d", "7d"], [3, "6d", "6d"]])
        # The oldest card picks by the exact open time too: #4 (169 h), not #3 (167 h), though both round to 7.0 days.
        self.assertEqual(g.summarize(prs[:4], NOW)["oldest"]["number"], 4)


def site_data():
    """fixture_data() with the top-level fields build() adds, as generate.py writes it."""
    d = fixture_data()
    d.update({"repo": "o/r", "poolsMissing": False, "generatedAt": "2026-12-10 00:00 UTC",
              "generatedAtIso": GEN_ISO, "stageLabels": g.STAGES, "authors": g.authors(d["prs"], FIXTURE_NOW),
              "backports": None})
    return d


# A fake DOM with just what the page scripts touch: elements by id, the PR table's header cells and tbody.
FAKE_DOM = """globalThis.FAKE = (() => {
  const el = () => ({value: "", checked: true, innerHTML: "", textContent: "", hidden: false, addEventListener() {}, setAttribute() {}});
  const els = {}, tbody = el();
  // HEADS (optional, set before this): [[num, key, label]] header cells; FAKE.click(label) clicks one.
  const heads = (globalThis.HEADS || []).map(([num, k, label]) => { const h = {label, dataset: {k},
    classList: {contains: c => c === "num" && !!num}, setAttribute(a, v) { h[a] = v; }, removeAttribute(a) { delete h[a]; }};
    h.querySelector = () => ({addEventListener: (e, f) => { h.click = f; }}); return h; });
  globalThis.document = {getElementById: id => els[id] ??= el(), querySelectorAll: () => heads, querySelector: () => tbody};
  return {els, tbody, heads, click: label => heads.find(h => h.label === label).click()};
})();
"""


def run_page(template, data, body, root="../", pre=""):
    """Run a rendered page's scripts in node on FAKE_DOM, then body; returns what body prints as JSON."""
    js = pre + FAKE_DOM + page_script(template, data, root) + "\n{\n" + body + "\nprocess.exit(0);\n}"
    return json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)


class SiteTest(unittest.TestCase):
    """The site layout: main page, reviewers page, shared assets, one data.json, relative links."""
    PAGES = {"main.html": ("./", "Home"), "reviewers.html": ("../", "Review Tracking"), "authors.html": ("../", "Author View")}

    def test_write_site_layout(self):
        data = site_data()
        with tempfile.TemporaryDirectory() as out:
            g.write_site(out, data)
            files = sorted(os.path.relpath(os.path.join(d, f), out) for d, _, fs in os.walk(out) for f in fs)
            self.assertEqual(files, ["assets/shared.css", "assets/shared.js", "authors/index.html", "data.json",
                                     "index.html", "reviewers/index.html"])
            with open(os.path.join(out, "data.json"), encoding="utf-8") as f:
                self.assertEqual(json.load(f), json.loads(json.dumps(data)))
            for name in g.ASSETS:
                with open(os.path.join(out, "assets", name), encoding="utf-8") as f:
                    self.assertEqual(f.read(), read_src(name))
            embedded = {}
            for _, path, _ in g.SITE_PAGES:
                with open(os.path.join(out, path), encoding="utf-8") as f:
                    embedded[path] = json.loads(re.search(r"const DATA = (.*);\nconst ROOT", f.read()).group(1))
        # The reviewers page carries the same data as before; the main page only what it shows.
        self.assertEqual(embedded["reviewers/index.html"],
                         json.loads(json.dumps({k: v for k, v in data.items() if k not in ("authors", "backports")})))
        self.assertEqual(set(embedded["authors/index.html"]), set(data) - {"people", "poolsMissing", "backports"})
        self.assertEqual(set(embedded["index.html"]), {"repo", "generatedAt", "generatedAtIso", "stageLabels", "summary",
                                                       "authors", "backports"})

    def test_pages_load_shared_assets_by_relative_paths(self):
        for template, (root, label) in self.PAGES.items():
            src = read_src(template)
            self.assertIn(f'<link rel="stylesheet" href="{root}assets/shared.css">', src)
            self.assertIn(f'<script src="{root}assets/shared.js"></script>', src)
            self.assertIn(f'const ROOT = "{root}";', src)
            self.assertIn(f'siteNav("{label}");', src)
            self.assertIn('<nav class="site" id="nav" aria-label="Dashboards"></nav>', src)
            self.assertNotIn("<style", src)  # every style is in shared.css
            # No absolute site path: the site is served under a path prefix.
            for m in re.finditer(r'(?:href|src)="([^"$]*)', src):
                self.assertFalse(m.group(1).startswith("/"), (template, m.group(0)))
        # The shared helpers live once, in shared.js.
        for name in ("const esc", "const since", "const dur", "const prCells", "function checksCell", "function freshness",
                     "const cards", "function sortable"):
            self.assertEqual(sum(read_src(t).count(name) for t in self.PAGES), 0, name)
            self.assertEqual(read_src("shared.js").count(name), 1, name)

    @needs_node
    def test_nav_marks_the_current_page(self):
        for template, (root, label) in self.PAGES.items():
            for proto, idx in (("https:", ""), ("file:", "index.html")):
                got = run_page(template, site_data(), 'console.log(JSON.stringify(FAKE.els.nav.innerHTML));',
                               root=root, pre=f'globalThis.location = {{protocol: "{proto}"}};\n')
                links = re.findall(r'<a href="([^"]*)"( aria-current="page")?>([^<]*)</a>', got)
                self.assertEqual([(h, n) for h, _, n in links],
                                 [(root + p + idx, n) for p, n in (("", "Home"), ("reviewers/", "Review Tracking"),
                                                                   ("backports/", "Backport Tracking"), ("authors/", "Author View"))])
                self.assertEqual([n for _, cur, n in links if cur], [label])

    @needs_node
    def test_main_page(self):
        data = {k: site_data()[k] for k in g.SITE_PAGES[0][2]}
        got = run_page("main.html", data, 'console.log(JSON.stringify({primary: FAKE.els.primary.innerHTML, '
                       'secondary: FAKE.els.secondary.innerHTML, sub: FAKE.els.sub.innerHTML, foot: FAKE.els.foot.innerHTML}));',
                       root="./")
        panels = main_panels(got)
        # One panel per dashboard in the nav's order; Author View alone in the secondary row.
        self.assertEqual([(h, n, sec) for h, n, _, _, sec in panels], [("./reviewers/", "Review Tracking", False),
                         ("./backports/", "Backport Tracking", False), ("./authors/", "Author View", True)])
        self.assertIn("not available", panels[1][3])  # no backports data in this run: no number
        self.assertEqual(panels[1][2], [])
        # Review Tracking: four of that page's own cards, each with the same number and its counted term.
        rev = run_page("reviewers.html", site_data(), 'console.log(JSON.stringify(FAKE.els.cards.innerHTML));')
        card = re.compile(r'<div class="card" role="group" aria-label="[^"]*"><div class="v">(.*?)</div><div class="k">([^<]*)</div></div>')
        rev_cards = card.findall(rev)
        self.assertEqual(len(rev_cards), 11)
        self.assertEqual([(v, k) for v, k, _ in panels[0][2]], [(v, k.split(" (")[0]) for v, k in (rev_cards[i] for i in (0, 6, 7, 1))])
        self.assertEqual(panels[0][2][1][2], rev_cards[6][1])  # the whole label is the tooltip
        s = data["summary"]
        self.assertEqual([v for v, _, _ in panels[0][2]], [str(s["open"]), str(s["stages"]["first"]), str(s["stages"]["reviewer"]), "1d"])
        # Author View: the authors it lists and the sum of its Waiting on author column.
        self.assertEqual([(v, k) for v, k, _ in panels[2][2]],
                         [(str(len(data["authors"])), "authors with open PRs"),
                          (str(sum(a["waitingOnAuthor"] for a in data["authors"])), "PRs waiting on author")])
        self.assertIn("Generated 2026-12-10 00:00 UTC", got["sub"])
        self.assertIn('<a href="./data.json">data.json</a>', got["foot"])
        # Every panel is a link that keyboard users see focused.
        self.assertIn("a.dpanel:focus-visible", read_src("shared.css"))


def main_panels(got):
    """[(href, name, [(value, label, tooltip)], panel text, secondary)] of the main page's panels."""
    out = []
    for key, sec in (("primary", False), ("secondary", True)):
        for h, name, body in re.findall(r'<a class="dpanel" href="([^"]*)"><span class="dname">([^<]*)</span>(.*?)</a>', got[key], re.S):
            nums = [(v, html.unescape(k), html.unescape(t or "")) for t, v, k in
                    re.findall(r'<div class="hn"(?: title="([^"]*)")?><b>(.*?)</b><span>([^<]*)</span></div>', body)]
            out.append((h, name, nums, html.unescape(re.sub(r"<[^>]+>", " ", body)), sec))
    return out

def author_nodes():
    """Authors with every per-author count: alice (3 PRs), carol (2), bob, Dave and the bot valkeyrie-ops."""
    cr = [review(user("fp1"), "CHANGES_REQUESTED", "2026-11-20T00:00:00Z")]
    ops = node(number=5, author="x", created="2026-12-01T00:00:00Z", committed="2026-12-01T00:00:00Z")
    ops["author"] = bot("valkeyrie-ops")
    return [
        node(number=1, author="alice", created="2026-11-01T00:00:00Z", requested=[user("fp1")]),
        node(number=2, author="alice", created="2026-12-09T12:00:00Z", committed="2026-12-09T12:00:00Z",
             reviews=cr, rollup="FAILURE", mergeable="CONFLICTING"),
        node(number=3, author="alice", draft=True, created="2026-12-08T00:00:00Z", committed="2026-12-08T00:00:00Z",
             rollup="FAILURE"),
        node(number=4, author="bob", reviews=[review(user("mt1"), "APPROVED", "2026-11-21T00:00:00Z")],
             mergeable="CONFLICTING"),
        ops,
        node(number=6, author="carol", reviews=[review(user("fp1"), "APPROVED", "2026-11-21T00:00:00Z")]),
        node(number=7, author="Dave", reviews=[review(user("zed"), "COMMENTED", "2026-11-21T00:00:00Z")]),
        node(number=8, author="carol", draft=True),
    ]


def author_data():
    prs = [g.shape(n, FP, MT, NOW) for n in author_nodes()]
    return {"repo": "o/r", "poolsMissing": False, "generatedAt": "2026-12-10 00:00 UTC", "generatedAtIso": GEN_ISO,
            "stageLabels": g.STAGES, "summary": g.summarize(prs, NOW), "people": g.people(prs, sorted(FP), sorted(MT)),
            "prs": prs, "authors": g.authors(prs, NOW)}


AUTHOR_COUNTS = ("open", "waitingOnAuthor", "waitingOnReviewer", "needsFirstReview", "waitingOnMerge", "drafts", "failing",
                 "conflicts", "failingOrConflict")


class AuthorsTest(unittest.TestCase):
    def test_counts_and_order(self):
        a = {x["login"]: x for x in author_data()["authors"]}
        # Most open PRs first, then login (case-insensitive): alice 3, carol 2, then bob, Dave, valkeyrie-ops.
        self.assertEqual([x["login"] for x in author_data()["authors"]], ["alice", "carol", "bob", "Dave", "valkeyrie-ops"])
        # alice: #1 needs first review, #2 waiting on reviewer (fp1 requested changes, then the head commit), #3 draft. bob: mt1 approved, merge.
        # carol: fp1 approved (reviewer) and a draft. Dave: zed commented, author silent. valkeyrie-ops: no review.
        want = {"alice": (3, 0, 1, 1, 0, 1, 2, 1, 2), "bob": (1, 0, 0, 0, 1, 0, 0, 1, 1), "carol": (2, 0, 1, 0, 0, 1, 0, 0, 0),
                "Dave": (1, 1, 0, 0, 0, 0, 0, 0, 0), "valkeyrie-ops": (1, 0, 0, 1, 0, 0, 0, 0, 0)}
        self.assertEqual({k: tuple(a[k][f] for f in AUTHOR_COUNTS) for k in a}, want)
        self.assertEqual(a["valkeyrie-ops"]["kind"], "bot")
        self.assertEqual(a["alice"]["kind"], "user")
        # PRs oldest first; oldest and median age in exact seconds as of the generation time.
        self.assertEqual(a["alice"]["prs"], [1, 3, 2])
        self.assertEqual((a["alice"]["oldest"], a["alice"]["oldestAgeSeconds"]), (1, 39 * 86400.0))
        self.assertEqual(a["alice"]["medianAgeSeconds"], 2 * 86400.0)
        self.assertEqual(a["carol"]["medianAgeSeconds"], 39 * 86400.0)

    def test_groups_that_must_not_overlap(self):
        d = author_data()
        prs = {p["number"]: p for p in d["prs"]}
        for a in d["authors"]:
            ps = [prs[n] for n in a["prs"]]
            groups = [{p["number"] for p in ps if p["stage"] == k} for k in g.STAGES]
            self.assertEqual(sum(map(len, groups)), len(set().union(*groups)), a["login"])
            # The five turns add up to the author's open PRs.
            self.assertEqual(len(set().union(*groups)), a["open"])
            self.assertEqual(a["waitingOnAuthor"] + a["waitingOnReviewer"] + a["needsFirstReview"] + a["waitingOnMerge"]
                             + a["drafts"], a["open"])
            # Needs first review is exactly the no-human-review rule.
            self.assertEqual(a["needsFirstReview"], sum(1 for p in ps if not p["draft"] and not p["humanReviewed"]))
            self.assertEqual(a["failingOrConflict"],
                             len({p["number"] for p in ps if p["checks"] == "fail" or p["conflict"]}))
        # Every PR is under exactly one author, so the authors' open PRs add up to the open count.
        self.assertEqual(sum(a["open"] for a in d["authors"]), d["summary"]["open"])
        self.assertEqual(sorted(n for a in d["authors"] for n in a["prs"]), sorted(prs))

    def test_build_adds_only_authors(self):
        orig = g.fetch_pools, g.fetch_prs
        g.fetch_pools, g.fetch_prs = (lambda *a: (["fp1"], ["mt1"])), (lambda *a: author_nodes())
        try:
            data = g.build("t", "o", "r", NOW)
        finally:
            g.fetch_pools, g.fetch_prs = orig
        self.assertEqual(list(data), ["repo", "poolsMissing", "generatedAt", "generatedAtIso", "stageLabels", "summary",
                                      "people", "prs", "authors", "backports"])
        self.assertEqual(data["authors"], g.authors(data["prs"], NOW))

    @needs_node
    def test_authors_page(self):
        heads = re.findall(r'<div( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("authors.html"))
        self.assertEqual([h[2] for h in heads], ["Author", "Open PRs", "Waiting on author", "Waiting on reviewer",
                                                 "Needs first review", "Waiting on merge", "Drafts", "Failing / conflicted",
                                                 "Oldest", "Median age"])
        data = {k: author_data()[k] for k in g.SITE_PAGES[2][2]}
        body = r"""
const who = () => [...FAKE.els.authorRows.innerHTML.matchAll(/<div class="who">([^<]*)<\/div>/g)].map(m => m[1]);
const out = {initial: who(), count: FAKE.els.count.textContent, html: FAKE.els.authorRows.innerHTML};
FAKE.click("Oldest"); out.oldest = who();
FAKE.click("Author"); out.az = who(); FAKE.click("Author"); out.za = who();
FAKE.els.q.value = "ALI"; drawAuthors(); out.filtered = who(); out.fcount = FAKE.els.count.textContent;
FAKE.els.q.value = ""; FAKE.els.fStage.value = "author"; drawAuthors(); out.turn = who();
out.turnRows = [...FAKE.els.authorRows.innerHTML.matchAll(/>#(\d+)</g)].map(m => +m[1]);
FAKE.els.fStage.value = ""; FAKE.els.fTag.value = "maintainer"; drawAuthors(); out.tag = who();
FAKE.els.fTag.value = "none"; drawAuthors(); out.none = who();
FAKE.els.fTag.value = ""; FAKE.click("Waiting on author"); out.byAuthorTurn = who();
console.log(JSON.stringify(out));"""
        got = run_page("authors.html", data, body, pre=f"globalThis.HEADS = {json.dumps(heads)};\n")
        self.assertEqual(got["initial"], ["alice", "carol", "bob", "Dave", "valkeyrie-ops"])
        self.assertEqual(got["count"], "5 of 5 authors")
        self.assertEqual(got["oldest"][:3], ["alice", "carol", "bob"])  # 39 days each, then open PRs, then login
        self.assertEqual(got["az"], ["alice", "bob", "carol", "Dave", "valkeyrie-ops"])
        self.assertEqual(got["za"], got["az"][::-1])
        self.assertEqual((got["filtered"], got["fcount"]), (["alice"], "1 of 5 authors"))
        # The turn and tag filters keep only matching PRs, and only authors who have one.
        self.assertEqual((got["turn"], got["turnRows"]), (["Dave"], [7]))
        self.assertEqual(got["tag"], ["bob"])
        self.assertEqual(got["none"], ["valkeyrie-ops", "Dave", "carol", "alice"])  # still sorted Z to A by Author
        # Sorting on a turn column: most waiting on author first, then open PRs, then login.
        self.assertEqual(got["byAuthorTurn"], ["Dave", "alice", "carol", "bob", "valkeyrie-ops"])
        # One expandable row per author; its summary numbers in the header order.
        rows = got["html"].split('<details class="person">')[1:]
        stats = [re.findall(r"<b>([^<]*)</b>", r) for r in rows]
        self.assertEqual(stats[0], ["3", "0", "1", "1", "0", "1", "2", "39d", "2d"])  # alice
        # Expanded: PR | Title | Age | Idle | Reviewers | Checks | Status, cells from prCells, no Author column.
        self.assertEqual(re.findall(r'<th(?: class="num")?>([^<]*)</th>', rows[0]),
                         ["PR", "Title", "Age", "Idle", "Reviewers", "Checks", "Status"])
        alice_rows = rows[0].split("<tbody>")[1].split("<tr>")[1:]
        self.assertEqual([re.search(r">#(\d+)<", r).group(1) for r in alice_rows], ["1", "3", "2"])
        self.assertEqual([r.count("<td") for r in alice_rows], [7, 7, 7])
        self.assertNotIn("https://github.com/alice", rows[0].split("<tbody>")[1])  # no Author cell
        for want in ("fp1: changes requested", "CI failing", "merge conflict", '<span class="pill info" title="The author answered'):
            self.assertIn(want, alice_rows[2])
        # A user links to their PRs on GitHub and their profile; the bot gets neither, as in the Author column.
        self.assertIn("author%3Aalice", rows[0])
        self.assertIn('<a href="https://github.com/alice">alice</a>', rows[0])
        self.assertNotIn("<a href", rows[4].split("<table")[0].split("</summary>")[1])
        self.assertIn("by valkeyrie-ops:", rows[4])

    @needs_node
    def test_authors_page_hostile_login_singular_and_case(self):
        ns = author_nodes()
        ns[4]["author"] = user('<img src=x onerror=alert(1)>"Ev')
        prs = [g.shape(n, FP, MT, NOW) for n in ns]
        d = author_data()
        d.update({"summary": g.summarize(prs, NOW), "prs": prs, "authors": g.authors(prs, NOW)})
        data = {k: d[k] for k in g.SITE_PAGES[2][2]}
        body = r"""
const who = () => [...FAKE.els.authorRows.innerHTML.matchAll(/<div class="who">([^<]*)<\/div>/g)].map(m => m[1]);
const out = {html: FAKE.els.authorRows.innerHTML};
FAKE.els.q.value = "dave"; drawAuthors(); out.lower = who(); FAKE.els.q.value = "DAVE"; drawAuthors(); out.upper = who();
FAKE.els.q.value = "aLiCe"; drawAuthors(); out.mixed = who();
console.log(JSON.stringify(out));"""
        got = run_page("authors.html", data, body)
        self.assertNotIn("<img", got["html"])
        self.assertIn("&lt;img src=x onerror=alert(1)&gt;&quot;Ev", got["html"])
        # The login filter ignores letter case both ways.
        self.assertEqual((got["lower"], got["upper"], got["mixed"]), (["Dave"], ["Dave"], ["alice"]))
        # One PR reads "1 open PR by", more read "N open PRs by".
        self.assertIn("1 open PR by", got["html"])
        self.assertIn("3 open PRs by", got["html"])
        self.assertNotIn("1 open PRs", got["html"])

    def test_authors_page_labels(self):
        src = read_src("authors.html")
        for label in ("<dt>Open PRs</dt>", "<dt>Waiting on author</dt>", "<dt>Waiting on reviewer</dt>",
                      "<dt>Needs first review</dt>", "<dt>Waiting on merge</dt>", "<dt>Drafts</dt>", "<dt>Failing / conflicted</dt>",
                      "<dt>Overlaps</dt>", "<dt>Oldest / median age</dt>", "<dt>Expanded rows</dt>", "<dt>Durations</dt>",
                      "<dt>Bots</dt>", "<dt>Status</dt>", "a PR with both counts once",
                      "they never overlap and add up to Open PRs. Failing / conflicted can overlap any of them, drafts included.",
                      "${c.pr}${c.title}${c.age}${c.idle}<td>${reviewerCell(p)}</td>${c.checks}${c.stage}"):
            self.assertIn(label, src)
        self.assertNotIn("${c.author}", src)
        self.assertNotIn('<td class="', src)  # every cell comes from the shared helpers
        for old in ("Changes requested", "Approved by maintainer", "Ready to review", "Ready for maintainer", "noHumanReview"):
            self.assertNotIn(old, src)

def say(who, at):
    """A plain PR comment by a user."""
    return {"author": user(who), "authorAssociation": "NONE", "body": "x", "createdAt": at}


D = lambda day, hh="00": f"2026-11-{day:02d}T{hh}:00:00Z"


class TurnTest(unittest.TestCase):
    """The Status column: one turn per PR (rule order draft, merge, author, first, reviewer) and the approval tags."""

    def turn(self, pools_known=True, fp=FP, mt=MT, **kw):
        p = g.shape(node(**kw), fp, mt, NOW, pools_known=pools_known)
        return p["stage"], p["approvals"]

    def test_rules_and_tags(self):
        rv = lambda who, st, day: review(user(who), st, D(day))
        merge_head = dict(committed=D(6), parents=2, recent=[(D(1), "alice", 1), (D(6), "alice", 2)])
        cases = [
            ("maintainer approval current", dict(reviews=[rv("mt1", "APPROVED", 5)]), ("merge", ["maintainer"])),
            ("first-pass approval only", dict(reviews=[rv("fp1", "APPROVED", 5)]), ("reviewer", ["first-pass"])),
            ("first-pass approval, newer comment by another, author silent",
             dict(reviews=[rv("fp1", "APPROVED", 5), rv("mt1", "COMMENTED", 6)]), ("author", ["first-pass"])),
            ("approval then a non-merge commit", dict(reviews=[rv("fp1", "APPROVED", 5)], committed=D(6)), ("reviewer", [])),
            ("approval then only a base-branch merge", dict(reviews=[rv("mt1", "APPROVED", 5)], **merge_head),
             ("merge", ["maintainer"])),
            ("approval plus a standing change request, author active since",
             dict(reviews=[rv("fp1", "CHANGES_REQUESTED", 4), rv("mt1", "APPROVED", 5)], comments=[say("alice", D(6))]),
             ("reviewer", ["maintainer"])),
            ("bot review only", dict(reviews=[review(bot("coderabbitai"), "CHANGES_REQUESTED", D(5))]), ("first", [])),
            ("the author's own comments and reviews do not count",
             dict(reviews=[rv("alice", "COMMENTED", 5)], comments=[say("alice", D(6))]), ("first", [])),
            ("dismissed review only", dict(reviews=[rv("mt1", "DISMISSED", 5)]), ("reviewer", [])),
            # The lead's 17:16 ruling: a maintainer approval later than the feedback means the PR is accepted as it stands.
            ("maintainer approval later than another's comment, author silent",
             dict(reviews=[rv("fp1", "COMMENTED", 4), rv("mt1", "APPROVED", 5)]), ("merge", ["maintainer"])),
            ("comment later than the maintainer approval, author silent",
             dict(reviews=[rv("mt1", "APPROVED", 5), rv("fp1", "COMMENTED", 6)]), ("author", ["maintainer"])),
            ("first-pass approval later than another's comment, author silent",
             dict(reviews=[rv("mt1", "COMMENTED", 4), rv("fp1", "APPROVED", 5)]), ("author", ["first-pass"])),
            ("a standing change request blocks merge whatever its date",
             dict(reviews=[rv("fp1", "CHANGES_REQUESTED", 4), rv("mt1", "APPROVED", 5)]), ("author", ["maintainer"])),
            # Nearby inputs.
            ("reviewer commented, later approved", dict(reviews=[rv("fp1", "COMMENTED", 3), rv("fp1", "APPROVED", 5)]),
             ("reviewer", ["first-pass"])),
            ("approval after the last commit by a reviewer who earlier requested changes",
             dict(reviews=[rv("mt1", "CHANGES_REQUESTED", 3), rv("mt1", "APPROVED", 5)], committed=D(4)),
             ("merge", ["maintainer"])),
            ("commit with no linked GitHub user after the approval",
             dict(reviews=[rv("mt1", "APPROVED", 5)], committed=D(6), recent=[(D(6), None, 1)]), ("reviewer", [])),
            ("one real commit among base-branch merges after the approval",
             dict(reviews=[rv("mt1", "APPROVED", 5)], committed=D(8), parents=2,
                  recent=[(D(6), "alice", 2), (D(7), "alice", 1), (D(8), "alice", 2)]), ("reviewer", [])),
            ("feedback from a reviewer outside the pools, author silent", dict(reviews=[rv("zed", "COMMENTED", 5)]),
             ("author", [])),
            ("author comment but no commit after the feedback",
             dict(reviews=[rv("mt1", "CHANGES_REQUESTED", 5)], comments=[say("alice", D(6))]), ("reviewer", [])),
            ("author review reply after the feedback",
             dict(reviews=[rv("zed", "COMMENTED", 5), rv("alice", "COMMENTED", 6)]), ("reviewer", [])),
            ("two maintainers: the latest current approval is later than the feedback",
             dict(reviews=[rv("mt1", "APPROVED", 5), rv("fp1", "COMMENTED", 6), rv("mt2", "APPROVED", 7)]),
             ("merge", ["maintainer", "first-pass"][:1])),
            ("feedback at the same second as the maintainer approval is not later",
             dict(reviews=[rv("fp1", "COMMENTED", 5), rv("mt1", "APPROVED", 5)]), ("merge", ["maintainer"])),
            ("another reviewer's comment after the author's answer", dict(
                reviews=[rv("mt1", "CHANGES_REQUESTED", 4), rv("fp1", "COMMENTED", 7)], comments=[say("alice", D(6))]),
             ("author", [])),
            ("approval tags from both pools and outside", dict(
                reviews=[rv("zed", "APPROVED", 5), rv("fp1", "APPROVED", 5), rv("mt1", "APPROVED", 5)]),
             ("merge", ["maintainer", "first-pass", "reviewer"])),
            ("draft with a current maintainer approval", dict(draft=True, reviews=[rv("mt1", "APPROVED", 5)]),
             ("draft", ["maintainer"])),
        ]
        for name, kw, want in cases:
            self.assertEqual(self.turn(**kw), want, name)

    def test_pools_unavailable(self):
        # Without the pools file every current approval is a plain reviewer's, even one named by an auto-assign comment.
        kw = dict(reviews=[review(user("mt1"), "APPROVED", D(5))], comments=[auto_comment(mt="mt1")])
        self.assertEqual(self.turn(pools_known=False, fp=set(), mt=set(), **kw), ("reviewer", ["reviewer"]))
        self.assertEqual(self.turn(fp=set(), mt=set(), **kw), ("merge", ["maintainer"]))
        orig = g.fetch_pools, g.fetch_prs
        g.fetch_pools, g.fetch_prs = (lambda *a: None), (lambda *a: [node(**kw)])
        try:
            with redirect_stderr(io.StringIO()):
                data = g.build("t", "o", "r", NOW)
        finally:
            g.fetch_pools, g.fetch_prs = orig
        self.assertEqual((data["poolsMissing"], data["prs"][0]["stage"], data["prs"][0]["approvals"]),
                         (True, "reviewer", ["reviewer"]))
        self.assertIn("every current approval shows as &check; reviewer", read_src("reviewers.html"))

    def test_stale_approval_on_the_reviewer_row(self):
        p = g.shape(node(reviews=[review(user("fp1"), "APPROVED", D(5))], committed=D(6)), FP, MT, NOW)
        r = p["reviewers"][0]
        self.assertEqual((r["status"], r["staleApproval"], r["approvalTag"]), ("Approved", True, None))
        row = g.people([p], sorted(FP), sorted(MT))[0]["prs"][0]
        self.assertEqual((row["staleApproval"], row["approvalTag"]), (True, None))

    def test_turns_add_up_and_tag_counts(self):
        rv = lambda who, st: review(user(who), st, D(5))
        prs = [g.shape(node(number=n, **kw), FP, MT, NOW) for n, kw in enumerate([
            dict(reviews=[rv("mt1", "APPROVED"), rv("fp1", "APPROVED")]), dict(reviews=[rv("fp1", "APPROVED")]),
            dict(reviews=[rv("zed", "APPROVED")]), dict(draft=True), dict()], 1)]
        s = g.summarize(prs, NOW)
        self.assertEqual(s["stages"], {"draft": 1, "merge": 1, "author": 0, "first": 1, "reviewer": 2})
        self.assertEqual(sum(s["stages"].values()), s["open"])
        self.assertEqual(s["approvalTags"], {"maintainer": 1, "first-pass": 2, "reviewer": 1})
        self.assertEqual((s["approvalTagsFirstPassOrReviewer"], s["approvalTagsMaintainerAndOther"]), (3, 1))
        self.assertEqual(s["stages"]["first"], s["noHumanReview"])

    @needs_node
    def test_status_filter_and_sort_on_reviewers_page(self):
        rv = lambda who, st: review(user(who), st, D(5))
        prs = [g.shape(node(number=n, **kw), FP, MT, NOW) for n, kw in enumerate([
            dict(reviews=[rv("fp1", "APPROVED")]), dict(reviews=[rv("mt1", "APPROVED")]), dict(),
            dict(reviews=[rv("zed", "COMMENTED")]), dict(draft=True), dict(reviews=[rv("zed", "APPROVED")])], 1)]
        data = {"repo": "o/r", "poolsMissing": False, "generatedAt": "x", "generatedAtIso": GEN_ISO, "stageLabels": g.STAGES,
                "summary": g.summarize(prs, NOW), "people": g.people(prs, sorted(FP), sorted(MT)), "prs": prs}
        heads = re.findall(r'<th( class="num")? data-k="(\w+)"><button type="button">([^<]+)</button>',
                           read_src("reviewers.html"))
        body = r"""
const nums = () => [...FAKE.tbody.innerHTML.matchAll(/>#(\d+)</g)].map(m => +m[1]);
const out = {};
FAKE.click("Status"); out.asc = nums(); FAKE.click("Status"); out.desc = nums();
FAKE.els.fStage.value = "reviewer"; render(); out.reviewer = nums();
FAKE.els.fStage.value = ""; FAKE.els.fTag.value = "first-pass"; render(); out.fp = nums();
FAKE.els.fTag.value = "none"; render(); out.none = nums(); out.count = FAKE.els.count.textContent;
out.stageOpts = FAKE.els.fStage.innerHTML; out.tagOpts = FAKE.els.fTag.innerHTML;
console.log(JSON.stringify(out));"""
        got = run_page("reviewers.html", data, body, pre=f"globalThis.HEADS = {json.dumps(heads)};\n")
        # Rule order (draft, merge, author, first, reviewer); within a turn the strongest tag first, then PR number.
        self.assertEqual(got["asc"], [5, 2, 4, 3, 1, 6])
        self.assertEqual(got["desc"], [6, 1, 3, 4, 2, 5])
        self.assertEqual(sorted(got["reviewer"]), [1, 6])
        self.assertEqual(got["fp"], [1])
        self.assertEqual((sorted(got["none"]), got["count"]), ([3, 4, 5], "3 of 6 PRs"))
        self.assertEqual(re.findall(r">([^<]+)</option>", got["stageOpts"]), list(g.STAGES.values()))
        self.assertEqual(re.findall(r">([^<]+)</option>", got["tagOpts"]), ["\u2713 maintainer", "\u2713 first pass",
                                                                           "\u2713 reviewer"])


class StarTest(unittest.TestCase):
    """The star on a reviewer's own pill: the PR author was active after that reviewer's latest review."""

    def row(self, login="fp1", **kw):
        p = g.shape(node(**kw), FP, MT, NOW)
        return next(r for r in p["reviewers"] if r["login"] == login), p

    def star(self, **kw):
        r, _ = self.row(**kw)
        return r["newAuthorActivity"], r["newAuthorActivityKind"], r["newAuthorActivityAt"]

    def test_cases(self):
        rv = lambda who, st, day: review(user(who), st, D(day))
        merge_only = dict(committed=D(6), parents=2, recent=[(D(1), "alice", 1), (D(6), "alice", 2)])
        cases = [
            ("author commit after the review", dict(reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6)),
             (True, "commit", D(6))),
            ("only a base-branch merge after the review", dict(reviews=[rv("fp1", "COMMENTED", 5)], **merge_only),
             (False, None, None)),
            ("author comment after the review", dict(reviews=[rv("fp1", "CHANGES_REQUESTED", 5)], comments=[say("alice", D(7))]),
             (True, "comment", D(7))),
            ("author review reply after the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5), rv("alice", "COMMENTED", 7)]), (True, "review", D(7))),
            ("another reviewer's comment after the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5), rv("mt1", "COMMENTED", 7)], comments=[say("mt1", D(7))]),
             (False, None, None)),
            ("no review yet", dict(requested=[user("fp1")], committed=D(6)), (False, None, None)),
            ("draft", dict(draft=True, reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6)), (False, None, None)),
            ("dismissed review", dict(reviews=[rv("fp1", "DISMISSED", 5)], committed=D(6)), (False, None, None)),
            # Nearby inputs.
            ("reviewed twice, author activity only between the two",
             dict(reviews=[rv("fp1", "COMMENTED", 3), rv("fp1", "COMMENTED", 5)], comments=[say("alice", D(4))]),
             (False, None, None)),
            ("author activity at the same second as the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5)], comments=[say("alice", D(5))]), (False, None, None)),
            ("a commit by someone other than the author after the review",
             dict(reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6), recent=[(D(6), "bob", 1)]), (False, None, None)),
            ("a commit with no linked GitHub user counts as the author's",
             dict(reviews=[rv("fp1", "COMMENTED", 5)], committed=D(6), recent=[(D(6), None, 1)]), (True, "commit", D(6))),
        ]
        for name, kw, want in cases:
            self.assertEqual(self.star(**kw), want, name)

    def test_approval_then_author_commit(self):
        r, p = self.row(reviews=[review(user("fp1"), "APPROVED", D(5))], committed=D(6))
        self.assertEqual((r["newAuthorActivity"], r["staleApproval"], p["approvals"]), (True, True, []))

    def test_both_kinds_name_the_latest_and_the_other(self):
        r, p = self.row(reviews=[review(user("fp1"), "COMMENTED", D(5))], committed=D(6),
                        comments=[say("alice", D(7)), say("alice", D(8))])
        self.assertEqual((r["newAuthorActivityKind"], r["newAuthorActivityAt"], r["newAuthorActivityAlso"]),
                         ("comment", D(8), [["commit", D(6)]]))
        row = g.people([p], sorted(FP), sorted(MT))[0]["prs"][0]
        self.assertEqual({k: row[k] for k in ("newAuthorActivity", "newAuthorActivityKind", "newAuthorActivityAt")},
                         {"newAuthorActivity": True, "newAuthorActivityKind": "comment", "newAuthorActivityAt": D(8)})

    @needs_node
    def test_star_only_in_the_reviewers_own_column(self):
        _, p = self.row(reviews=[review(user("fp1"), "COMMENTED", "2026-12-08T00:00:00Z")],
                        committed="2026-12-09T19:00:00Z", comments=[say("alice", "2026-12-09T22:00:00Z")])
        _, q = self.row(number=2, reviews=[review(user("fp1"), "COMMENTED", "2026-12-08T00:00:00Z")])
        rows = {pr["number"]: g.people([pr], sorted(FP), sorted(MT))[0]["prs"][0] for pr in (p, q)}
        js = js_prefix() + _page_js(LAYOUT_FNS) + f"""
const p = {json.dumps(p)}, rows = {json.dumps(rows)};
console.log(JSON.stringify([theirReviewCell(rows[1]), theirReviewCell(rows[2]), reviewerCell(p), prCells(p).stage]));"""
        got = json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)
        star = re.findall(r'<span class="star" role="img" aria-label="([^"]*)" title="([^"]*)">\u2605</span>', got[0])
        self.assertEqual(star, [("new author activity since this review",
                                 "author commented 2h ago, after this review; also pushed 5h ago")])
        # The pill and its star stay on one line.
        self.assertRegex(got[0], r'^<td><span class="nowrap"><span class="pill info"[^>]*>commented</span><span class="star"')
        self.assertNotIn("star", got[1])
        self.assertNotIn("\u2605", got[2] + got[3])  # not in Other reviewers / Reviewers, not in Status
        for name in ("authors.html", "main.html", "shared.js"):
            self.assertNotIn("starCell", read_src(name))
        self.assertIn("<dt>&#9733; (star)</dt>", read_src("reviewers.html"))


OLD_ROOT_IDS = ("ago", "cards", "count", "fChecks", "fDraft", "fStage", "foot", "idle", "idleNote", "people", "poolsNote",
                "prs", "q", "stageNote", "stages", "stale", "sub")  # every id on the reviewers page at 158b7d0, then at /



class SiteFixesTest(unittest.TestCase):
    """The must-fix items from the reviews of c1be4a1."""

    def test_main_page_panel_words(self):
        src = read_src("main.html")
        for old in ("not reviewed yet", "waiting on their review", "changes requested, approved"):
            self.assertNotIn(old, src)
        # Author View's counted term is that page's own column heading.
        heads = re.findall(r'<button type="button">([^<]+)</button>', read_src("authors.html"))
        self.assertIn("Waiting on author", heads)
        self.assertIn('"PRs waiting on author"', src)
        for name, what in (("Review Tracking", "For reviewers: "), ("Backport Tracking", "For backporters: "), ("Author View", "For authors: ")):
            self.assertRegex(src, rf'panel\("[a-z]+/", "{name}", "{what}[^"]+\."')

    def test_authors_legend_says_bots_are_left_out(self):
        src = read_src("authors.html")
        self.assertIn("<dt>Reviewers</dt><dd>Every human reviewer of the PR", src)
        self.assertIn("bot and AI reviewers are left out", src)

    @needs_node
    def test_old_root_fragments_go_to_the_reviewers_page(self):
        src = read_src("main.html")
        listed = json.loads(re.search(r"const OLD_REVIEWER_IDS = (\[.*?\]);", src).group(1))
        main_ids = set(re.findall(r'id="(\w+)"', src)) | {"ago"}  # "ago" is written into #sub by freshLine
        self.assertEqual(listed, sorted(set(OLD_ROOT_IDS) - main_ids, key=str.lower))
        data = {k: site_data()[k] for k in g.SITE_PAGES[0][2]}
        for proto, frag, want in (("https:", "#prs", "reviewers/#prs"), ("file:", "#people", "reviewers/index.html#people"),
                                  ("https:", "#fStage", "reviewers/#fStage"),
                                  # Home has no headline cards any more, so #cards goes on to Review Tracking's.
                                  ("https:", "#cards", "reviewers/#cards"),
                                  ("https:", "#ago", None), ("https:", "", None), ("https:", "#prs2", None),
                                  ("https:", "#PRS", None), ("https:", '#prs"><script>', None)):
            pre = (f'globalThis.location = {{protocol: "{proto}", hash: {json.dumps(frag)}, '
                   f'replace(u) {{ globalThis.WENT = u; }}}};\n')
            got = run_page("main.html", data, "console.log(JSON.stringify(globalThis.WENT ?? null));", root="./", pre=pre)
            self.assertEqual(got, want, frag)

    def test_asset_urls_carry_a_content_version(self):
        with tempfile.TemporaryDirectory() as here, tempfile.TemporaryDirectory() as out:
            for name in [t for t, _, _ in g.SITE_PAGES] + list(g.ASSETS):
                shutil.copyfile(os.path.join(g.HERE, name), os.path.join(here, name))
            versions = []
            for extra in ("", "\n/* changed */\n"):
                with open(os.path.join(here, "shared.js"), "a", encoding="utf-8") as f:
                    f.write(extra)
                with mock.patch.object(g, "HERE", here):
                    g.write_site(out, site_data())
                v = {}
                for name in g.ASSETS:
                    with open(os.path.join(out, "assets", name), "rb") as f:
                        v[name] = hashlib.sha256(f.read()).hexdigest()[:10]
                for _, path, _ in g.SITE_PAGES:
                    with open(os.path.join(out, path), encoding="utf-8") as f:
                        page = f.read()
                    for name in g.ASSETS:
                        refs = re.findall(rf'assets/{re.escape(name)}(\?v=\w+)?"', page)
                        self.assertEqual(refs, [f"?v={v[name]}"], (path, name))  # the current version, once
                versions.append(v)
            self.assertNotEqual(versions[0]["shared.js"], versions[1]["shared.js"])
            self.assertEqual(versions[0]["shared.css"], versions[1]["shared.css"])

    def test_version_needs_exactly_one_reference(self):
        with self.assertRaises(RuntimeError):
            g.version_assets('<script src="assets/shared.js"></script>', {"shared.css": "x"})
        # A PR title naming the asset cannot add a reference: versioning runs on the template, before the data.
        page = g.render(g.version_assets(read_src("main.html"), g.asset_versions()),
                        {"repo": 'assets/shared.js"', "summary": {}})
        self.assertEqual(page.count("assets/shared.js?v="), 1)


class NeedsNodeTest(unittest.TestCase):
    """needs_node: run with node; without it, fail on GitHub Actions and skip elsewhere."""

    def outcome(self, node, actions):
        env = {k: v for k, v in os.environ.items() if k != "GITHUB_ACTIONS"}
        if actions:
            env["GITHUB_ACTIONS"] = "true"
        with mock.patch.object(shutil, "which", return_value="/usr/bin/node" if node else None), \
                mock.patch.dict(os.environ, env, clear=True):
            case = type("Probe", (unittest.TestCase,), {"test_it": needs_node(lambda self: None)})("test_it")
        result = unittest.TestResult()
        case.run(result)
        return len(result.failures) + len(result.errors), len(result.skipped), result.testsRun

    def test_switch(self):
        self.assertEqual(self.outcome(node=True, actions=True), (0, 0, 1))
        self.assertEqual(self.outcome(node=True, actions=False), (0, 0, 1))
        self.assertEqual(self.outcome(node=False, actions=True), (1, 0, 1))
        self.assertEqual(self.outcome(node=False, actions=False), (0, 1, 1))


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

    def test_template_labels(self):
        page = reviewers_src()
        for label in ("CI passing", "CI failing", "CI running", "no CI", "merge conflict", "merge check pending",
                      "Not reviewed yet", "What do these columns mean?", "assigned manually", "not after their latest review",
                      "unsuccessful checks", ", re-requested", "not requested now", "requested, date unknown",
                      "&lt;login&gt;'s review", "<dt>Durations</dt>", "<dt>Other reviewers</dt>",
                      '<dt>Durations</dt><dd>Every age, idle time, wait and "N ago" on the page is the exact time since the event as of the page\'s generation time (the "Generated" line), cut down to whole hours under a day ("4h", "&lt;1h" under an hour), then whole days ("1d", "120d").</dd>',
                      "plus their own review and the other reviewers. Hover the review pill for dates.",
                      "over awaiting, requested-now, non-draft PRs with a known date.",
                      "GitHub reports the head commit's check rollup as successful", "CI needs action",
                      "<h3>PRs by whose turn</h3>", "Each open PR has exactly one turn", "<dt>Status</dt>",
                      '<button type="button">Status</button>', "No current approval", "Any turn"):
            self.assertIn(label, page)
        for old in ('"passing"', '"failing"', '"Done"', 'Every check', "merge of the base branch", "before their latest review",
                    "Next move", "On the PR", "No action", "rounded down", "how long they have waited", "5h", "(d)", "no later request listed", "d1(", "dd(", "toFixed", "(this reviewer)", "<dt>Pull request</dt>", "<dt>Their review</dt>",
                    "nothing more asked of them", '"Review dismissed" + ago(', 'stage and idle panels below do not overlap',
                    '"running"', ">conflict<", "merge pending<", "<th>Reviewed</th>", "whose move it is",
                    "Ready to review", "Ready for maintainer", "Approved by maintainer", "Any stage", "PRs by stage"):
            self.assertNotIn(old, page)
        self.assertNotRegex(page, r"Waiting(?! on)")  # the removed Waiting column; the turn labels say "Waiting on"

    @needs_node
    def test_status_cell(self):
        self.assertEqual(list(g.STAGES), ["draft", "merge", "author", "first", "reviewer"])  # rule order
        self.assertEqual(list(g.STAGES.values()), ["Draft", "Waiting on merge", "Waiting on author", "Needs first review",
                                                   "Waiting on reviewer"])
        page = reviewers_src()
        self.assertIn("${esc(L[p.stage])}", page)  # the turn pill reads the label from stageLabels
        js = f"const DATA = {json.dumps({'generatedAtIso': GEN_ISO})};\nconst L = {json.dumps(g.STAGES)};\n"
        js += _page_js(("esc", "GEN", "since", "dur", "STAGE_CLASS", "STAGE_TIP", "TAG_ORDER", "TAG_LABEL", "TAG_WHO", "stageCell"))
        p = {"stage": "merge", "approvals": ["first-pass", "maintainer"], "reviewers": [
            {"login": "mt1", "approvalTag": "maintainer", "statusAt": "2026-12-08T00:00:00Z"},
            {"login": "fp1", "approvalTag": "first-pass", "statusAt": "2026-12-09T20:00:00Z"},
            {"login": "fp2", "approvalTag": None, "statusAt": "2026-12-01T00:00:00Z"}]}
        js += f"\nconsole.log(JSON.stringify([stageCell({json.dumps(p)}), stageCell({{stage: 'first', approvals: [], reviewers: []}})]));"
        got = json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)
        pills = re.findall(r'<span class="pill (\w+)" title="([^"]*)">([^<]*)</span>', got[0])
        # One turn pill, then the tags in display order (maintainer first) whatever order the data lists them in.
        self.assertEqual([(c, t) for c, _, t in pills], [("ok", "Waiting on merge"), ("ok", "\u2713 maintainer"),
                                                         ("ok", "\u2713 first pass")])
        self.assertEqual(pills[1][1], "Current approval (maintainer pool): mt1 approved 2d ago. No commits since, apart from merge commits (such as merging the base branch in).")
        self.assertEqual(pills[2][1], "Current approval (first-pass pool): fp1 approved 4h ago. No commits since, apart from merge commits (such as merging the base branch in).")
        self.assertEqual(got[0].count('class="pill'), 3)  # the stale fp2 approval gives no tag
        self.assertEqual(re.findall(r">([^<]*)</span>", got[1]), ["Needs first review"])

    def test_real_template_has_one_placeholder(self):
        for template, _, _ in g.SITE_PAGES:
            self.assertEqual(read_src(template).count(g.PLACEHOLDER), 1, template)



HOSTILE = '"><img src=x onerror=alert(1)>'


class StatusFixesTest(unittest.TestCase):
    """B3 to B7 of the integration step."""

    def js(self, body):
        js = js_prefix() + _page_js(LAYOUT_FNS) + "\n" + body
        return json.loads(subprocess.run(["node", "-e", js], capture_output=True, text=True, check=True).stdout)

    @needs_node
    def test_b7_hostile_login_in_tag_and_star_tooltips(self):
        p = {"stage": "merge", "approvals": ["maintainer"], "reviewers": [
            {"login": HOSTILE, "approvalTag": "maintainer", "statusAt": "2026-12-08T00:00:00Z"}]}
        row = {"login": HOSTILE, "status": "Commented", "statusAt": "2026-12-08T00:00:00Z", "dismissed": False,
               "reRequested": False, "requestedNow": False, "reviewed": True, "via": "manual", "staleApproval": False,
               "newAuthorActivity": True, "newAuthorActivityKind": "comment", "newAuthorActivityAt": "2026-12-09T22:00:00Z",
               "newAuthorActivityAlso": [["commit", "2026-12-09T19:00:00Z"]]}
        got = self.js(f"console.log(JSON.stringify([stageCell({json.dumps(p)}), theirReviewCell({json.dumps(row)})]));")
        for html in got:
            self.assertNotIn("<img", html)
            for title in re.findall(r'title="([^"]*)"', html):
                self.assertNotIn("<", title)
        self.assertIn("&quot;&gt;&lt;img src=x", got[0])  # the login is in the tag tooltip, escaped
        self.assertIn("after this review", got[1])           # B6

    def test_b7_two_different_tags_count_once(self):
        rv = lambda who: review(user(who), "APPROVED", D(5))
        prs = [g.shape(node(number=1, reviews=[rv("fp1"), rv("zed")]), FP, MT, NOW),
               g.shape(node(number=2, reviews=[rv("zed")]), FP, MT, NOW)]
        self.assertEqual(prs[0]["approvals"], ["first-pass", "reviewer"])
        s = g.summarize(prs, NOW)
        self.assertEqual(s["approvalTags"], {"maintainer": 0, "first-pass": 1, "reviewer": 2})
        # A PR with both non-maintainer tags is one PR, not two.
        self.assertEqual((s["approvalTagsFirstPassOrReviewer"], s["approvalTagsMaintainerAndOther"]), (2, 0))

    @needs_node
    def test_b4_stale_approval_reads_stale_and_is_muted(self):
        p = g.shape(node(reviews=[review(user("fp1"), "APPROVED", D(5)), review(user("mt1"), "APPROVED", D(7))],
                         committed=D(6)), FP, MT, NOW)
        stale = next(r for r in p["reviewers"] if r["login"] == "fp1")
        row = g.people([p], sorted(FP), sorted(MT))
        own = next(x for x in row if x["login"] == "fp1")["prs"][0]
        got = self.js(f"const p = {json.dumps(p)}, own = {json.dumps(own)};\n"
                      "console.log(JSON.stringify([reviewerCell(p), theirReviewCell(own)]));")
        self.assertTrue(stale["staleApproval"])
        pills = re.findall(r'<span class="pill (\w+)" title="([^"]*)">([^<]*)</span>', got[0])
        self.assertIn(("mute", "first-pass pool, manual, approved 35d ago, code changed since", "fp1: approved, stale"), pills)
        self.assertIn(("ok", "maintainer pool, manual", "mt1: approved"), pills)
        self.assertRegex(got[1], r'<span class="pill mute" title="Approved \d+d ago, code changed since[^"]*">approved, stale</span>')

    def test_b3_pages_say_plain_comments_are_not_read(self):
        js = read_src("shared.js")
        tips = re.search(r"const STAGE_TIP = \{(.*?)\n\};", js, re.S).group(1)
        for key in ("first", "merge", "author"):
            line = re.search(rf"^  {key}: (.*)$", tips, re.M).group(1)
            self.assertIn("plain PR comments are not read", line, key)
        self.assertIn("GitHub review", re.search(r"^  first: (.*)$", tips, re.M).group(1))
        self.assertIn("needs first review (no human GitHub review, non-draft; PR comments not read)", js)
        self.assertIn("plain PR comments are not read", read_src("reviewers.html"))
        self.assertEqual(read_src("authors.html").count("plain PR comments are not read"), 3)
        # The rule itself is in one place.
        src = read_src("generate.py")
        self.assertEqual(src.count('("Commented", "Changes requested")'), 1)
        self.assertIn("feedback = feedback_times(reviewers, latest)", src)

    @needs_node
    def test_b5_reviewers_cards_turns_in_rule_order(self):
        got = run_page("reviewers.html", site_data(), 'console.log(JSON.stringify(FAKE.els.cards.innerHTML));')
        labels = re.findall(r'<div class="k">([^<]*)</div>', got)
        self.assertFalse(any("\u2713" in k for k in labels))
        turns = [i for i, k in enumerate(labels) if k.split(" (")[0] in
                 ("drafts", "waiting on merge", "waiting on author", "needs first review", "waiting on reviewer")]
        self.assertEqual([labels[i].split(" (")[0] for i in turns],
                         ["drafts", "waiting on merge", "waiting on author", "needs first review", "waiting on reviewer"])
        self.assertEqual(turns, list(range(turns[0], turns[0] + 5)))  # next to each other


if __name__ == "__main__":
    unittest.main()
