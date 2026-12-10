"""One vocabulary: the turn, approval-tag and backport-state keys the generators write are the keys the page scripts
know. A turn, tag or state added on one side only fails here, naming the table that misses it."""

import json
import os
import re
import sys
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import backports as bp  # noqa: E402
import generate as g  # noqa: E402
import test_backports as tb  # noqa: E402
from test_generate import needs_node, read_src, reviewers_page  # noqa: E402


class VocabularyTest(unittest.TestCase):
    @needs_node
    def test_turns_and_tags(self):
        got = reviewers_page("console.log(JSON.stringify({order: STAGE_ORDER, cls: Object.keys(STAGE_CLASS),"
                             " tip: Object.keys(STAGE_TIP), card: Object.keys(TURN_CARD_LABEL), cards: cards.map(c => c[0]),"
                             " tags: TAG_ORDER, label: Object.keys(TAG_LABEL), who: Object.keys(TAG_WHO)}));")
        turns = list(g.STAGES)
        self.assertEqual(got["order"], turns)  # read from the page data, so the rule order is generate.STAGES
        for table in ("cls", "tip", "card"):
            self.assertEqual(sorted(got[table]), sorted(turns), f"{table}: one entry per turn of generate.STAGES")
        self.assertEqual([k for k in got["cards"] if k in turns], turns)  # one headline card per turn, in rule order
        self.assertEqual(got["tags"], list(g.APPROVAL_TAGS))
        for table in ("label", "who"):
            self.assertEqual(sorted(got[table]), sorted(g.APPROVAL_TAGS), f"{table}: one entry per approval tag")
        self.assertEqual(sorted(g.POOL_TAG.values()), sorted(g.APPROVAL_TAGS))

    def test_author_turn_columns(self):
        self.assertEqual(sorted(g.AUTHOR_TURN_FIELDS), sorted(g.STAGES), "AUTHOR_TURN_FIELDS: one field per turn")
        columns = re.findall(r'data-k="(\w+)"', read_src("authors.html"))
        for field in g.AUTHOR_TURN_FIELDS.values():
            self.assertIn(field, columns, f"Author View has no column for {field}")

    @needs_node
    def test_backport_states(self):
        with mock.patch.dict(bp.BOARDS, tb.TEST_BOARDS, clear=True):
            data = bp.build(tb.raw_fixture(eligibility=tb.EL), tb.NOW, fetch=tb.fake_fetch)
        got = tb.page_run(data, "console.log(JSON.stringify({order: STATE_ORDER, state: Object.keys(STATE),"
                                " name: Object.keys(STATE_NAME)}));")
        # The page's tables list every state but backported, which has no row there.
        self.assertEqual(got["order"] + ["backported"], list(bp.STATES))
        self.assertEqual(sorted(got["state"]), sorted(got["order"]), "STATE: one entry per state in a table")
        self.assertEqual(sorted(got["name"]), sorted(bp.STATES), "STATE_NAME: one filter name per state")


if __name__ == "__main__":
    unittest.main()
