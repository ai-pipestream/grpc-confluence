"""Offline checks of the trash purge's ordering and guards: python3 scripts/test_purge_test_trash.py.

Pure functions only; never contacts Confluence.
"""
from pathlib import Path
import unittest

from purge_test_trash import Refused, check_space, next_url, purge_order

BASE = "https://pipestreamai.atlassian.net/wiki"


class NextUrl(unittest.TestCase):
    def test_last_page(self):
        self.assertIsNone(next_url(BASE, {"results": [], "_links": {}}))

    def test_relative_next_joins_the_site_origin(self):
        answer = {"_links": {"next": "/wiki/api/v2/spaces/7/pages?cursor=abc"}}
        self.assertEqual(next_url(BASE, answer),
                         "https://pipestreamai.atlassian.net/wiki/api/v2/spaces/7/pages?cursor=abc")

    def test_next_on_another_host_is_refused(self):
        with self.assertRaises(Refused):
            next_url(BASE, {"_links": {"next": "https://elsewhere.example/wiki/api/v2/x"}})


class PurgeOrder(unittest.TestCase):
    def test_children_before_parents(self):
        pages = [{"id": "1"}, {"id": "2", "parentId": "1"}, {"id": "3", "parentId": "2"},
                 {"id": "4", "parentId": "999"}]
        order = [page["id"] for page in purge_order(pages)]
        self.assertLess(order.index("3"), order.index("2"))
        self.assertLess(order.index("2"), order.index("1"))
        self.assertEqual(sorted(order), ["1", "2", "3", "4"])

    def test_parent_loop_is_refused(self):
        with self.assertRaises(Refused):
            purge_order([{"id": "1", "parentId": "2"}, {"id": "2", "parentId": "1"}])


class CheckSpace(unittest.TestCase):
    def test_items_of_the_test_space_pass(self):
        check_space([{"id": "1", "spaceId": "7798786", "status": "trashed"}], 7798786, "page")

    def test_item_of_another_space_stops_the_run(self):
        with self.assertRaises(Refused):
            check_space([{"id": "1", "spaceId": "42", "status": "trashed"}], "7798786", "page")

    def test_current_item_stops_the_run(self):
        with self.assertRaises(Refused):
            check_space([{"id": "1", "spaceId": "7798786", "status": "current"}], "7798786", "page")


WORKFLOWS = Path(__file__).resolve().parents[1] / ".github/workflows"
WORKFLOW = (WORKFLOWS / "ci.yml").read_text()
LIVE_CORE = (WORKFLOWS / "live-core.yml").read_text()


def job_block(name):
    """The text of one job in ci.yml, from its name line to the next job."""
    tail = WORKFLOW.split("\n  " + name + ":\n", 1)[1]
    lines = []
    for line in tail.splitlines():
        if line and not line.startswith("    ") and not line.startswith("  #"):
            break
        lines.append(line)
    return "\n".join(lines)


def job_line(name, key):
    for line in job_block(name).splitlines():
        if line.startswith("    " + key + ": "):
            return line.split(": ", 1)[1]
    raise AssertionError(name + " has no " + key)


class SerializedAgainstOtherRuns(unittest.TestCase):
    """Run A trashes a fixture, run B purges, run A restores: the workflow must make that order impossible."""

    def test_dispatched_runs_share_one_group_and_none_is_cancelled_while_running(self):
        block = WORKFLOW.split("\nconcurrency:\n", 1)[1].split("\n\n", 1)[0]
        self.assertIn("group: ${{ github.event_name == 'workflow_dispatch' && 'confluence-test-space'"
                      " || format('ci-{0}', github.run_id) }}", block)
        self.assertIn("cancel-in-progress: false", block)

    def test_the_runs_through_the_core_are_started_by_hand_in_the_same_group(self):
        triggers = LIVE_CORE.split("\non:\n", 1)[1].split("\n    inputs:\n", 1)[0]
        self.assertEqual(triggers.strip(), "workflow_dispatch:")
        block = LIVE_CORE.split("\nconcurrency:\n", 1)[1].split("\n\n", 1)[0]
        self.assertEqual(block.split("\n"), ["  group: confluence-test-space", "  cancel-in-progress: false"])

    def test_the_purge_and_every_job_it_waits_for_run_only_when_dispatched(self):
        writers = job_line("purge-confluence-test-trash", "needs").strip("[]").split(", ")
        self.assertIn("live-confluence-write", writers)
        for name in writers + ["purge-confluence-test-trash"]:
            self.assertIn("github.event_name == 'workflow_dispatch'", job_line(name, "if"), name)

    def test_no_job_has_a_concurrency_group_that_could_cancel_a_waiting_job_of_the_same_run(self):
        job_level = [line for line in WORKFLOW.splitlines()
                     if line.startswith(" ") and line.strip().startswith("concurrency:")]
        self.assertEqual(job_level, [])


if __name__ == "__main__":
    unittest.main()
