"""Offline checks of the trash purge's ordering and guards: python3 scripts/test_purge_test_trash.py.

Pure functions only; never contacts Confluence.
"""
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


if __name__ == "__main__":
    unittest.main()
