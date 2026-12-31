"""Offline checks of the scale pages' removal: python3 scripts/test_remove_scale_pages.py.

Runs against pages in memory; never contacts Confluence.
"""
import threading
import unittest
import urllib.parse

from purge_test_trash import Refused
from remove_scale_pages import level, remove, split

SPACE = "7"


def page(page_id, title, parent=None):
    return {"id": page_id, "title": title, "parentId": parent, "spaceId": SPACE, "status": "current"}


def seeded():
    return [page("1", "Home"), page("2", "pipestream-scale root", "1"),
            page("3", "pipestream-scale section 000", "2"), page("4", "pipestream-scale page 00000", "3"),
            page("5", "pipestream-scale page 00001", "3"), page("6", "Notes on pipestream-scale", "1")]


class FakeSite:
    """A space in memory that refuses the first delete of the pages in refuse_once."""

    base_url = "https://site.example/wiki"

    def __init__(self, pages, refuse_once=()):
        self.pages = {entry["id"]: dict(entry) for entry in pages}
        self.refuse_once = set(refuse_once)
        self.deleted = []
        self.lock = threading.Lock()

    def space_id(self):
        return SPACE

    def list_all(self, url):
        status = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["status"][0]
        return [dict(entry) for entry in self.pages.values() if entry["status"] == status]

    def call(self, method, url):
        with self.lock:
            page_id = url.rsplit("/", 1)[1]
            if page_id in self.refuse_once:
                self.refuse_once.remove(page_id)
                raise Refused("DELETE answered 500")
            assert method == "DELETE" and self.pages[page_id]["status"] == "current"
            self.pages[page_id]["status"] = "trashed"

    def purge(self, route, page_id):
        with self.lock:
            assert route == "pages" and self.pages[page_id]["status"] == "trashed"
            del self.pages[page_id]
            self.deleted.append(page_id)


class Level(unittest.TestCase):
    def test_only_the_seeds_own_titles_count(self):
        self.assertEqual([level("pipestream-scale root"), level("pipestream-scale section 049"),
                          level("pipestream-scale page 04999")], ["root", "section", "page"])
        for title in ("pipestream-scale", "pipestream-scale page 1", "pipestream-scale page 00001 copy",
                      "Copy of pipestream-scale page 00001", "pipestream-scale section 0a1", "Home"):
            self.assertIsNone(level(title), title)


class Split(unittest.TestCase):
    def test_a_strangers_page_under_the_seed_stops_it(self):
        with self.assertRaises(Refused):
            split(seeded() + [page("9", "Mine", "3")])

    def test_a_seed_title_elsewhere_stops_it(self):
        with self.assertRaises(Refused):
            split(seeded() + [page("9", "pipestream-scale page 00002", "1")])


class Remove(unittest.TestCase):
    def test_the_seed_goes_from_the_bottom_up_and_the_rest_stays(self):
        site = FakeSite(seeded())
        self.assertTrue(remove(site))
        self.assertEqual(sorted(site.deleted[:2]) + site.deleted[2:], ["4", "5", "3", "2"])
        self.assertEqual(set(site.pages), {"1", "6"})

    def test_a_refused_page_is_tried_again_before_what_it_sits_under(self):
        site = FakeSite(seeded(), refuse_once={"5"})
        self.assertTrue(remove(site))
        self.assertEqual(site.deleted, ["4", "5", "3", "2"])

    def test_a_page_an_earlier_run_left_in_the_trash_goes_too_and_other_trash_stays(self):
        site = FakeSite(seeded() + [page("8", "Old notes")])
        site.pages["4"]["status"] = "trashed"
        site.pages["8"]["status"] = "trashed"
        self.assertTrue(remove(site))
        self.assertEqual(set(site.pages), {"1", "6", "8"})

    def test_nothing_is_deleted_when_a_page_is_out_of_place(self):
        site = FakeSite(seeded() + [page("9", "Mine", "4")])
        with self.assertRaises(Refused):
            remove(site)
        self.assertEqual(len(site.pages), 7)


if __name__ == "__main__":
    unittest.main()
