"""Empty the trash of the live test space, CLAUDEGRPC, and nothing else.

A live run as the non-admin account trashes its pages and blog posts but
cannot purge them (purging needs a space admin), so they pile up in the
test space's trash. This lists that trash with the admin account and, with
--purge, deletes each trashed page and blog post for good.

    python3 scripts/purge_test_trash.py          # list only
    python3 scripts/purge_test_trash.py --purge  # list, purge, list again

Environment: CONFLUENCE_EMAIL and CONFLUENCE_API_TOKEN (an admin of the test
space), and CONFLUENCE_BASE_URL (default https://pipestreamai.atlassian.net/wiki).
The space key is fixed here, not read from the environment, so the script
can only ever empty the test space's trash. Every listed item must name the
test space's id, or the script stops before purging anything. Uses the
Python standard library only. Any refused call stops the run with its
status; nothing is skipped.
"""
import base64
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

SPACE_KEY = "CLAUDEGRPC"
DEFAULT_BASE_URL = "https://pipestreamai.atlassian.net/wiki"
KINDS = (("pages", "page"), ("blogposts", "blog post"))
RETRIES_ON_429 = 5


class Refused(Exception):
    """A call Confluence answered with an error, or an answer the script cannot trust."""


def next_url(base_url, answer):
    """The absolute URL of the next page of a v2 list answer, or None on the last page."""
    following = answer.get("_links", {}).get("next")
    if not following:
        return None
    base = urllib.parse.urlsplit(base_url)
    if following.startswith("/"):
        return base.scheme + "://" + base.netloc + following
    absolute = urllib.parse.urlsplit(following)
    if (absolute.scheme, absolute.netloc) != (base.scheme, base.netloc):
        raise Refused("the next page points at another host: " + absolute.netloc)
    return following


def purge_order(pages):
    """Trashed pages ordered so that a page comes before any trashed page it sits under."""
    by_id = {page["id"]: page for page in pages}
    depth = {}

    def depth_of(page_id, seen):
        if page_id in depth:
            return depth[page_id]
        if page_id in seen:
            raise Refused("trashed pages form a parent loop at page " + page_id)
        parent = by_id[page_id].get("parentId")
        value = 0 if parent not in by_id else depth_of(parent, seen | {page_id}) + 1
        depth[page_id] = value
        return value

    for page_id in by_id:
        depth_of(page_id, frozenset())
    return sorted(pages, key=lambda page: (-depth[page["id"]], page["id"]))


def check_space(items, space_id, kind):
    """Stop unless every listed item says it is in the test space."""
    for item in items:
        if str(item.get("spaceId")) != str(space_id):
            raise Refused(kind + " " + str(item.get("id")) + " names space "
                          + str(item.get("spaceId")) + ", not the test space " + str(space_id))
        if item.get("status") != "trashed":
            raise Refused(kind + " " + str(item.get("id")) + " is " + str(item.get("status")) + ", not trashed")


class Site:
    def __init__(self, base_url, email, token):
        self.base_url = base_url.rstrip("/")
        pair = (email + ":" + token).encode()
        self.auth = "Basic " + base64.b64encode(pair).decode()

    def call(self, method, url):
        for attempt in range(RETRIES_ON_429 + 1):
            request = urllib.request.Request(url, method=method, headers={
                "Authorization": self.auth, "Accept": "application/json"})
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    body = response.read()
                    return json.loads(body) if body else None
            except urllib.error.HTTPError as error:
                if error.code == 429 and attempt < RETRIES_ON_429:
                    wait = (error.headers.get("Retry-After") or "5").strip()
                    if not wait.isdigit():
                        raise Refused("429 with a Retry-After that is not a number of seconds: " + wait) from error
                    time.sleep(int(wait))
                    continue
                path = urllib.parse.urlsplit(url).path
                raise Refused(method + " " + path + " answered " + str(error.code)
                              + ": " + error.read().decode(errors="replace")[:300]) from error
        raise AssertionError("unreachable")

    def list_all(self, url):
        items = []
        while url:
            answer = self.call("GET", url)
            items.extend(answer["results"])
            url = next_url(self.base_url, answer)
        return items

    def space_id(self):
        url = self.base_url + "/api/v2/spaces?" + urllib.parse.urlencode({"keys": SPACE_KEY})
        spaces = self.call("GET", url)["results"]
        if len(spaces) != 1 or spaces[0].get("key") != SPACE_KEY:
            raise Refused("expected exactly one space with key " + SPACE_KEY + ", got " + str(len(spaces)))
        return spaces[0]["id"]

    def trash(self, space_id):
        found = {}
        for route, kind in KINDS:
            url = (self.base_url + "/api/v2/spaces/" + urllib.parse.quote(str(space_id)) + "/" + route
                   + "?" + urllib.parse.urlencode({"status": "trashed", "limit": 250}))
            items = self.list_all(url)
            check_space(items, space_id, kind)
            found[route] = purge_order(items) if route == "pages" else sorted(items, key=lambda i: i["id"])
        return found

    def purge(self, route, item_id):
        self.call("DELETE", self.base_url + "/api/v2/" + route + "/"
                  + urllib.parse.quote(str(item_id)) + "?purge=true")


def report(found):
    for route, kind in KINDS:
        print(f"{len(found[route])} trashed {kind}s in {SPACE_KEY}")


def main(argv):
    if argv not in ([], ["--purge"]):
        print("usage: purge_test_trash.py [--purge]", file=sys.stderr)
        return 2
    email = os.environ.get("CONFLUENCE_EMAIL", "").strip()
    token = os.environ.get("CONFLUENCE_API_TOKEN", "").strip()
    if not email or not token:
        print("CONFLUENCE_EMAIL and CONFLUENCE_API_TOKEN (a test space admin) are required", file=sys.stderr)
        return 2
    site = Site(os.environ.get("CONFLUENCE_BASE_URL", "").strip() or DEFAULT_BASE_URL, email, token)
    try:
        space_id = site.space_id()
        found = site.trash(space_id)
        report(found)
        if argv != ["--purge"]:
            return 0
        purged = 0
        for route, kind in KINDS:
            for item in found[route]:
                site.purge(route, item["id"])
                purged += 1
        print(f"purged {purged} items")
        left = site.trash(space_id)
        report(left)
        if any(left[route] for route, _ in KINDS):
            print("the trash is not empty after the purge", file=sys.stderr)
            return 1
        print(f"the {SPACE_KEY} trash is empty")
        return 0
    except Refused as refused:
        print("refused: " + str(refused), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
