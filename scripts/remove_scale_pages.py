"""Remove the pages of the scale run (ScaleSeed) from the live test space, CLAUDEGRPC, and nothing else.

    python3 scripts/remove_scale_pages.py           # count only
    python3 scripts/remove_scale_pages.py --delete  # trash and purge them, then count again

The seed is the page "pipestream-scale root", the pages "pipestream-scale
section 000" and up under it, and the pages "pipestream-scale page 00000" and
up under those, with their attachments. A page with such a title in another
place, or any other page under one of them, stops the script before it deletes
anything. After the delete, every other page of the space must still be there.
A page whose delete was refused is tried again after a new listing. Uses the
environment, the fixed space and the rules of purge_test_trash.py. Deleting
cannot be undone; the next scale run writes the pages again.
"""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import os
import sys
import urllib.parse

from purge_test_trash import DEFAULT_BASE_URL, SPACE_KEY, Refused, Site

PREFIX = "pipestream-scale "
# The order of deleting: pages before what they sit under.
LEVELS = ("page", "section", "root")
DIGITS = {"page": 5, "section": 3}
ABOVE = {"page": "section", "section": "root"}
WORKERS = 8
ROUNDS = 4


def level(title):
    """Which part of the seed has this title: "page", "section", "root", or None for any other title."""
    if title == PREFIX + "root":
        return "root"
    for name, digits in DIGITS.items():
        number = title.removeprefix(PREFIX + name + " ")
        if number != title and len(number) == digits and number.isascii() and number.isdigit():
            return name
    return None


def split(pages):
    """The seed's pages by level, and the ids of all others; refuses a page that is not where the seed puts it."""
    levels = {str(page["id"]): level(page["title"]) for page in pages}
    seed = {name: [] for name in LEVELS}
    others = set()
    for page in pages:
        page_id = str(page["id"])
        own = levels[page_id]
        above = levels.get(str(page.get("parentId")))
        if own is None:
            if above is not None:
                raise Refused("page " + page_id + " is not the seed's but sits under a page of the seed")
            others.add(page_id)
            continue
        if own in ABOVE and above != ABOVE[own]:
            raise Refused("page " + page_id + " has the title of a seeded " + own + " but sits elsewhere")
        seed[own].append(page_id)
    return seed, others


def listed(site, space_id, status):
    """Every page of the test space with this status."""
    pages = site.list_all(site.base_url + "/api/v2/spaces/" + urllib.parse.quote(str(space_id)) + "/pages?"
                          + urllib.parse.urlencode({"status": status, "limit": 250}))
    for page in pages:
        if str(page.get("spaceId")) != str(space_id) or page.get("status") != status:
            raise Refused("the listing of " + status + " pages holds page " + str(page.get("id")) + " of space "
                          + str(page.get("spaceId")) + ", " + str(page.get("status")))
    return pages


def trashed_seed(site, space_id):
    """The ids of the seed's pages in the trash, by level."""
    seed = {name: [] for name in LEVELS}
    for page in listed(site, space_id, "trashed"):
        own = level(page["title"])
        if own is not None:
            seed[own].append(str(page["id"]))
    return seed


def report(text, seed):
    print(text + ": " + ", ".join(str(len(seed[name])) + " " + name for name in LEVELS), flush=True)


def delete(site, seed, trash_first):
    """Deletes the pages level by level; returns how many deletes were refused, by answer."""
    def one(page_id):
        try:
            if trash_first:
                site.call("DELETE", site.base_url + "/api/v2/pages/" + urllib.parse.quote(page_id))
            site.purge("pages", page_id)
            return None
        except (Refused, OSError) as error:
            return str(error).replace(page_id, "{id}")[:200]

    refusals = Counter()
    with ThreadPoolExecutor(WORKERS) as workers:
        for name in LEVELS:
            answers = Counter(answer for answer in workers.map(one, seed[name]) if answer)
            refusals += answers
            if answers:
                # What sits under a page goes first, so the levels above wait for the next round.
                break
    return refusals


def remove(site):
    """Removes the seed; true when nothing of it is left and every other page is still there."""
    space_id = site.space_id()
    seed, before = split(listed(site, space_id, "current"))
    report("Pages of the seed in " + SPACE_KEY, seed)
    print(f"Other pages in {SPACE_KEY}: {len(before)}", flush=True)
    for _ in range(ROUNDS):
        refusals = delete(site, seed, trash_first=True) + delete(site, trashed_seed(site, space_id), trash_first=False)
        for answer, count in refusals.items():
            print(f"refused {count} times: {answer}", flush=True)
        seed, others = split(listed(site, space_id, "current"))
        trashed = trashed_seed(site, space_id)
        report("Left in the space", seed)
        report("Left in the trash", trashed)
        missing = before - others
        if missing:
            raise Refused("pages that are not the seed's are gone: " + ", ".join(sorted(missing)))
        if not any(seed.values()) and not any(trashed.values()):
            print(f"Other pages in {SPACE_KEY}, all still there: {len(before)}")
            return True
    return False


def main(argv):
    if argv not in ([], ["--delete"]):
        print("usage: remove_scale_pages.py [--delete]", file=sys.stderr)
        return 2
    email = os.environ.get("CONFLUENCE_EMAIL", "").strip()
    token = os.environ.get("CONFLUENCE_API_TOKEN", "").strip()
    if not email or not token:
        print("CONFLUENCE_EMAIL and CONFLUENCE_API_TOKEN (a test space admin) are required", file=sys.stderr)
        return 2
    site = Site(os.environ.get("CONFLUENCE_BASE_URL", "").strip() or DEFAULT_BASE_URL, email, token)
    try:
        if argv == ["--delete"]:
            return 0 if remove(site) else 1
        space_id = site.space_id()
        seed, others = split(listed(site, space_id, "current"))
        report("Pages of the seed in " + SPACE_KEY, seed)
        report("Pages of the seed in the trash", trashed_seed(site, space_id))
        print(f"Other pages in {SPACE_KEY}: {len(others)}")
        return 0
    except Refused as refused:
        print("refused: " + str(refused), file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
