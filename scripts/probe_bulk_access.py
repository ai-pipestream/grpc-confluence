#!/usr/bin/env python3
"""Compares one listing that answers restrictions for many items with the v2 reads per item.

Read-only unless WRITE=1. Prints counts, types, times and status codes; no names, accounts or tokens.
"""
import base64
import collections
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

SITE = (os.environ.get("CONFLUENCE_BASE_URL") or "https://pipestreamai.atlassian.net/wiki").rstrip("/")
ORIGIN = "{0.scheme}://{0.netloc}".format(urllib.parse.urlsplit(SITE))
AUTH = "Basic " + base64.b64encode(
    (os.environ["CONFLUENCE_EMAIL"] + ":" + os.environ["CONFLUENCE_API_TOKEN"]).encode()).decode()
SPACE = "CLAUDEGRPC"
ACCESS = ",".join("restrictions.%s.restrictions.%s" % (o, p) for o in ("read", "update") for p in ("user", "group"))


def call(path, query=None, method="GET", body=None):
    url = path if path.startswith("http") else (ORIGIN + path if path.startswith("/wiki/") else SITE + path)
    if query:
        url += "?" + urllib.parse.urlencode(query)
    request = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode(),
                                     headers={"Authorization": AUTH, "Accept": "application/json",
                                              "Content-Type": "application/json"})
    began = time.time()
    try:
        with urllib.request.urlopen(request, timeout=120) as answer:
            data = answer.read()
            return answer.status, (json.loads(data) if data else {}), time.time() - began, len(data)
    except urllib.error.HTTPError as error:
        data = error.read()
        try:
            message = str(json.loads(data).get("message", ""))[:160]
        except ValueError:
            message = "no JSON"
        return error.code, {"message": message}, time.time() - began, len(data)


def search(cql, expand, limit):
    path, query, items, calls = "/rest/api/content/search", {"cql": cql, "expand": expand, "limit": limit}, [], []
    while path:
        status, body, took, size = call(path, query)
        calls.append((status, len(body.get("results", [])), body.get("limit"), round(took, 2), size))
        if status != 200:
            print("   ", status, body.get("message"))
            break
        items += body["results"]
        following = body.get("_links", {}).get("next")
        path, query = (("/wiki" + following if not following.startswith("/wiki") else following) if following
                       else None), None
        if len(calls) > 60:
            print("    stopped after 60 calls")
            break
    return items, calls


def principals(item):
    """(operation, principal type, id) of a v1 item, and whether a nested list is cut short."""
    found, cut = set(), False
    for operation in ("read", "update"):
        lists = item.get("restrictions", {}).get(operation, {}).get("restrictions", {})
        for kind, key in (("user", "accountId"), ("group", "id")):
            nested = lists.get(kind, {})
            cut |= nested.get("size", 0) >= nested.get("limit", 10 ** 9) or "next" in nested.get("_links", {})
            found |= {(operation, kind, one.get(key)) for one in nested.get("results", [])}
    return frozenset(found), cut


SEGMENT = {"page": "pages", "blogpost": "blogposts", "whiteboard": "whiteboards", "database": "databases",
           "folder": "folders"}


def v2(item):
    segment = SEGMENT[item["type"]]
    base = "/api/v2/%s/%s" % (segment, item["id"])
    permissions, state, ancestors = call(base + "/permissions", {"limit": 250}), call(base + "/restriction-state"), \
        call(base + "/ancestors", {"limit": 250}) if item["type"] != "blogpost" else (200, {"results": []}, 0, 0)
    return (item["id"],
            frozenset((p["operation"], p["principal"]["principalType"], p["principal"]["principalId"])
                      for p in permissions[1].get("results", [])),
            state[1].get("state", state[0]), [(a["type"], a["id"]) for a in ancestors[1].get("results", [])])


def compare(items, label):
    with ThreadPoolExecutor(4) as pool:
        per_item = {one[0]: one for one in pool.map(v2, items)}
    tally = collections.Counter()
    for item in items:
        bulk, cut = principals(item)
        _, direct, state, ancestors = per_item[item["id"]]
        kinds = lambda s: tuple(sorted(collections.Counter(p[:2] for p in s).items()))
        tally["type=%s state=%s v1=%s v2=%s principals_equal=%s cut=%s" % (
            item["type"], state, kinds(bulk), kinds(direct), bulk == direct, cut)] += 1
        same = [(a["type"], a["id"]) for a in item.get("ancestors", [])] == ancestors
        tally["ancestors_equal=%s v2_types=%s" % (same, sorted({a[0] for a in ancestors}))] += 1
    print("==", label)
    for line, count in sorted(tally.items()):
        print("  ", count, line)


def listed(space_id, segment):
    path, query, found = "/api/v2/" + segment, {"space-id": space_id, "limit": 250}, set()
    calls = 0
    while path:
        status, body, _, _ = call(path, query)
        calls += 1
        if status != 200:
            print("  ", segment, status, body.get("message"))
            return found
        found |= {one["id"] for one in body["results"]}
        path, query = body.get("_links", {}).get("next"), None
    print("   v2 lists", len(found), segment, "in", calls, "calls")
    return found


def reads():
    status, body, _, _ = call("/api/v2/spaces", {"keys": SPACE})
    space = body["results"][0]
    print("home page:", bool(space.get("homepageId")))
    for limit in (200, 1000):
        for expand in (ACCESS, ACCESS + ",ancestors", ACCESS + ",ancestors,version"):
            began = time.time()
            items, calls = search('space = "%s" and type in (page, blogpost) order by created asc' % SPACE, expand,
                                  limit)
            print("limit", limit, "expansions", expand.count(",") + 1, ":", len(items), "items, ",
                  len({i["id"] for i in items}), "distinct,", len(calls), "calls,", round(time.time() - began, 1),
                  "s; first", calls[0], "last", calls[-1])
    pages, posts = listed(space["id"], "pages"), listed(space["id"], "blogposts")
    found = {i["id"] for i in items}
    print("   listed but not found by CQL:", len((pages | posts) - found), "; found but not listed:",
          len(found - pages - posts))
    restricted = [i for i in items if principals(i)[0]]
    print("   items with any restriction by v1:", len(restricted))
    compare(restricted[:60] + items[:20] + items[len(items) // 2:len(items) // 2 + 40] + items[-40:],
            "pages and posts, v1 listing against v2 per item")
    for kind in ("whiteboard", "database", "folder", "embed", "whiteboard, database, folder, embed"):
        found, calls = search('space = "%s" and type in (%s)' % (SPACE, kind), ACCESS + ",ancestors,version", 200)
        print("type in (%s):" % kind, len(found), "items", calls, collections.Counter(i["type"] for i in found))
    compare([i for i in found if i["type"] in SEGMENT], "tree items")
    for name, path, query in (
            ("v1 content listing", "/rest/api/content", {"spaceKey": SPACE, "type": "page", "limit": 200,
                                                          "expand": ACCESS + ",ancestors"}),
            ("v1 space content", "/rest/api/space/%s/content/page" % SPACE, {"limit": 200, "expand": ACCESS}),
            ("v2 descendants of the home page", "/api/v2/pages/%s/descendants" % space.get("homepageId"),
             {"limit": 250, "depth": 5})):
        status, body, took, size = call(path, query)
        results = body.get("results", body.get("page", {}).get("results", []))
        print(name, status, body.get("message", ""), len(results), "items", round(took, 2), "s", size, "bytes",
              collections.Counter(r.get("type") for r in results), "keys", sorted(results[0]) if results else "")


if __name__ == "__main__":
    reads()
