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


def look(page, note, expect=None, patience=180):
    """Reads one page both ways until the listing shows what the v2 reads show, and says how long it took."""
    began, first = time.time(), None
    while True:
        items, _ = search('space = "%s" and id = %s' % (SPACE, page), ACCESS + ",ancestors,version,history", 200)
        now = (principals(items[0])[0], [a["id"] for a in items[0].get("ancestors", [])]) if items else None
        if first is None:
            first = now
        if (expect is None and now is not None) or (expect is not None and now is not None and expect(now[0])) \
                or time.time() - began > patience:
            break
        time.sleep(1)
    base = "/api/v2/pages/%s" % page
    v2_all = call(base + "/permissions", {"limit": 250})[1].get("results", [])
    state = call(base + "/restriction-state")[1]
    kinds = lambda s: sorted(collections.Counter(p[:2] for p in s).items())
    print("%-46s listed after %5.1f s (first look the same: %s) | v1 %s | v2 state %s %s dates %s" % (
        note, time.time() - began, first == now, "not found" if now is None else kinds(now[0]),
        state.get("state"), kinds({(p["operation"], p["principal"]["principalType"], p["principal"]["principalId"])
                                   for p in v2_all}), len({p.get("createdAt") for p in v2_all})))
    if items:
        history = items[0].get("history", {})
        users = {p["principal"]["principalId"] for p in v2_all if p["principal"]["principalType"] == "user"}
        print("    history keys", sorted(history), "v2 users are the creator:",
              users == {history.get("createdBy", {}).get("accountId")}, "the owner:",
              users == {history.get("ownedBy", {}).get("accountId")})
    return now


def writes():
    space = call("/api/v2/spaces", {"keys": SPACE})[1]["results"][0]
    me = call("/rest/api/user/current")[1]["accountId"]
    groups = call("/rest/api/group", {"limit": 5})[1]["results"]
    group = groups[0]["id"]
    made = []

    def page(title, parent):
        status, body, _, _ = call("/api/v2/pages", method="POST", body={
            "spaceId": space["id"], "status": "current", "title": title + " " + str(int(time.time())),
            "parentId": parent, "body": {"representation": "storage", "value": "<p>probe</p>"}})
        print("create", status)
        made.append(body["id"])
        return body["id"]

    def change(note, path, method, body, expect, query=None):
        status, answer, _, _ = call(path, query, method, body)
        print(note, "->", status, answer.get("message", "") if status >= 300 else "")
        if status < 300:
            look(target, note, expect)

    try:
        parent = page("access probe parent", space["homepageId"])
        target = page("access probe child", parent)
        look(target, "created")
        base = "/api/v2/pages/%s" % target
        theirs = {"principalType": "group", "principalId": group}
        change("v2 add group read while OPEN", base + "/permissions", "POST",
               {"permissions": [{"operation": "read", "principals": [theirs]}]}, None)
        change("v2 add group update while OPEN", base + "/permissions", "POST",
               {"permissions": [{"operation": "update", "principals": [theirs]}]}, None)
        change("v2 state EDIT_RESTRICTED", base + "/restriction-state", "PUT", {"state": "EDIT_RESTRICTED"},
               lambda s: any(p[0] == "update" for p in s))
        change("v2 state VIEW_RESTRICTED", base + "/restriction-state", "PUT", {"state": "VIEW_RESTRICTED"},
               lambda s: any(p[0] == "read" for p in s))
        change("v2 group back to read", base + "/permissions", "POST",
               {"permissions": [{"operation": "read", "principals": [theirs]}]},
               lambda s: ("update", "group", group) not in s)
        change("v2 delete the group's permission", base + "/permissions", "DELETE", None,
               lambda s: not any(p[1] == "group" for p in s), {"principal-type": "group", "principal-id": group})
        change("v2 state OPEN", base + "/restriction-state", "PUT", {"state": "OPEN"}, lambda s: not s)
        change("v1 restrict read to the account", "/rest/api/content/%s/restriction" % target, "PUT",
               {"results": [{"operation": "read", "restrictions": {"user": [{"type": "known", "accountId": me}]}},
                            {"operation": "update", "restrictions": {"user": [{"type": "known", "accountId": me}]}}]},
               lambda s: any(p[0] == "read" for p in s))
        change("v1 delete the restrictions", "/rest/api/content/%s/restriction" % target, "DELETE", None,
               lambda s: not s)
        parent_two = page("access probe other parent", space["homepageId"])
        status, _, _, _ = call("/rest/api/content/%s/move/append/%s" % (target, parent_two), method="PUT")
        began = time.time()
        while status < 300 and time.time() - began < 180:
            items, _ = search('id = %s' % target, "ancestors,version", 200)
            if items and items[0]["ancestors"][-1]["id"] == parent_two:
                break
            time.sleep(1)
        print("move", status, "listed after", round(time.time() - began, 1), "s")
        status, folder, _, _ = call("/api/v2/folders", method="POST", body={
            "spaceId": space["id"], "title": "access probe folder " + str(int(time.time())), "parentId": parent})
        print("create folder", status)
        if status < 300:
            began = time.time()
            while time.time() - began < 180:
                items, _ = search('space = "%s" and type = folder' % SPACE, "ancestors,version", 200)
                if any(i["id"] == folder["id"] for i in items):
                    break
                time.sleep(1)
            print("folder found by CQL after", round(time.time() - began, 1), "s, found:",
                  any(i["id"] == folder["id"] for i in items))
            inside = page("access probe in folder", folder["id"])
            print("  the page's v2 parent type:", call("/api/v2/pages/" + inside)[1].get("parentType"))
            print("  restrict the folder:", call("/api/v2/folders/%s/restriction-state" % folder["id"], method="PUT",
                                                  body={"state": "VIEW_RESTRICTED"})[0])
            began = time.time()
            while time.time() - began < 180:
                items, _ = search('space = "%s" and id in (%s, %s)' % (SPACE, folder["id"], inside),
                                  ACCESS + ",ancestors,version", 200)
                by_id = {i["id"]: i for i in items}
                if len(by_id) == 2 and principals(by_id[folder["id"]])[0]:
                    break
                time.sleep(1)
            print("  folder and page listed with the restriction after", round(time.time() - began, 1), "s:",
                  {i["type"]: sorted(p[:2] for p in principals(i)[0]) for i in items})
            for one, segment in ((folder["id"], "folders"), (inside, "pages")):
                v2_above = call("/api/v2/%s/%s/ancestors" % (segment, one), {"limit": 250})[1].get("results", [])
                v1_above = by_id.get(one, {}).get("ancestors", [])
                print("  ancestors of the", segment, "v1", [x["type"] for x in v1_above], "v2",
                      [x["type"] for x in v2_above], "same", [x["id"] for x in v1_above] == [x["id"] for x in v2_above])
            for one in (inside,):
                made.remove(one)
                print("trash the page in the folder", call("/api/v2/pages/" + one, method="DELETE")[0], "purge",
                      call("/api/v2/pages/" + one, {"purge": "true"}, "DELETE")[0])
            print("delete folder", call("/api/v2/folders/" + folder["id"], method="DELETE")[0])
    finally:
        for one in reversed(made):
            print("trash", call("/api/v2/pages/" + one, method="DELETE")[0],
                  "purge", call("/api/v2/pages/" + one, {"purge": "true"}, "DELETE")[0])


if __name__ == "__main__":
    writes() if os.environ.get("WRITE") == "1" else reads()
