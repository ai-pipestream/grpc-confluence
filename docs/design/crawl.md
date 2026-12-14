# How the Confluence crawler works

The design notes behind `ConfluenceCrawler`, its steps and `ContentInventory`.
The javadoc of those classes says what they do; this page says why.

## What a pass emits

A pass lists the spaces in scope (every space, or the configured allowlist),
then sweeps each space's pages and blog posts, bodies in the configured
format, with each item's footer and inline comments, attachments (metadata;
the bytes come from `ConfluenceClient.openAttachmentStream` on demand),
labels and properties. Every entity leaves as a `ConfluenceChange{UPSERT}`,
and each completed space leaves one `ConfluenceSnapshot` with per-kind counts
and the resume cursor.

Full passes emit `source=CRAWL` with the run id as the change cursor.

Work fans out on virtual threads, at most `crawlWorkers` pages and blog posts
at a time (`ConfluenceLimits`), so the sink must be thread-safe. Each space
sweep logs the request budget it used.

## Resume cursors

The resume cursor of a pass is the time the pass began, less
`CURSOR_OVERLAP` (5 minutes), read before the first list call. It is never
taken from the modification times the pass saw. A pass runs for a long time,
and an edit made to an item after the pass listed it is older than a later
edit the pass did see, so a cursor at the newest time seen would put that
edit behind it for good. The next pass therefore emits again whatever changed
inside the overlap; consumers already treat every change as an upsert. The
overlap also covers the difference between this host's clock and
Confluence's, and an edit that a list call does not show yet although its
timestamp has passed.

## Incremental passes and the CQL step

An incremental pass lists pages and blog posts with `sort=-modified-date` (a
v2 list parameter, per the spec's `PageSortOrder` and `BlogPostSortOrder`),
walks newest first, stops at the stored cursor and emits
`source=CQL_INCREMENTAL`. Only pages and blog posts (and what hangs on them)
modified after the cursor are emitted in full.

Comments and attachments do not change the version of the page or blog post
they are on. With the CQL step, the pass then searches with CQL
(`CqlChanges`, run by `CqlChangeCrawl`) for the comments and attachments
modified at or after the cursor, and emits each one, read again through
REST v2, unless its page or blog post was crawled in full this pass. Each
such change carries the hit's `lastModified` in `modified_at`. CQL answers
current content only, so a removal is found only when the search index still
lists a hit whose REST v2 read answers 404 (sent as a delete). Other removals
reach the feed through the Forge delete and trash events, or a full `Sync`.

A label add or removal changes no version and no `lastmodified`, so neither
CQL nor the walk sees it: labels reach the change feed through the Forge
`avi:confluence:added:label` and `removed:label` events.

Security data does not change a content version either, so every incremental
pass reads it again for every owner in scope: the space (its permission and
role assignments, emitted with the space), and each page and blog post
through one more metadata-only list walk per space and kind (no bodies), with
two reads per item (`restriction-state` and the `permissions` pages). Under
each page the non-page tree is visited again: one `direct-children` walk per
page and one read per whiteboard, database, folder or Smart Link, which is
emitted again (and, for a database, its fields and entries read again) only
when its version is newer than the cursor. Its security data is read again
every pass.

## Security data

Security-trimming data rides along with the content (`SecurityCrawl`): per
space its permission assignments and, on tenants with role-based access, its
role assignments; per page, blog post, whiteboard, database and folder its
restriction state and direct content permissions.

The non-page content of the tree (whiteboards, databases, folders, Smart
Links) is found through the direct children of each crawled page, and
recursively through the non-page nodes. Every crawled database also emits
its field definitions and entries. These sub-entities have no id of their
own, so their `entity_id` is composed from the owner and the item's identity,
for example `page:123/permission/read/user/abc`.

Each owner also gets its owner chain (`page:123/access`: the item, then its
restrictable ancestors, nearest first, each with its restriction state and
direct permissions, read once per run), and each space its grants in one
record (`space:<id>/access`). Every group of the site's group directory, and
every group a permission names, is emitted with its members
(`group:<id>/member/<account id>`), and every named user with what the API
shows of them, email included (`PrincipalCrawl`).

Security data fails closed. Each owner is emitted with an `AclCompleteness`
on its envelope, and every security read also emits the owner's
`restriction-state` record carrying the same marker. A security route that
answers 404 is not served (complete, nothing to emit). Any other 4xx, on the
first page or a later one, marks the owner `UNAVAILABLE` (logged at WARN) and
keeps what was read. Non-security routes a tenant does not serve (direct
children, the experimental database routes) are logged at WARN and skipped.

## Deletes by absence

`ContentInventory` holds the spaces, pages, blog posts, whiteboards,
databases, folders, Smart Links, comments and attachments a change feed knows
to exist. `InventoryReconcile` sends the deletes that follow when a pass lists
its scope in full without them.

An item is known once a pass's listing has shown it, or once the feed has
sent an upsert of it. A sent delete forgets it. Each pass collects what its
listings showed in a `ContentInventory.Pass`. When the pass has listed
everything it covers, `plan` compares: a known item the pass would have
listed and did not becomes a suspect, and a suspect that the next pass which
checks it does not list either is due. A due item is deleted only once a
direct read confirms it (`Candidate`): the read answers 404 or 403 (the
service user may not view it, which a security-trimmed index treats as
deleted), or a status outside `current` and `archived`. A page, blog post or
tree item of a confirmed space, and a comment or attachment of a confirmed
page or blog post, are confirmed with it. A read that shows the item exists
clears it. A due item whose read fails, or that the pass's read budget
(`Settings.confirmReads`) does not reach, stays a suspect for a later pass.

A listed item the inventory does not know, after its first pass, is a repair
(`Plan.repairs`): an item this feed deleted that is listed again, or an item
restored, moved into the scope or made visible again. It is read again and
sent as an upsert, at most `Settings.repairReads` per pass; until then it
stays unknown, so a later pass tries again. A comment or attachment is a
repair only under a page or blog post whose comments and attachments (or
inline comments) an earlier pass listed, so the first listing of a page
learns its comments without reading them. Reads of due items and of repairs
are spent in the order of their last read, items never read first, so each
one is read within a bounded number of passes whatever the others answer. A
live doc is never deleted by absence: the v2 page listing does not document
whether it lists live docs.

An inventory outlives the stream that used it: `ConfluenceChangeGrpcService`
keeps one per connection and space scope, so a stream opened again after a
failure or a disconnect goes on with the same suspects. A pass of another
site, account or space allowlist than the first (`pinScope`) starts the
inventory again. More tracked ids than `Settings.maxIds` turn deletes by
absence off for the inventory.

Pages and blog posts are listed space by space in every pass, and the
non-page tree below every page; spaces come from the space listing. The root
comments and attachments of a page or blog post are listed when the pass
crawls it in full, and otherwise when it falls in the pass's window: at most
`Settings.window` pages and blog posts per pass, in id order, continuing
where the previous pass stopped. For a page or blog post the pass crawled in
full, the window lists only its inline comments. Inline comments count as
listed in full only from the window's listing, which names every resolution
status. Comment replies are not tracked.

The state lives in memory and is thread-safe.
