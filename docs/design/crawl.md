# How the Confluence crawler works

The design notes behind `ConfluenceCrawler` and its steps.
The javadoc of those classes says what they do; this page says why.

## What a pass emits

A pass lists the spaces in scope (every space, or the configured allowlist),
then sweeps each space's pages and blog posts, bodies in the configured
format, with each item's footer and inline comments (inline ones with every
resolution status, and the replies under each comment), attachments (metadata;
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

Each space hands its cursor on with its own marker, when all of it was read, so
a pass that fails in a later space keeps the spaces it finished.

A space that is swept in full also hands on where the sweep goes on
(`SweepProgress`, sent as `SpaceSweep`). The items of several pages of a listing
are read at the same time, so a listing goes on at the first page that holds an
item not read yet. The space itself, its security data and its properties are
read again by the pass that goes on. What the sweep knew and cannot read again
travels with it: its start and resume cursor, the items it could not read, what
it could not list, and the groups and accounts that permissions named, which are
only read once every space is.

An item that could not be read does not hold the cursor back. The cursor a
space hands on (`SpaceCursor`) is that time with the ids of the items the pass
could not read (`Unread`), and the next incremental pass reads those by id: a
page or blog post with all that hangs on it, a whiteboard, database, folder or
Smart Link with the tree below it, or one comment or attachment. An item
Confluence refused (no scope, 403, 404), or whose content cannot be read,
carries the time from which it is read again; until then the walk leaves its
content out (the security data of a page or blog post is still read).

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
reach the platform through the Forge delete and trash events, or a full pass.

A label add or removal changes no version and no `lastmodified`, so neither
CQL nor the walk sees it: labels reach the platform through the Forge
`avi:confluence:added:label` and `removed:label` events.

Security data does not change a content version either. Every incremental
pass reads that of the space again (its permission and role assignments,
emitted with the space), and finds the items whose security may have changed
by comparison (`AccessListing`). Before it reads any item, a pass lists the
access of the whole space, about 200 items a request: the v2 lists of pages
and blog posts (no bodies) name the owner and parent of each, and one CQL
search through `GET /rest/api/content/search` names the users and groups each
item is restricted to, and the whiteboards, databases, folders and Smart
Links with their parent and version. The digest of an item covers its own
access and that of everything above it, so a restriction on a page changes
the digest of all below it. The cursor of the space keeps eight bytes for
each bucket of about eight items (`SpaceCursor.access_digests`), at most
4,096 buckets. The next pass reads the permissions, restriction state and
ancestors again of the items in the buckets that differ, and of those only.
It also reads the pages among them again, 100 a request, and sends the
whiteboards, databases, folders and Smart Links again, because a move gives an
item another parent and no new version. A page that only changes its place
among its siblings waits for the next full sweep.

What cannot be compared is read again in every pass: an item the search
leaves out or whose list of users or groups is cut short, everything below
such an item, and an item whose security could not be read in full. A parent
the search left out is first asked for by id, since a search can leave an
item out for a moment. The digests also cover the kinds and options of the
pass, so a pass that reads something else reads everything.

The search answers a new restriction at once, but shows the entries of an
item only while its state is not OPEN. A permission entry added to an OPEN
item changes nobody's access and no access chain, so its `content_permission`
row waits until the access of the item changes, for instance when it is
restricted, or for the next full sweep. The row of an entry that was taken
away stays until the next full sweep as well, since a pass from the cursor
finds no deletes by absence; the access chain is right at once.

A pass with nothing to compare with reads the security of every item, and
visits the non-page tree under each page: when the cursor holds no digests
(the pass before read no security, or was a full sweep that went on from an
earlier one), and when Confluence refuses the search (a 4xx, logged at WARN).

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

The crawler finds no deletes by absence. A full pass sends a scope marker
for each space it listed in full, and the platform's ledger deletes what an
earlier pass sent under that scope and this one did not. The marker of the
connection does the same for the spaces, the groups and their members.

A deleted space takes everything in it along, and one listing of the spaces
can leave a space out for a moment. A pass of every space therefore reads a
space that has a cursor and is not listed by its id, and lists the spaces again
when it ends: when that listing holds a space older than the pass that the
pass did not send, the marker does not list `space`.

A group that the complete directory does not list and that only a permission of
an unread item names is deleted, which takes access away and never gives any;
the pass that reads the item sends it again.

Between full passes, deletes of content reach the platform through the Forge
delete and trash events, and through a CQL hit whose REST v2 read answers 404.
