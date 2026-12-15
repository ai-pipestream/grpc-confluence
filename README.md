# grpc-confluence

Licensed under Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

A gRPC version of the Confluence API. The proxy speaks Confluence Cloud
REST v2 upstream and typed gRPC downstream: clients read and write spaces,
pages, blog posts, comments, attachments, labels, and properties over one
generated contract (create, update, delete, move, and restore), pick up
**automatic updates** through cursor-based incremental `Sync` streams, and
**archive the site live** — every completed crawl can land as an Open
Knowledge Format bundle with a sibling WARC 1.1 archive, a raw protobuf
Kafka change stream, and a queryable sync ledger.

The gRPC interface was taken from the latest Confluence API spec and designed
to have all of the same features. So there's no data loss: if the API sends it,
gRPC also captures it.

Attachments are supported and linked, and `GetAttachment` can inline the
bytes (no size cap by default, redirect to the media CDN followed server-side).

An **MCP endpoint** (Streamable HTTP, official MCP Java SDK) exposes the
same surface as tools so an LLM can set up connections, configure output,
and run syncs at runtime.

Runnable client examples in Python, Go, and Java live under
[examples/](examples/).

The shared, source-neutral pieces (sync ledger and connection catalog,
output SPI with filesystem and S3 stores, the OKF / WARC writer, the
combined MCP server, Kafka Connect base classes) live in
[grpc-integration](https://github.com/ai-pipestream/grpc-integration);
see its `docs/architecture.md` for process topology. The Microsoft Graph
connector lives in
[grpc-sharepoint](https://github.com/ai-pipestream/grpc-sharepoint)
(becoming grpc-microsoft). [CONTRIBUTING.md](CONTRIBUTING.md) has the
lint bar.

## Modules

Group `ai.pipestream.confluence`, version `0.1.0-SNAPSHOT`.

| Module | Port | What it is |
|---|---|---|
| `grpc-confluence-api` | | The API proto contract. 1:1 Confluence API fully validated for gRPC. |
| `grpc-confluence-service` | 9095 | Live Confluence Cloud proxy. REST in, typed gRPC out (reads and writes), plus crawl and sync. Also serves the connector platform's `ConnectorService` (below). |
| `grpc-confluence-output` | | Confluence store keys, OKF catalog mapping, and its `OkfCatalogSource` registration. |
| `grpc-confluence-mcp` | | `confluence_*` and `connection_test` tools for the combined `grpc-mcp` server (`McpToolProvider`). `run` starts that server with these tools. |
| `grpc-confluence-connect` | | Kafka Connect source (`ConfluenceSourceConnector`) and its plugin zip. |

## Building

The core modules are Maven dependencies
(`ai.pipestream.integration:grpc-sync-api:0.1.0-SNAPSHOT` and friends).
There are two ways to get them:

1. **Sibling checkout (recommended).** Clone grpc-integration next to
   this repo. `settings.gradle.kts` sees `../grpc-integration` and
   includes it as a Gradle composite build, so the core builds from source
   and no registry access is needed:

   ```
   git clone https://github.com/ai-pipestream/grpc-integration
   git clone https://github.com/ai-pipestream/grpc-confluence
   cd grpc-confluence
   ./gradlew build
   ```

   A checkout elsewhere: `./gradlew build -PintegrationDir=/path/to/grpc-integration`.

2. **Published snapshots.** Without a checkout the snapshots resolve from
   the ai.pipestream Forgejo registry
   (`https://git.rokkon.com/api/packages/ai-pipestream/maven`, no
   credentials needed to read).

CI checks out both repositories side by side and uses option 1.

## Confluence proxy

```
CONFLUENCE_BASE_URL=https://example.atlassian.net/wiki
CONFLUENCE_EMAIL=bot@example.com
CONFLUENCE_API_TOKEN=...
CONFLUENCE_SPACES=ENG,DOCS          # optional allowlist
# optional: the site's attachment size limit; larger uploads are refused before they are sent
# CONFLUENCE_MAX_ATTACHMENT_BYTES=104857600
# optional: the request budget of each connection's client, and how many pages and blog posts a Sync walks at a time
# CONFLUENCE_MAX_IN_FLIGHT=8          # requests in flight per connection
# CONFLUENCE_REQUESTS_PER_SECOND=10   # requests started per second per connection; 0 = no rate limit
# CONFLUENCE_CRAWL_WORKERS=16         # content items walked at a time per Sync
# optional: seconds a connection read from the catalog (credentials included) is kept; 0 = read on every rpc
# CONFLUENCE_CATALOG_CACHE_SECONDS=900
# optional: seconds an action of the connector platform waits for a background task of Confluence to end
# CONFLUENCE_ACTION_TASK_WAIT_SECONDS=600
# optional: milliseconds between two reads of that task; the wait doubles from FIRST up to MAX
# CONFLUENCE_TASK_POLL_FIRST_MILLIS=500
# CONFLUENCE_TASK_POLL_MAX_MILLIS=2000
# optional: a Forge app's web trigger; the app property rpcs are served to a Forge app only
# CONFLUENCE_FORGE_APP_URL=https://...
# CONFLUENCE_FORGE_APP_SECRET=...
# optional: retries of a failed re-read of a queued change event; the wait doubles from INITIAL up to MAX_DELAY,
# and after MAX_ATTEMPTS the event is sent unresolved (RETRIES_EXHAUSTED); 0 attempts = no limit
# CONFLUENCE_CHANGE_RETRY_INITIAL_SECONDS=15
# CONFLUENCE_CHANGE_RETRY_MAX_DELAY_SECONDS=900
# CONFLUENCE_CHANGE_RETRY_MAX_ATTEMPTS=10
# optional: pages and blog posts per WatchChanges pass whose comments and attachments are listed to find deletes
# CONFLUENCE_RECONCILE_CONTAINERS=100
# optional: deletes by absence in WatchChanges (on/off), the direct reads one pass makes to confirm them, and the ids one scope tracks
# CONFLUENCE_DELETES_BY_ABSENCE=on
# CONFLUENCE_DELETE_CONFIRM_READS=200
# CONFLUENCE_REPAIR_READS=200
# CONFLUENCE_INVENTORY_IDLE_MINUTES=1440
# CONFLUENCE_RECONCILE_MAX_IDS=2000000
CONFLUENCE_GRPC_PORT=9095
# optional: the most bytes in one message of a download stream; a larger chunk_bytes is lowered to it
# CONFLUENCE_DOWNLOAD_MAX_CHUNK_BYTES=4194299
# optional raw-bytes Kafka sink
CONFLUENCE_KAFKA_BOOTSTRAP_SERVERS=localhost:9092
```

Every key of the space allowlist (`CONFLUENCE_SPACES`, or `space_keys` on a
`Sync`) has to come back from Confluence. Confluence lists the spaces it has
and can show the credentials and says nothing about the other keys, so a
`Sync` checks the answer first: when a key is missing (misspelled, keys
match exactly including case; the space is gone; or the credentials cannot
see it) the `Sync` fails with `NOT_FOUND` naming the keys and crawls
nothing, instead of crawling the rest and reporting the allowlist covered.

Every rpc on one connection goes through one client with one request budget:
at most `CONFLUENCE_MAX_IN_FLIGHT` requests in flight and
`CONFLUENCE_REQUESTS_PER_SECOND` started per second (bursts of up to one
second's worth). A 429 stops every request on the connection until its
`Retry-After` has passed. A PUT or DELETE that Confluence answers 409 to
because it still stores an earlier write of the same item ("Batch update
returned unexpected row count") is sent again up to four times, one to four
seconds apart; a 409 for a stale version is the caller's (`ABORTED`). A `Sync` walks at most `CONFLUENCE_CRAWL_WORKERS`
pages and blog posts at a time and logs, per space sweep, the requests sent,
the most in flight, the 429 answers and the total time waited. A streamed
attachment download holds an in-flight slot until the response headers
arrive, not while the body is read.

An rpc that names a catalog connection reads it, secret included, from the
catalog once per `CONFLUENCE_CATALOG_CACHE_SECONDS` (default 900): a changed
credential or output is used at most that long after the change, and rpcs on
a connection read within that time go on while the catalog is unreachable.

```
./gradlew :grpc-confluence-service:run
```

The service user needs Confluence product access and view on each space to
read; add, edit and delete on the space to write; and is an organization or
site admin only for spaces, space roles and groups.
[docs/permissions.md](docs/permissions.md) lists what each rpc needs, the plan
it needs, and which of that is proven against a real site.

RPCs: `StreamSpaces`, `GetPage`, `GetBlogPost`, `ListPages`, `ListBlogPosts`,
`GetAttachment` (`include_content`, optional `CONFLUENCE_ATTACHMENT_MAX_BYTES` cap), `ListAttachments` (stream),
`SearchContent` and `SearchUsers` (CQL, streams; below), `Sync` (stream),
`ProbeConnection`. Handlers run on virtual threads.
`ProbeConnection` reports a failed probe in-band (`ok=false` +
`error_message`); only catalog-resolution problems (unknown connection,
wrong kind, missing credentials) fail the rpc.

Point the proxy at a running sync-table (`grpc-sync-service` from
grpc-integration) to record crawl / update / delete rows (attachments
included):

```
SYNC_TABLE_TARGET=localhost:9097
SYNC_TABLE_PLAINTEXT=true
```

The resume cursor a `Sync` ends with is the time the pass began, less five
minutes of overlap (`ConfluenceCrawler.CURSOR_OVERLAP`), read before the
pass lists anything. It is not the newest modification time the pass saw:
a crawl runs for a long time, and a page edited after it was listed would
sit behind such a cursor and never be emitted. The next incremental pass
emits again whatever changed inside the overlap, so consumers must treat a
change as an upsert.

CQL search goes through REST v1, since REST v2 has no CQL search:
`SearchContent` reads `GET /rest/api/search` and `SearchUsers`
`GET /rest/api/search/user`. Both stream one message per result, and after
each page of results a `SearchPage` with the page's counts and the cursor of
the next page (`next_cursor`; hand it back as `SearchContentRequest.cursor`
to continue). The stream follows the `next` link of each answer, adding any
parameter of the first call that the link leaves out; it never sends a
`start` offset. An empty `cql`, a negative `page_size` or `max_results`, an
unset expansion, a context status the route does not take, and a
`page_size` over 25 with a rendered body (`BODY_EXPORT_VIEW`,
`BODY_STYLED_VIEW`) fail with `INVALID_ARGUMENT` naming the field before any
call. A query Confluence cannot parse fails with `INVALID_ARGUMENT` whose
description starts `cql:` and carries Confluence's message; 401 and 403 are
`PERMISSION_DENIED`, and a 429 that outlasts the client's retries is
`RESOURCE_EXHAUSTED` with `RetryInfo`.

Comments and attachments do not change the version of the page or blog
post they are on, so the newest-first walk of an incremental pass does not
see them. With `SyncRequest.cql_change_step` (always on for the passes of
`WatchChanges`), an incremental pass then searches
`type in (comment, attachment) and lastmodified >= "<cursor>"` and emits
each hit, read again through REST v2, unless its page or blog post was
crawled in full in the same pass; a hit gone by then is emitted as a delete.
CQL answers current content only, so other deletions reach the feed through
the Forge delete and trash events or a full `Sync`.
CQL takes a date to the minute in the calling user's time zone, so the
query starts at the cursor's minute in that zone (from
`GET /rest/api/user/current`; twelve hours earlier, written as UTC, when the
profile shows none), and every hit whose exact `lastModified` is before the
cursor is dropped. Such a change carries `modified_at`, and `WatchChanges`
sends one change per entity, operation and `modified_at` within one stream, so
a hit inside the overlap of two passes is sent once (a delete after an upsert
is still sent); a new stream, a resume included, starts without that memory. A label change moves no version and no
`lastmodified`, so CQL cannot see it: `WatchChanges` gets labels from the
Forge `avi:confluence:added:label` and `removed:label` events, and a removed
label is sent as a delete of its `page:<id>/label/<label id>` record. Any
refused or unreadable page of the search fails the pass; a comment or
attachment of a hit that cannot be read is an `EntityError`, and the pass
goes on.

`WatchChanges` finds deletes without the Forge app. The server keeps in
memory what each connection and space scope's streams sent and what their
passes' listings showed (spaces, pages and blog posts per space, the
whiteboards, databases, folders and Smart Links below every page, and the
comments, replies included, and attachments of each page or blog post). Once a pass has
listed everything it covers and read its principals, a known item it would
have listed and did not becomes a suspect, and a suspect that the next pass
which checks it does not list either is due. A due item is deleted only
when a direct read confirms it: `GET /spaces/{id}`, `/pages/{id}`,
`/attachments/{id}` and so on answer 404 or 403, or a status other than
`current` or `archived`. A page, blog post or tree item of a confirmed
space, and a comment or attachment of a confirmed page or blog post, go
with it without a read of their own, so one read confirms a deleted space
or a space the service user can no longer view, however large. A read that
shows the item exists clears it, so a short or empty listing deletes
nothing. A confirmed item is sent as a delete (identity only, with the
pass's source and cursor, no `modified_at`) before the pass completes. A
403 means the service user may not view the item, which a
security-trimmed index reads as deleted; the pass log counts the deletes
a 403 confirmed.

From a scope's second pass on, a listed item the memory does not know (one
the stream deleted, restored from the trash, moved into the scope, or
visible again) is read again and sent as an upsert, at most
`CONFLUENCE_REPAIR_READS` (default 200) per pass; one whose read fails or
that the budget does not reach stays unknown and is read by a later pass
(`PassCompleted.held_repair_count`). A 404 or 403 on that read means the
item is not sent. A comment or attachment counts as unknown only under a
page or blog post whose comments and attachments an earlier pass listed,
so the first listing of a page learns its comments without reading them.
Both budgets are spent on the items read longest ago first, items never
read before them, so an item whose read keeps failing cannot hold back the
others: each due item and each repair is read within a bounded number of
passes.

Nothing confirmed is dropped. A due item whose read fails (401, a lasting
429 or 5xx) or that the pass's read budget (`CONFLUENCE_DELETE_CONFIRM_READS`,
default 200) does not reach waits: it remains a suspect, the pass
completes, `PassCompleted.held_delete_count` counts it and a WARN line names
it, and the next pass that misses it reads it again. What the server
remembers outlives the stream: a stream opened again for the same
connection and spaces, after a failure or a disconnect, goes on with the
same suspects. A second stream of the same scope opened while the first is
open keeps its own memory, which ends with it. A scope no stream has used
for `CONFLUENCE_INVENTORY_IDLE_MINUTES` (default 1440, one day) is dropped
when the next stream opens, and a stream opened for it later starts from
its first pass. A process restart drops the memory as well: a stream opened after it
learns from its first pass and sends deletes from its third pass on, and
deletes made while the process was down are not sent; run a full `Sync`
to reconcile the ledger and the outputs (stream and Kafka consumers get
those deletes only from the Forge queue). When the connection's site,
account or space allowlist changes, the memory starts again from the next
pass, with a WARN line; content only the old scope covered gets no delete
here, so run a full `Sync`.

Comments and attachments are listed for the pages and blog posts the pass
crawls in full and, for the rest, in a window of at most
`CONFLUENCE_RECONCILE_CONTAINERS` (default 100) per pass, continuing in id
order where the last pass stopped. Each listing of a page or blog post
takes three list calls (the inline comments with every resolution status)
and one more for the replies of each comment and of each reply
(`GET /footer-comments/{id}/children`, `/inline-comments/{id}/children`).
With 100,000 pages, the default window and the default 15-minute
poll, a page comes round every 1,000 passes, about 10 days, so a comment or
attachment deleted from an unchanged page is sent as a delete after about
10 to 20 days; raise the window to shorten that. A tree listing or tree
item read that answers 404 keeps the pass from checking tree items, logged
at WARN with the count. A live doc is not deleted by absence: the v2 page
listing does not document whether it lists live docs. The v2 document gives no default for the `status` of
`GET /spaces` either; if it leaves archived spaces out, their content is
read every other pass and found to exist, which the order of reads keeps
from delaying any real delete by more than a few passes.

The memory is about 200 to 250 bytes of heap per tracked id (an estimate):
1,000,000 pages, comments and attachments take about 250 MB. When a scope
would track more than `CONFLUENCE_RECONCILE_MAX_IDS` (default 2,000,000),
deletes by absence turn off for it: its memory is dropped, every later
pass logs an ERROR naming the setting, `PassCompleted.absence_deletes_off`
is true, and the stream goes on with Forge events and upserts. Raise the
limit and restart, or set `CONFLUENCE_DELETES_BY_ABSENCE=off` to run
without them, and run a full `Sync` to reconcile the ledger and outputs. A
plain `Sync` and the Kafka Connect source (direct and `grpc.target` mode)
keep nothing between passes, so they find no deletes by absence; their
incremental passes have the related CQL step gaps of issues #11 and #12.

With the Kafka sink on, every change and snapshot of a pass has to reach
its topic. The producer retries on its own (`delivery.timeout.ms`); a record
it gives up on ends the `Sync` with an error whose description starts
`kafka delivery failed for <n> records of this pass` and names the first
key and topic: `UNAVAILABLE` when the failure is one Kafka calls retriable
(the broker could not be reached or timed out; run the `Sync` again),
`INTERNAL` for a refusal such as a record that is too large. The pass stops
at the next change after the failure is known, and before its end it waits
for every outstanding record. No resume cursor is handed out, because the
next pass would start after the changes that were lost.

A ledger write that fails ends the `Sync` with an error whose description
starts `sync-table <rpc> failed for <row>`: `UNAVAILABLE` when the ledger
could not be reached in time (run the `Sync` again), `INTERNAL` for any
other refusal. No resume cursor is handed out, and a full crawl does not
reconcile, because reconciling by run id after a dropped upsert would mark
a page that still exists as deleted.

The whiteboards, databases, folders and Smart Links below a page, and a
database's fields and entries, are read through the tree and database
routes. A 404 on the first read of such a route means there is nothing to
read there (the tenant does not serve the route, or the item is not visible
to the credentials), and the crawl goes on. Any other refusal (401, 403,
400, or a failure partway through a list) ends the `Sync` with that status
and a description that names the read, for example
`Confluence 403 reading direct children at /api/v2/pages/200/direct-children`.
No resume cursor is handed out and nothing is reconciled, because a pass
that ended OK without a subtree would be taken for the whole space.

Only a 2xx answer is an answer. The client does not follow a redirect on an
API route (the credential must not travel to another origin), so a 3xx
fails the call with `FAILED_PRECONDITION` and a description naming the
status and the `Location` it pointed to: the connection's base URL is
`http://`, or names a site that has moved. A list route that answers 2xx
with no `results` array (an empty body, a 204, an error object sent with a
success status) fails with `INTERNAL` naming the route. Neither is read as
an empty last page, so a `Sync` cannot end OK and a probe cannot report a
healthy connection on the strength of one.

Completed `Sync` runs can also write an [Open Knowledge Format](https://github.com/GoogleCloudPlatform/knowledge-catalog/blob/main/okf/SPEC.md)
v0.2 bundle (directory + zip) and a **sibling** WARC 1.1 file. WARC is a
per-URI archive (ISO 28500): one `resource` record per live `web_url`, a
`conversion` record for the OKF markdown, and an HTML collection page whose
links are those same URIs. The zip is **not** stored inside the WARC.

A `resource` record exists only for bytes read from Confluence. `Sync`
emits attachment metadata without the binary, and with `include_bodies`
off it emits pages, blog posts and comments without their bodies. Those
entities keep their OKF markdown, marked `capture: not_fetched` in its
frontmatter, and their link on the collection page, and they get no
`resource` record: nothing is written in place of content that was not
fetched.

```
OUTPUT_DIR=/data/okf/confluence-run
# OUTPUT_STORE=filesystem             # default; set s3 when grpc-output-s3 is loaded
# OUTPUT_FORMATS=okf                  # also: protobuf,json
# OUTPUT_PREFIX=run-2026-08-23
# OUTPUT_S3_BUCKET=knowledge
# OUTPUT_S3_PREFIX=confluence
# OUTPUT_S3_REGION=us-east-1
# without OUTPUT_DIR / OUTPUT_S3_BUCKET, OKF_DIR writes the OKF tree, zip and
# WARC through OkfChangeSink; OKF_ZIP / OKF_WARC move the zip and WARC:
# OKF_ZIP=/data/okf/confluence-run.zip
# OKF_WARC=/data/okf/confluence-run.warc.gz
```

The stores and formats come from the grpc-integration output SPI.
`OutputStores.load().has("s3")` is true only when the S3 jar is on the
classpath. Filesystem is the default store. S3 object keys follow the
Confluence hierarchy (`{space}/pages/{id}.md`,
`pages/{pageId}/comments/{id}.pb`, ...). OKF trees land under `{prefix}/okf/`
with `bundle.zip` and `bundle.warc.gz` beside them. Protobuf is the same
binary Kafka Connect already publishes; JSON is a file export, not the
gRPC wire.

The bundle is written when a `Sync` pass completes, whatever kind of pass it
was. A full crawl of everything the connection covers replaces that
connection's part of the bundle with exactly what the crawl emitted. An
incremental `Sync` (`since_cursor` set), or a `Sync` of requested
`space_keys`, cannot show that anything it did not emit is gone, so it merges
its changes into the bundle of the last full crawl and rewrites the tree, zip
and WARC. The process keeps that bundle in memory only for the output set
through `OUTPUT_DIR` or `OKF_DIR`. When there is no full crawl to merge into
(the process restarted, or the output comes from the catalog, which is opened
for one `Sync` at a time), the pass writes its own changes as an increment
and leaves the full bundle alone: under `{prefix}/increments/{run-id}/` in an
output store, or beside the `OKF_DIR` / `OKF_ZIP` / `OKF_WARC` paths with
`-increments-{run-id}` added to each name. The run id of an incremental pass
is the cursor it resumed from, with characters a file name cannot carry
replaced by `_`; when the process-wide output serves several connections the
connection id comes before it. A pass that emitted nothing writes nothing.
Per-record formats (`protobuf`, `json`) are written as each change arrives,
in every kind of pass.

Output can also be set at runtime through MCP (`app_set_output` or
`connection_set_output`) without restarting the process.

A `Sync` runs without an output only when none is configured. When the
connection or the process has one and it cannot be used, the `Sync` fails
before it streams anything: `FAILED_PRECONDITION` when the store is not
loaded or cannot be opened (the text names the store or the path),
`UNAVAILABLE` when the catalog could not be reached to read the process
output (run the `Sync` again), `INTERNAL` when the catalog refused that
read.

## Connector platform

The process also serves `ai.pipestream.integration.v1.ConnectorService`, the
contract of the connector platform in
[grpc-integration](https://github.com/ai-pipestream/grpc-integration)
(`grpc-integration-api`). It needs no setting of its own: every call carries
a `ConnectionContext` with the site's `ConnectorSettings` and
`ConnectorSecrets` (`connector.proto`), which the platform's catalog keeps.

| Call | State |
|---|---|
| `Describe` | One kind for each variant of `ConfluenceEntity`, with its role, its payload type and the proto files of every type. The platform's catalog registers it (`RegisterConnector` with this process as the endpoint). |
| `Probe` | Reads the caller and the first spaces. A site that refuses the credentials or cannot be reached is `ok = false`, not a failed call. |
| `Discover` | Streams spaces as entities; `DiscoverOptions` has every filter of `StreamSpaces`. Without options a space is the envelope a pass sends for it; the plain description format or `include_icon` marks it partial. |
| `Extract` | One pass of the crawler behind `Sync`, sent as the platform's entities, scope markers and pass marker. See below. |
| `Fetch` | One entity by id, read the way a pass reads it, then the bytes of an attachment when asked for. See below. |
| `Write` | Creates, changes and deletes pages, blog posts, comments and attachments, and creates and deletes whiteboards, databases, folders and Smart Links, through the calls `ConfluenceService` makes. See below. |
| `WatchChanges` | Passes of `Extract` on a timer and, when the connection names the Forge app's event queue, the changes its events stand for, removed from the queue once the caller acknowledges their frames. See below. |
| `InvokeAction` | Runs one of the connector's custom actions: each rpc of `ConfluenceService` that reads and that no call above stands for, and 90 of the rpcs that change Confluence, which send a write receipt for what they wrote. See below. |

A failed call ends with the status the connector's own service would answer,
with the contract's `google.rpc.ErrorInfo` reason where it names one:
credentials Confluence rejects (401) are `UNAUTHENTICATED` with
`UPSTREAM_UNAUTHENTICATED`, a throttled request (429) is `RESOURCE_EXHAUSTED`
with `RATE_LIMITED` and the wait Confluence named as `RetryInfo`, content
above a caller's `max_bytes` is `FAILED_PRECONDITION` with
`CONTENT_TOO_LARGE`, a revision other than the current one is
`FAILED_PRECONDITION` with `CONTENT_UNAVAILABLE`.

### Revisions

The connector sets `Entity.revision_id` on every envelope it sends, from
`Extract`, `Fetch`, `Discover` and in a write receipt: the SHA-256, in
lowercase hex, of the envelope's deterministic bytes without the revision
fields, `fingerprint`, `observed_at`, `access`, `attributes`, `partial` and
the content reference. The same state of an entity has the same revision
on every path, so the revision of a `WriteReceipt` is the one the next pass
sends, and `expected_revision_id` is the revision a caller last saw. A
partial envelope (`metadata_only`, another body format) has another
revision than the full envelope of the same state.

### Extract

- Spaces: the space refs in `ExtractRequest.scope` and the keys in
  `ExtractOptions.space_keys`; with neither, the connection's `space_keys`,
  or every space the credentials see. A space Confluence does not return is
  `NOT_FOUND` before anything is sent.
- Cursors: a space with a cursor in `since` (its own, or the one with no
  scope) is read from it like `Sync` with `since`; a space with none is
  swept in full. The pass marker carries one cursor for each space.
  Cursors are times and do not expire, so `on_expired_cursor` changes
  nothing.
- Kinds: `space`, `page`, `blog_post`, `comment`, `attachment`, `label`,
  `whiteboard`, `database`, `folder`, `smart_link`, `content_property`,
  `space_property`, `database_entry`, `database_field_definition`, the
  access controls (`content_permission`, `restriction_state`,
  `access_chain`, `space_access`, `space_permission_assignment`,
  `space_role_assignment`) and `user`, `group`, `group_member`. These
  declare `ACTION_EXTRACT` in `Describe`; any other kind in `kinds` is
  `INVALID_ARGUMENT`.
- Entity: the native id is the record's `entity_id` in `Sync`, except that
  a property's id follows what it is a property of
  (`page:<id>/property/<id>`, `blogpost:<id>/property/<id>`,
  `space:<id>/property/<id>`), as a label's does
  (`page:<id>/label/<id>`): Confluence reads a property through its
  owner alone. The payload
  is the record's own message, the scope is the space, `parents` names what
  the record hangs on (parent content, the page of a comment, the database
  of an entry, the space otherwise). An attachment carries `Content` with its download URL as
  the reference; bytes are never sent.
- `include_security`: the access controls are sent and every content entity
  gets `Entity.access`: the `access_chain` of the page, blog post,
  whiteboard, database or folder it is or hangs on, and the `space_access`
  of its space. A Smart Link and what hangs on custom content are
  `UNAVAILABLE`. Without it no permission, restriction or ancestor route is
  read.
- Scope markers: a full sweep of a space lists in full `page`, `blog_post`,
  `comment` (every comment, replies included, inline ones with every
  resolution status), `attachment`, `label`, `content_property` and
  `space_property`; the tree
  kinds when every tree route answered; the database records when every
  database route answered too; the access controls when security was read,
  nothing was refused and the tree is whole. A pass from a cursor lists no
  content kind in full.
- `EntityError`: a page or blog post the walk cannot read (an answer of
  Confluence other than 401 and 429, or a response the connector cannot
  read, on any route of the item), or a comment or attachment of the CQL
  change step, is sent as an `EntityError` with the item's ref and the
  mapped status, and the pass goes on. Its space then lists in full only
  `page`, `blog_post` and `space_property`, since what hangs on the item
  may be missing. After a full sweep the space's cursor is empty, so the
  next pass sweeps it in full again; after a pass from a cursor the pass
  sends no cursor for the space, so the next pass reads from the cursor it
  had. `PassCompleted.errors` counts the errors sent. A 401 or 429, and a failed listing
  of the space's pages or blog posts, fail the pass. The connection-level marker lists `space` unless
  the request named spaces.
- `metadata_only` leaves page, blog post and comment bodies out and marks
  every entity partial. `ExtractOptions.body_format` other than the
  connection's marks the entities with a body partial.
- Not there yet: `user`, `group` and `group_member` are never listed in
  full, so the platform does not delete those by absence. A failed read of
  a space, a principal or a listing fails the pass; only a page or blog
  post is an `EntityError`.

### Fetch

- Kinds: `space`, `page`, `blog_post`, `comment`, `attachment`,
  `whiteboard`, `database`, `folder`, `smart_link`, `label`,
  `content_property`, `space_property` and the access controls
  (`content_permission`, `restriction_state`, `access_chain`,
  `space_access`, `space_permission_assignment`,
  `space_role_assignment`) and the principals `user`, `group` and
  `group_member`, which declare
  `ACTION_FETCH` in `Describe`. Any other kind is `INVALID_ARGUMENT`:
  database records are read by a
  pass. A user is read by account id, a group by its id, and a member of a
  group through its group (`group:<group id>/member/<account id>`). An
  access control entity is read through the page, blog post,
  whiteboard, database, folder or space its native id starts with, with
  the security routes of that owner, whether or not the fetch asks for
  security. A label and a content property are read through the page or blog
  post their native id names, a space property through its space; a native
  id that names no owner, or an owner of another kind, is
  `INVALID_ARGUMENT`.
- Entity: the envelope a pass sends for the same state of the site, so the
  platform's fingerprint of it is the same and its ledger takes it as a
  replay. A comment is read as a footer comment and, when Confluence does
  not know it as one, as an inline comment. An entity Confluence does not
  serve is `NOT_FOUND`.
- `include_security`: `Entity.access` as in a pass; the permission,
  restriction and ancestor routes of the entity itself are read to tell
  whether its access is complete. Without it none of them is read.
- `include_content`: the bytes of an attachment follow its envelope in
  chunks, and the last frame carries their count and SHA-256. Other kinds
  have no bytes. `max_bytes` is checked against the attachment's declared
  size before the envelope is sent, against the download's declared length
  and against the bytes read.
- `FetchOptions.body_format` other than the connection's marks a page, blog
  post or comment partial.
- `revision_id`: the entity's current revision is served; any other is
  `FAILED_PRECONDITION` with `CONTENT_UNAVAILABLE`. No kind declares
  `supports_revision_fetch`: a revision names no upstream version. A past
  version is read with `GetVersion` of `ConfluenceService`.

### Write

- Kinds: `page`, `blog_post`, `comment`, `attachment`, `content_property`,
  `space_property` and `space` are created, changed and deleted;
  `whiteboard`, `database`, `folder`, `smart_link`, `label`, `group` and
  `group_member` are created and deleted, and an UPDATE of one is
  `WRITE_UNSUPPORTED`. These declare `ACTION_WRITE` in `Describe`. Any
  other kind (users and the access control kinds) is `FAILED_PRECONDITION`
  with `WRITE_UNSUPPORTED`; the custom actions and `ConfluenceService`
  write those.
- Patches: the request messages of `ConfluenceService`, named by
  `KindCapabilities.create_type` and `write_type`.

  | Kind | CREATE | UPDATE |
  |---|---|---|
  | `page` | `CreatePageRequest` | `UpdatePageRequest` |
  | `blog_post` | `CreateBlogPostRequest` | `UpdateBlogPostRequest` |
  | `comment` | `CommentCreate` (footer or inline) | `CommentUpdate` |
  | `attachment` | `UploadAttachmentHeader`, with content | `AttachmentUpdate`: `upload` with content for new bytes, `properties` for the title, media type and comment |
  | `whiteboard`, `database`, `folder`, `smart_link` | `Create…Request` of the kind | none |
  | `label` | `AddLabelsRequest` with one label | none |
  | `content_property` | `CreateContentPropertyRequest` | `UpdateContentPropertyRequest` |
  | `space_property` | `CreateSpacePropertyRequest` | `UpdateSpacePropertyRequest` |
  | `space` | `CreateSpaceRequest` | `UpdateSpaceRequest` |
  | `group` | `CreateGroupRequest` | none |
  | `group_member` | `AddGroupMemberRequest` | none |

  In a patch `connection_id` stays empty, and a field that names the target
  or the parent is empty or the same id. A CREATE names its kind by its
  patch type alone.
- CREATE: `parent` is the space or the content item the entity goes under:
  a space or a page, whiteboard, database, folder or Smart Link for a page
  and the tree kinds, the space for a blog post, a page or blog post for an
  attachment, a page, blog post, comment (a reply), attachment or custom
  content item for a comment, a page or blog post for a label or a content
  property, the space for a space property, the group for a group member.
  A space or a group is created under nothing: `parent` and
  `parent_write_id` stay unset. `parent_write_id` names an earlier CREATE
  of the same stream instead of `parent`.
- Native ids: a label is `<owner>/label/<id>`, a property
  `<owner>/property/<id>`, with the owner as `page:<id>`, `blogpost:<id>`
  or `space:<id>`; a group member is `group:<group id>/member/<account id>`.
- UPDATE: the entity is read first. A title, status or body the patch
  leaves unset keeps its stored value, and the version number is the next
  one; the same for the key and value of a property. A space is changed
  by its key, which the patch leaves empty or names the same. A patch that
  asks for what is stored makes no call and is acknowledged with
  `unchanged`; a space's description, once set in the patch, is always
  sent.
- DELETE: `DELETE_MODE_RECYCLE` (and no mode) moves a page, blog post or
  attachment to the trash, and `DELETE_MODE_PERMANENT` moves it there and
  purges it; a draft takes `PERMANENT` only. A comment takes `PERMANENT`
  only. A whiteboard, database, folder or Smart Link takes `RECYCLE` only.
  A label, property, space, group or group member takes `PERMANENT` only:
  a label is removed by its name, a space is deleted in a background task
  of Confluence that the write waits for (up to
  `CONFLUENCE_ACTION_TASK_WAIT_SECONDS`; past it `DEADLINE_EXCEEDED`, a
  task that ended with errors `ABORTED`). The receipt names the deleted
  entity alone: what the space held and the members of a deleted group
  get none. A mode the kind does not have is `WRITE_UNSUPPORTED`.
- `expected_revision_id` other than the entity's revision is
  `FAILED_PRECONDITION` with `WRITE_CONFLICT`, before any call that writes.
  Confluence's own version conflict (409) is `WRITE_CONFLICT` too.
- Receipt: the entity is read again after the write, and the receipt
  carries the revision of that read, the entity's ref and its web URL. When
  Confluence does not serve it after three further tries, the write is
  acknowledged with a warning and no revision. A title or storage body
  Confluence stored differently from the patch, and every wiki body, is a
  `WriteNote` of kind `NORMALIZED`.
- Content: the chunks of an attachment are sent on to Confluence as they
  arrive. `total_bytes` and `sha256` of the end frame, and the declared
  size, are checked before Confluence stores the upload; a mismatch is
  `INVALID_ARGUMENT` and nothing is stored. An attachment above the site's
  limit is `FAILED_PRECONDITION` with `CONTENT_TOO_LARGE`.
- `dry_run` reads and checks what the write would, and writes nothing.
- `idempotency_key`: a second write with the key of a write that was
  acknowledged on the same connection is answered with the first receipt
  and `replayed`; the same key with another write is `INVALID_ARGUMENT`.
  The process keeps the last 10,000 keys in memory; a restart forgets them.
- `depends_on` and `parent_write_id` name writes sent earlier on the same
  stream; a write whose dependency failed is `WRITE_DEPENDENCY_FAILED`.
  Up to 8 writes of a stream run at a time; a header that would open a
  ninth upload while 8 are open is `RESOURCE_EXHAUSTED`.
- Errors: what Confluence rejects as invalid (400) is `INVALID_ARGUMENT`
  with `WRITE_INVALID_PATCH`, a target or parent it does not serve is
  `NOT_FOUND` with `WRITE_TARGET_MISSING`. A frame that breaks the stream's
  rules (no or a repeated `write_id`, a chunk for a write that takes none)
  fails the call with `INVALID_ARGUMENT`.
- Not there yet: `source_of_record` is `WRITE_UNSUPPORTED`; a fit policy
  other than the strict default is not applied, which the receipt says in a
  warning; no `WriteProgress` is sent; bodies in the Atlassian document
  format are not compared for write notes; spaces, custom content,
  properties, labels, app properties, tasks, access controls, groups, roles
  and memberships are written through `ConfluenceService` only.

### WatchChanges

- Connection: `ConnectorSettings.forge_queue_url` and
  `ConnectorSecrets.forge_queue_secret` name the `event-queue` web trigger
  of the Forge app (`grpc-confluence-forge`) installed on the site. The URL
  is `https` (plain `http` to the local host only), and a URL without a
  secret is `INVALID_ARGUMENT`. A connection with no queue is watched by
  passes alone. One queue feeds one stream at a time.
- `WatchOptions`: `space_keys` and `body_format` as in `ExtractOptions`,
  and `event_interval`, how often the queue is read (15 s when unset).
  `scope`, `kinds`, `metadata_only` and `include_security` of the open
  frame mean what they mean for `Extract`. A frame the connector cannot run
  is refused when the stream opens, also with `skip_initial_pass`.
- Passes: each pass is an `Extract` pass, with the CQL step. The first pass
  sweeps in full when `since` has no cursor, and reads from the cursors
  otherwise; the next pass starts `poll_interval` after the last one ended
  (15 minutes when unset) from the cursors of the last. A pass sweeps in
  full when `full_pass_interval` has passed since the last full pass
  (`last_full_pass_at` counts for the first). `PassCompleted.pass` numbers
  the passes of the stream, and `detail` is a `WatchPassDetail`: what
  started the pass and how many queued events waited for it.
- Events: between passes the queue is read every `event_interval`. An event
  is read again from Confluence and sent as the entities a pass sends for
  that object, with the same revisions, as changes with
  `CHANGE_SOURCE_EVENT`, the queue key as `cursor` and the
  `ConfluenceEvent` as `cause`. A delete, and an object that is gone when
  it is read, is a delete change. An event followed in the same batch by
  one of the same type about the same object is not read on its own. An
  event that names nothing to read again is passed on as a `SourceEvent`
  with no status. An event of a space the watch does not cover sends
  nothing and is removed from the queue.
- Acknowledgements: the caller sends `WatchAck.through_sequence`. An event
  is removed from the Forge queue once the last frame it produced is
  covered by an ack, and not before; while it waits it is not sent again
  on the same stream. An event whose stream ended first comes again on the
  next stream, numbered from 1.
- Failed reads: a read Confluence refuses for good (a 4xx other than 401,
  408 and 429, or an answer that cannot be mapped) sends the event as a
  `SourceEvent` with the status in `unresolved`. A read that may pass (401,
  408, 429, 5xx, a network failure) keeps the event and every later one in
  the queue and is tried again with the waits of
  `CONFLUENCE_CHANGE_RETRY_*`; after the last attempt the event is sent as
  a `SourceEvent` with its status, so one event cannot hold the queue for
  ever.
- A caller that half-closes the stream ends it with `OK`. An ack before
  open or of a sequence not sent, and a second open, fail the call with
  `INVALID_ARGUMENT`.
- Not there yet: a pass from cursors sends no delete, so a delete Forge
  sent no event for reaches the platform with the next full pass
  (`full_pass_interval`), where `ConfluenceChangeService` finds it by
  absence between passes; the failed reads of an event are counted for one
  stream, and a new stream starts the count again; at most 100 events wait
  for their ack at a time, and the queue is not read further until an ack
  arrives; a pass sends an `EntityError` for a page or blog post it cannot
  read, as Extract does, and any other failure ends the stream.

### InvokeAction

- Actions: `Describe` declares one custom action for each rpc of
  `ConfluenceService` that reads Confluence, 106 of them, and for 90 of the
  97 rpcs that change it (`mutating` is true for those; the list is below).
  The id is the rpc's name in snake case (`GetPage` is `get_page`), and
  `request_type` and `response_type` are the rpc's own messages. A rpc that
  reads becomes an action with no further code when it is added to
  `ConfluenceService`; one that changes Confluence becomes an action when
  `ConfluenceActions` names what it writes.
- A call packs the rpc's request message into `request` and gets each
  response of the rpc as one `result` frame, packed the same way: one frame
  for a unary rpc, one for each message of a streaming one
  (`download_attachment` sends the chunks). The action runs the handler of
  the rpc for the site of the call's connection, so page sizes, limits and
  retries are those of that connection.
- No action: `Sync` (`Extract`), `ProbeConnection` (`Probe`),
  `UploadAttachment` and `Mutate` (`Write`).
- Refused with `INVALID_ARGUMENT`: a `request` of another type than the
  action declares or one that cannot be read, a `target` (the request
  names what it reads or writes), and a `connection_id` inside the packed request
  (the call's connection names the site). An id that is not declared is
  `UNIMPLEMENTED` with `ACTION_UNSUPPORTED`. A call Confluence refuses ends
  with the status the rpc ends with, except that a 401 is `UNAUTHENTICATED`
  with `UPSTREAM_UNAUTHENTICATED` where the rpc answers
  `PERMISSION_DENIED`, and a 429 carries `RATE_LIMITED`.
- App properties: Confluence serves them to an app only.
  `list_app_properties`, `get_app_property`, `set_app_property` and
  `delete_app_property` go through the `app-api` web
  trigger of the Forge app the connection names in
  `ConnectorSettings.forge_app_url` and `ConnectorSecrets.forge_app_secret`
  (`https`, plain `http` to the local host only; a URL without a secret is
  `INVALID_ARGUMENT`). For a connection that names no app they are
  `FAILED_PRECONDITION` and Confluence is not called. The app of
  `CONFLUENCE_FORGE_APP_URL` is `ConfluenceService`'s alone: a connection
  never uses it.
- Actions that change Confluence send the rpc's answer as the `result`
  frame and then one `receipt` for each entity the rpc wrote. A receipt
  names the entity and, for one that still exists, the `revision_id` the
  next pass and `Fetch` send for it, read from Confluence after the rpc
  answered (three more reads within a few seconds when the entity is not
  served yet; then a receipt with a warning and no revision). The receipt
  of a delete has no revision. A rpc that fails sends no frame. No `change`
  frame is sent.
- With a receipt, 61 actions: the creates of a page, a blog post, a footer
  and an inline comment, a database, a folder, a whiteboard, a Smart Link
  and a space; `copy_page` and `publish_blueprint_draft` (the page made);
  `update_page`, `update_page_title`, `move_page`, `redact_page`,
  `update_blog_post`, `redact_blog_post`, `update_footer_comment`,
  `update_inline_comment`, `update_attachment_properties` and
  `update_space`; and the deletes of a page, a blog post, a footer and an
  inline comment, a database, a folder, a whiteboard, a Smart Link and an
  attachment. `create_inline_comment` on a selection sends a second
  receipt, for the page or blog post it marks: Confluence changes that
  entity too. `set_content_state`, `remove_content_state`,
  `restore_content_version` and `delete_content_version` (the delete of an
  old version gives the item another version number) name a content item
  by id alone: the action
  asks Confluence for the item's kind before it runs the rpc, and is
  `NOT_FOUND` for an id Confluence does not know and `FAILED_PRECONDITION`
  for a kind `Fetch` does not read by id (custom content). `add_labels`
  sends the receipt of each label the request named, `remove_label` the
  receipt of the label it removed (its id is read by name before the rpc;
  a name the item does not carry runs the rpc and sends no receipt), and
  the creates, updates and deletes of a content property and of a space
  property the receipt of the property. A pass reads the labels and
  properties of pages and blog posts only, so a label or content property
  action that names an item of another kind is `FAILED_PRECONDITION`
  and Confluence is not written. What `copy_page`
  copies along with the page (attachments, labels, properties) has no
  receipt. `update_task` sends the receipt of the page or blog post the
  task is on: a task is a mark in that body, and no pass sends the task
  itself.
- Groups: `create_group` sends the receipt of the group,
  `add_group_member` the receipt of the `group_member` entity and
  `remove_group_member` its receipt with no revision. `delete_group` reads
  the members of the group before the rpc and sends, with no revision, the
  receipt of the group and of each member it had; a group Confluence does
  not know is `NOT_FOUND` and nothing is deleted. Confluence can serve a
  member late: the receipt of `add_group_member` then has a warning and
  no revision.
- Background tasks: `copy_page_hierarchy`, `archive_pages`,
  `delete_page_tree` and `delete_space` start a task of Confluence and
  answer its id. The action waits for the task to end (it reads the task
  after 0.5 s, 1 s and then every 2 s, for at most
  `CONFLUENCE_ACTION_TASK_WAIT_SECONDS`, default 600) and then sends the
  result and the receipts. Before the rpc it reads the pages the request
  names and lists everything under them. `delete_page_tree` sends, with no
  revision, the receipt of the page and of each item under it that is
  gone, and the receipt of an item that is still there under another
  parent. `archive_pages` sends the receipt of each page it names and of
  each item under one that is gone or has another parent or status.
  `copy_page_hierarchy` sends the receipt of each item under the
  destination that was not there before (when the task names more pages
  than the tree lists, the tree is read again for up to 30 s).
  `delete_space` sends the receipt of the space with no revision; what
  the space held has no receipt. A page or a space key Confluence does not
  know is `NOT_FOUND` and nothing is written. A task that has not ended in
  time ends the action with `DEADLINE_EXCEEDED` and no frame (the task
  goes on in Confluence), one that ended with errors with `ABORTED`; the
  next pass reads what either wrote. A change someone else makes under
  the same pages while the task runs is named as the action's.
  `delete_page_tree` moves its pages to the trash: `Fetch` reads a page
  in the trash with the status `TRASHED`, and no pass sends it.
- Deletes of an item that has items under it: Confluence moves the item
  right under a deleted page up to the page above it, and that item gets
  another revision. `delete_page` (not of a draft, and not the purge of a
  page in the trash), `delete_folder`, `delete_whiteboard`,
  `delete_database` and `delete_smart_link` list what is under the item
  before the rpc and read after it each item that was right under it:
  one that is under another parent or has another status gets a receipt
  with its revision, one that is gone a receipt with no revision, and
  what was under a gone item is read the same way. What is under an item
  that stays is not read. An item Confluence still serves under the
  deleted one is read again after 0.3 s, 1 s and 2 s, once for the
  action. What hangs on a deleted item (comments, attachments, labels,
  properties, access control) goes with it and has no receipt.
- Access control: `add_content_permissions`, `set_content_permissions`,
  `delete_content_permissions`, `set_restriction_state`,
  `add_space_permission`, `remove_space_permission`,
  `set_space_custom_content_permissions` and `set_space_role_assignments`
  rewrite the access control of the item or space the request names. The
  action reads the access control entities of that owner before the rpc
  and after it, and sends the receipt of each one that is new or has
  another revision and, with no revision, of each one that is gone: the
  `content_permission` entries, the `restriction_state` and the
  `access_chain` of an item, or the assignments and the `space_access` of
  a space. A write that changes none sends its result alone. An item that
  is not a page, blog post, whiteboard, database or folder is
  `FAILED_PRECONDITION` and Confluence is not written; a space key
  Confluence does not know is `NOT_FOUND`. The `access_chain` of what
  hangs under the item changes with it and has no receipt.
- Bulk transitions: `bulk_assign_space_roles` and
  `bulk_remove_space_access` start a task of Confluence that rewrites the
  access control of the spaces the request selects. Before the rpc the
  action lists the spaces of the connection (those of its allowlist, or
  every space Confluence shows it), keeps the ones the selection names
  (all, all but personal, personal, the named ones, all but the named
  ones) and reads the access control entities of each. It waits for the
  task (read after 0.5 s, 1 s and then every 2 s, for at most
  `CONFLUENCE_ACTION_TASK_WAIT_SECONDS`), reads those spaces again and
  sends the result and then the receipts, as the access control actions
  do. A selection of every space costs two reads of the access control
  of every space of the connection. A space the request selects that the
  connection does not cover has no receipt. A task that failed ends the
  action with `ABORTED`, one that has not ended in time with
  `DEADLINE_EXCEEDED`, both with no frame.
- With a result and no receipt, 29 actions that write nothing an entity of
  the connector carries: `add_watcher`, `remove_watcher`, the creates,
  updates and deletes of a content template and of a user property,
  `set_audit_retention_period`, `create_audit_record`,
  `select_look_and_feel`, `update_custom_look_and_feel`,
  `reset_custom_look_and_feel`, `set_space_theme`, `reset_space_theme`,
  `update_space_settings`, `create_relation`, `delete_relation`,
  `add_space_labels`, `remove_space_label` (a pass reads no label of a
  space), `set_app_property` and `delete_app_property` (no pass reads an
  app property), the create, update and delete of custom content (no pass
  reads custom content), and `create_space_role`, `update_space_role` and
  `delete_space_role` (no pass sends a role; the last two answer the id of
  a task that writes after the rpc answered, and the permissions of the
  spaces that use the role change with no receipt), and
  `generate_space_permission_transition_combinations` (it answers the id
  of a task that refreshes the combinations
  `list_space_permission_transition_combinations` lists; the action does
  not wait for it).
- `idempotency_key` of an action that changes Confluence: a second call of
  the same connection with the same key and the same request runs nothing
  and answers the frames of the first, its receipt with `replayed` set;
  another action or request under the key is `INVALID_ARGUMENT`. A call
  that failed keeps no key. The keys are held in memory, 10,000 of them,
  and are lost at a restart. An action that reads does not read the key.
- Not there yet: 7 rpcs that change Confluence are not declared, so they
  run through `ConfluenceService` alone: the four writes of classification
  levels.
  `invite_by_email` can add users to the site, and `enable_admin_key` and
  `disable_admin_key` change what the account of the connection may read:
  whether a connection may do either is the owner's call.
  `kinds` of every action is empty, so no action is offered on an entity.
  `description` names the rpc only: the comments of the proto file are not
  in the descriptors the process holds.

## Multiple connections

The grpc-integration sync-table process hosts `ConnectionService` on the
same port as `SyncTableService` (`:9097`). That gRPC service is the catalog: create,
get, list, update, delete, record-probe, plus process settings. Confluence,
MCP, and a future UI call the generated stub. They never open the SQLite file.

```
SYNC_TABLE_JDBC_URL=jdbc:sqlite:/data/sync-table.db
# or SYNC_TABLE_DB=/data/sync-table.db
```

`connection_id` on Confluence `StreamSpaces` / `Sync` / `ProbeConnection`
selects the catalog row. Ledger `asset_id` is
`{source}:{connection_id}:{kind}:{native_id}`. Env credentials still work
as connection `default`.

## Kafka Connect

`./gradlew :grpc-confluence-connect:connectPluginZip` builds
`grpc-confluence-connect/build/distributions/grpc-confluence-connect-0.1.0-SNAPSHOT-plugin.zip`.
Drop it on a Connect worker `plugin.path`.

The source emits raw `ConfluenceChange` protobuf bytes. Prefer
`grpc.target` so the worker talks to the already-running proxy (one
credential surface). Direct mode uses the in-process crawler and the same
credential keys as the proxy.

```json
{
  "name": "confluence-source",
  "config": {
    "connector.class": "ai.pipestream.connect.ConfluenceSourceConnector",
    "topic": "confluence.changes",
    "grpc.target": "localhost:9095",
    "grpc.plaintext": "true",
    "include.bodies": "false"
  }
}
```

## MCP (Streamable HTTP)

There is one combined MCP server, `grpc-mcp` in grpc-integration.
`grpc-confluence-mcp` registers `ConfluenceMcpToolProvider`
(`META-INF/services/ai.pipestream.mcp.McpToolProvider`); with its jar on
the server's classpath the endpoint adds:

```
confluence_list_spaces / confluence_get_page / confluence_list_attachments
confluence_search      # ConfluenceService.SearchContent (CQL)
confluence_search_users # ConfluenceService.SearchUsers (CQL)
confluence_sync
connection_test        # ConfluenceService.ProbeConnection
```

next to the core `app_*`, `connection_*`, and `sync_table_*` tools. To run
that server with the Confluence tools from this repo:

```
MCP_PORT=8090
CONFLUENCE_GRPC_TARGET=localhost:9095
SYNC_TABLE_TARGET=localhost:9097
./gradlew :grpc-confluence-mcp:run
```

For the Docker image from grpc-integration, put the
`grpc-confluence-mcp` and `grpc-confluence-api` jars in `/opt/mcp/ext`.
Add the Microsoft tool jars too for one endpoint over both sources.

The image's `lib/` (grpc-mcp's own runtime) comes first on the classpath,
and protobuf generated classes fail to load on an older protobuf-java.
The jars of this build need an image built from grpc-integration with
protobuf-java 4.36.2 or later, grpc 1.86.0 or later and mcp-core 2.2.0 or
later: `main` from grpc-integration PR #9 on. `./gradlew check` runs
`:grpc-confluence-mcp:checkCoreImageRuntime`, which resolves grpc-mcp the
way the image does and fails when its protobuf-java, grpc or mcp-core is
older than the protoc and protoc-gen-grpc-java versions this build
generates with or the mcp-core it compiles against (a release candidate or
milestone counts as older than its release).

## Proto lint (Buf)

`grpc-confluence-api` lints with Buf **STANDARD** plus **COMMENTS**. Every
service, rpc, message, field, oneof, enum, and enum value needs a
non-empty comment. Codegen stays `protoc` via the Gradle protobuf plugin;
Buf is lint-only here.

```
buf lint
```

CI runs this on every PR (`buf` job, Buf 1.76.0). Install from
https://buf.build or use the version CI pins.

## Build and tests

Java 25 toolchain. `./gradlew build` is the fake/unit suite, javadoc
(`-Xdoclint:all -Xwerror` on handwritten API), and never talks to
Atlassian.

Write rpcs are tested against the real site by `liveWriteTest` (below), and
its recorded exchanges are replayed in `test`.

The live smoke is **read-only**, excluded from `test`, and skips unless
credentials are in the environment:

```
./gradlew :grpc-confluence-service:liveSmokeTest
```

It runs `StreamSpaces` (limit 1), then the space homepage
`GetPage` and `ListAttachments`. It never runs a full `Sync` and never
downloads attachment bytes. It also registers the connector in the
connector platform's catalog, creates a catalog connection with the live
credentials and runs `Probe` and `Discover` of `ConnectorService` with the
context the catalog resolves, and probes once with a wrong token.

The live write run proves the write rpcs against a real workspace. It is
excluded from `test` and skips unless the same credentials are set **and**
`CONFLUENCE_LIVE_WRITE=1`:

```
CONFLUENCE_LIVE_WRITE=1 CONFLUENCE_SPACE_KEY=CLAUDEGRPC \
  ./gradlew :grpc-confluence-service:liveWriteTest
```

It creates a parent page `pipestream-live-write-<UTC timestamp>-<random>` in
the space (`CONFLUENCE_SPACE_KEY`, default `CLAUDEGRPC`), runs every write
rpc under it, reads each result back, then deletes and purges what it made.
`build/live-write.md` has one row per rpc (PASS / FAIL / SKIPPED) and lists
anything left behind. Tenant-level writes (space create, space roles, role
assignments, space default classification, invitations, admin key) need
`CONFLUENCE_LIVE_WRITE_ADMIN=1`; custom content needs a type in
`CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE`.

The run also records every HTTP exchange, scrubbed, under
`grpc-confluence-service/src/test/resources/recordings/confluence`.
`ConfluenceWriteReplayTest` runs the same steps against that recording in the
default `test` task, with no network, and is skipped while there is no
recording. See the
[recordings README](grpc-confluence-service/src/test/resources/recordings/README.md).
In CI the run is manual only: start the `ci` workflow with `run_live_write`.

### GitHub Actions secrets

Repo secrets help **CI**, not a local agent checkout. After they are
set, `live-confluence` runs on same-repo PRs and
pushes (fork PRs never receive secrets). Missing secrets skip the job
step so the repo stays green until you add them.

Settings, Secrets and variables, Actions:

| Secret | Required |
|---|---|
| `CONFLUENCE_EMAIL` | yes |
| `CONFLUENCE_API_TOKEN` | yes |
| `CONFLUENCE_BASE_URL` | no (defaults in the smoke test) |
| `CONFLUENCE_SPACES` | no |

Do not paste tokens into issues, PR text, or agent chat. GitHub redacts
exact secret values in logs; the tests never print them.

```
./gradlew build
```

## Docker

```
docker build -t grpc-confluence -f Dockerfile .
# build against a local core checkout instead of the published snapshots:
docker build --build-context integration=../grpc-integration -t grpc-confluence -f Dockerfile .
```

The sync-table and MCP images build from grpc-integration.
