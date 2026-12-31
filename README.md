# grpc-confluence

Licensed under Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).

A gRPC version of the Confluence API. The proxy speaks Confluence Cloud
REST v2 upstream and typed gRPC downstream: clients read and write spaces,
pages, blog posts, comments, attachments, labels, and properties over one
generated contract (create, update, delete, move, and restore). The same
process serves the connector platform's `ConnectorService`: crawl passes
(`Extract`), reads by id (`Fetch`), writes, and **automatic updates**
through `WatchChanges`, fed by cursor-based passes and the Forge app's
event queue. The platform's ledger records what each pass sent, and its
sinks deliver it: files, S3, Kafka, and an Open Knowledge Format bundle
with a sibling WARC 1.1 archive.

The gRPC interface was taken from the latest Confluence API spec and designed
to have all of the same features. So there's no data loss: if the API sends it,
gRPC also captures it.

Attachments are supported and linked, and `GetAttachment` can inline the
bytes (no size cap by default, redirect to the media CDN followed server-side).

An **MCP endpoint** (Streamable HTTP, official MCP Java SDK) exposes the
same surface as tools.

Runnable client examples in Python, Go, and Java live under
[examples/](examples/).

The shared, source-neutral pieces (the connection catalog, the ledger,
the sinks with the OKF / WARC writer, the combined MCP server) live in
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
| `grpc-confluence-service` | 9095 | Live Confluence Cloud proxy. REST in, typed gRPC out (reads and writes). Also serves the connector platform's `ConnectorService` (below). |
| `grpc-confluence-output` | | The OKF sink's rule file `src/main/okf/confluence.okf.txtpb` (CEL rules over `integration.v1` entities). `./gradlew :grpc-confluence-output:okfPlugin` writes it with its descriptor set to `build/okf/` for the sink's `SINK_PLUGIN_DIR` and compiles the rules; `check` runs it. |
| `grpc-confluence-mcp` | | `confluence_*` and `connection_test` tools for the combined `grpc-mcp` server (`McpToolProvider`). `run` starts that server with these tools. |

## Building

The core modules are Maven dependencies
(`ai.pipestream.integration:grpc-integration-api:0.1.0-SNAPSHOT` and friends).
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
# optional: where REST calls go when it is not the site; a scoped API token is served only here
# CONFLUENCE_API_BASE_URL=https://api.atlassian.com/ex/confluence/<cloudId>/wiki
# optional: the site's attachment size limit; larger uploads are refused before they are sent
# CONFLUENCE_MAX_ATTACHMENT_BYTES=104857600
# optional: the request budget of each connection's client, and how many pages and blog posts a pass walks at a time
# CONFLUENCE_MAX_IN_FLIGHT=8          # requests in flight per connection
# CONFLUENCE_REQUESTS_PER_SECOND=40   # requests started per second per connection; 0 = no rate limit
# CONFLUENCE_CRAWL_WORKERS=16         # content items walked at a time per pass
# optional: seconds until a pass reads an item again that Confluence refused or whose content cannot be read
# CONFLUENCE_REFUSED_RETRY_SECONDS=86400
# optional: seconds an action of the connector platform waits for a background task of Confluence to end
# CONFLUENCE_ACTION_TASK_WAIT_SECONDS=600
# optional: milliseconds between two reads of that task; the wait doubles from FIRST up to MAX
# CONFLUENCE_TASK_POLL_FIRST_MILLIS=500
# CONFLUENCE_TASK_POLL_MAX_MILLIS=2000
# optional: a Forge app's web trigger; the app property rpcs are served to a Forge app only
# CONFLUENCE_FORGE_APP_URL=https://...
# CONFLUENCE_FORGE_APP_SECRET=...
# optional: retries of a failed re-read of a queued change event; the wait doubles from INITIAL up to MAX_DELAY,
# and after MAX_ATTEMPTS the event is sent unresolved; 0 attempts = no limit
# CONFLUENCE_CHANGE_RETRY_INITIAL_SECONDS=15
# CONFLUENCE_CHANGE_RETRY_MAX_DELAY_SECONDS=900
# CONFLUENCE_CHANGE_RETRY_MAX_ATTEMPTS=10
CONFLUENCE_GRPC_PORT=9095
# optional: the largest gRPC message in bytes the server accepts, unset = no limit of its own; a pass sends an entity
# larger than this, or than the caller says it accepts, as an EntityError with reason ENTITY_TOO_LARGE
# GRPC_MAX_MESSAGE_BYTES=
# the certificate and key of the server and the bearer tokens it accepts; GRPC_SECURITY=plaintext takes their place
# for a run on one machine (grpc-integration's README, "Transport security")
GRPC_TLS_CERT_FILE=tls/connector.pem
GRPC_TLS_KEY_FILE=tls/connector.key
GRPC_AUTH_TOKENS=<the token of the core>,<the token of another caller>
# optional: accept only callers with a certificate that an authority in the trust file signed
# GRPC_TLS_CLIENT_AUTH=require
# GRPC_TLS_TRUST_FILE=tls/ca.pem
# optional: the most bytes in one message of a download stream; a larger chunk_bytes is lowered to it
# CONFLUENCE_DOWNLOAD_MAX_CHUNK_BYTES=4194299
```

Every key of the space allowlist (`CONFLUENCE_SPACES`, the connection's
`space_keys`, or `space_keys` in the options of a pass) has to come back from
Confluence. Confluence lists the spaces it has and can show the credentials
and says nothing about the other keys, so a pass checks the answer first:
when a key is missing (misspelled, keys match exactly including case; the
space is gone; or the credentials cannot see it) the pass fails with
`NOT_FOUND` naming the keys and crawls nothing, instead of crawling the rest
and reporting the allowlist covered.

Every rpc on one connection goes through one client with one request budget:
at most `CONFLUENCE_MAX_IN_FLIGHT` requests in flight and
`CONFLUENCE_REQUESTS_PER_SECOND` started per second (bursts of up to one
second's worth). A 429 stops every request on the connection until its
`Retry-After` has passed and halves the rate, down to one request a second;
the rate then grows back to the configured one, by as much as all of it in
five minutes. With a rate of 0 only the pause applies. A PUT or DELETE that Confluence answers 409 to
because it still stores an earlier write of the same item ("Batch update
returned unexpected row count") is sent again up to four times, one to four
seconds apart; a 409 for a stale version is the caller's (`ABORTED`). A pass walks at most `CONFLUENCE_CRAWL_WORKERS`
pages and blog posts at a time and logs, per space sweep, the requests sent,
the most in flight, the 429 answers and the total time waited. A streamed
attachment download holds an in-flight slot until the response headers
arrive, not while the body is read.

`ConfluenceService` reads and writes the site of this process connection
only, and is served only when it is set. A saved
connection of the platform's catalog is reached through `ConnectorService`
(below): `InvokeAction` runs the same rpcs with the connection the call
carries. Without `CONFLUENCE_BASE_URL` the process serves `ConnectorService`
alone.

The calls carry the site's secrets, so the server speaks TLS and does not
start without a certificate and without a way to tell its callers. A call
without an accepted token is `UNAUTHENTICATED` with the reason
`CALLER_UNAUTHENTICATED`; only the health service answers without one. On one
machine:

```
GRPC_SECURITY=plaintext ./gradlew :grpc-confluence-service:run
```

The service user needs Confluence product access and view on each space to
read; add, edit and delete on the space to write; and is an organization or
site admin only for spaces, space roles and groups.
[docs/permissions.md](docs/permissions.md) lists what each rpc needs, the plan
it needs, and which of that is proven against a real site.

RPCs: `StreamSpaces`, `GetPage`, `GetBlogPost`, `ListPages`, `ListBlogPosts`,
`GetAttachment` (`include_content`, optional `CONFLUENCE_ATTACHMENT_MAX_BYTES` cap), `ListAttachments` (stream),
`SearchContent` and `SearchUsers` (CQL, streams; below), and every other
route of the site (see [docs/permissions.md](docs/permissions.md)). Crawl
passes run through `ConnectorService.Extract` and `WatchChanges` (below).
Handlers run on virtual threads.

The cursor a pass ends with is the time the pass began, less five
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
see them. With `ExtractOptions.cql_change_step` (always on for the passes of
`WatchChanges`), an incremental pass then searches
`type in (comment, attachment) and lastmodified >= "<cursor>"` and emits
each hit, read again through REST v2, unless its page or blog post was
crawled in full in the same pass; a hit gone by then is emitted as a delete.
CQL answers current content only, so other deletions reach the platform
through the Forge delete and trash events or a full pass, after which the
ledger deletes what the pass did not send.
CQL takes a date to the minute in the calling user's time zone, so the
query starts at the cursor's minute in that zone (from
`GET /rest/api/user/current`; twelve hours earlier, written as UTC, when the
profile shows none), and every hit whose exact `lastModified` is before the
cursor is dropped. A hit inside the overlap of two passes is sent by both;
the ledger takes the second as a replay. A label change moves no version and no
`lastmodified`, so CQL cannot see it: `WatchChanges` gets labels from the
Forge `avi:confluence:added:label` and `removed:label` events, and a removed
label is sent as a delete of its `page:<id>/label/<label id>` record. Any
refused or unreadable page of the search fails the pass; a comment or
attachment of a hit that cannot be read is an `EntityError`, and the pass
goes on.

The whiteboards, databases, folders and Smart Links below a page, and a
database's fields and entries, are read through the tree and database
routes. A 404 on the first read of such a route means there is nothing to
read there (the tenant does not serve the route, or the item is not visible
to the credentials), and the crawl goes on. Any other refusal (401, 403,
400, or a failure partway through a list) ends the pass with that status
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
an empty last page, so a pass cannot end OK and a probe cannot report a
healthy connection on the strength of one.

The Open Knowledge Format bundle (with its sibling WARC 1.1 archive) is
written by grpc-integration's OKF sink from what the ledger holds. This repo
gives it the Confluence mapping as CEL rules,
[`grpc-confluence-output/src/main/okf/confluence.okf.txtpb`](grpc-confluence-output/src/main/okf/confluence.okf.txtpb);
`ConfluenceOkfRulesTest` keeps what the rules map equal to the golden files
under `grpc-confluence-output/src/test/resources/okf-golden/`, and
`ConfluenceThroughCoreTest` runs a pass through the connector, the core and
the OKF sink, under TLS and with a token for each, and checks that the sink
took every entity and that a second pass from the stored cursors changes
nothing. `scripts/live-core.sh` does it with the three containers and the test
space (see "Build and tests").

## Connector platform

The process also serves `ai.pipestream.integration.v1.ConnectorService`, the
contract of the connector platform in
[grpc-integration](https://github.com/ai-pipestream/grpc-integration)
(`grpc-integration-api`). It needs no setting of its own: every call carries
a `ConnectionContext` with the site's `ConnectorSettings` and
`ConnectorSecrets` (`connector.proto`), which the platform's catalog keeps.
`ConnectorSettings.api_base_url` is where a connection's REST calls go when
it is not `base_url`, as `CONFLUENCE_API_BASE_URL` is for the process: a
scoped API token is served only at
`https://api.atlassian.com/ex/confluence/<cloudId>/wiki`. The links of an
entity (`web_url`, `download_url`) stay on `base_url`. A value that is not
an http or https URL is `INVALID_ARGUMENT`.

| Call | State |
|---|---|
| `Describe` | One kind for each variant of `ConfluenceEntity`, with its role, its payload type and the proto files of every type. The platform's catalog registers it (`RegisterConnector` with this process as the endpoint). |
| `Probe` | Reads the caller and the first spaces. A site that refuses the credentials or cannot be reached is `ok = false`, not a failed call. |
| `Discover` | Streams spaces as entities; `DiscoverOptions` has every filter of `StreamSpaces`. Without options a space is the envelope a pass sends for it; the plain description format or `include_icon` marks it partial. |
| `Extract` | One crawler pass, sent as the platform's entities, scope markers and pass marker. See below. |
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
  scope) is read from that cursor; a space with none is
  swept in full. The marker of a space carries its next cursor, which the
  platform keeps also when the pass fails later; `PassCompleted` carries none.
  During a full sweep a `ScopeProgress` says where the sweep goes on each time
  every item of one more page of the space's page or blog post listing was
  read. A pass whose `since` holds that as `sweep_cursor` goes on from there. It
  starts the sweep over when it reads other kinds or options than the pass that
  sent it, or when Confluence no longer takes the listing's cursor.
  A cursor is a `SpaceCursor`: the time the next pass reads from, and the
  items that could not be read (see "Unread items"). It does not expire, so
  `on_expired_cursor` changes nothing.
- Kinds: `space`, `page`, `blog_post`, `comment`, `attachment`, `label`,
  `whiteboard`, `database`, `folder`, `smart_link`, `content_property`,
  `space_property`, `database_entry`, `database_field_definition`, the
  access controls (`content_permission`, `restriction_state`,
  `access_chain`, `space_access`, `space_permission_assignment`,
  `space_role_assignment`) and `user`, `group`, `group_member`. These
  declare `ACTION_EXTRACT` in `Describe`; any other kind in `kinds` is
  `INVALID_ARGUMENT`.
- Entity: the native id is the crawled record's id, except that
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
  content kind in full. The connection-level marker of a pass that names no
  space lists `space`, after a second listing of the site confirms that the
  pass sent every space: a space that only one listing leaves out is not
  deleted. With `include_security` it also lists `group` when the group
  directory was read to its end, and `group_member` when the members of every
  group were read too, in a full sweep and in a pass from cursors.
- `EntityError`: a page, blog post, whiteboard, database, folder or Smart
  Link the walk cannot read (an answer of Confluence other than 401 and 429,
  a scope the token was not granted, no answer in time, or a response or an
  ADF body the connector cannot read, on any route of the item), or a comment
  or attachment of the CQL change step, is sent as an `EntityError` with the
  item's ref and the mapped status, and the pass goes on. After a page or
  blog post, its space lists in full only `page`, `blog_post` and
  `space_property`, since what hangs on the item may be missing; after a
  whiteboard, database, folder or Smart Link it lists the content kinds and
  leaves out the tree, the database records and the access controls. `PassCompleted.errors` counts the errors
  sent. A 401 or 429, and a failed listing of the space's pages or blog
  posts, fail the pass.
- Unread items: the space's cursor moves on past an item that could not be
  read and holds its id, and a later pass from the cursor reads that item
  again by id, with what hangs on it. After a failure that may pass (5xx, no
  answer in time) that is the next pass. After a refusal (no scope, 403, 404,
  content the connector cannot read) it is the first pass
  `CONFLUENCE_REFUSED_RETRY_SECONDS` later (a day when unset), or the pass
  that finds the item changed; until then no pass reads its content or sends
  its error again. A full sweep reads every item.
- `metadata_only` leaves page, blog post and comment bodies out and marks
  every entity partial. `ExtractOptions.body_format` other than the
  connection's marks the entities with a body partial.
- Not there yet: a pass reads the users that permissions name and the
  members of the groups, not every user of the site, so `user` is never
  listed in full and the platform does not delete one by absence. A failed
  read of a space, a principal or a listing fails the pass.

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

  In a patch a field that names the target or the parent is empty or the same id. A CREATE names its kind by its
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
- Errors: what Confluence rejects as invalid (400) or as a request over its
  5 MB limit (413) is `INVALID_ARGUMENT` with `WRITE_INVALID_PATCH`, a target
  or parent it does not serve is `NOT_FOUND` with `WRITE_TARGET_MISSING`. A
  frame that breaks the stream's rules (no or a repeated `write_id`, a chunk
  for a write that takes none)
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
  (15 minutes when unset) from the cursor each space got last. With
  `full_pass_interval`, a pass is given no cursor for a space, or for the
  connection, whose last full sweep (`ScopeCursor.full_sweep_at`) is that
  long ago or was never recorded, and sweeps it in full; the core's watch
  stream decides that for each scope. `PassCompleted.pass` numbers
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
  (`full_pass_interval`), where the platform finds it by absence after
  the full pass; the failed reads of an event are counted for one
  stream, and a new stream starts the count again; at most 100 events wait
  for their ack at a time, and the queue is not read further until an ack
  arrives; a pass sends an `EntityError` for an item it cannot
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
- No action: `UploadAttachment` and `Mutate` (`Write`).
- Refused with `INVALID_ARGUMENT`: a `request` of another type than the
  action declares or one that cannot be read, a `target` (the request
  names what it reads or writes). An id that is not declared is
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

## MCP (Streamable HTTP)

There is one combined MCP server, `grpc-mcp` in grpc-integration.
`grpc-confluence-mcp` registers `ConfluenceMcpToolProvider`
(`META-INF/services/ai.pipestream.mcp.McpToolProvider`); with its jar on
the server's classpath the endpoint adds:

```
confluence_list_spaces / confluence_get_page / confluence_list_attachments
confluence_search      # ConfluenceService.SearchContent (CQL)
confluence_search_users # ConfluenceService.SearchUsers (CQL)
```

next to the core `app_status`, `catalog_*`, `entity_*` and `ledger_*` tools. To run
that server with the Confluence tools from this repo:

```
MCP_PORT=8090
CONFLUENCE_GRPC_TARGET=localhost:9095
INTEGRATION_GRPC_TARGET=localhost:9098
GRPC_TLS_CERT_FILE=tls/mcp.pem         # of the HTTPS endpoint
GRPC_TLS_KEY_FILE=tls/mcp.key
GRPC_TLS_TRUST_FILE=tls/ca.pem         # signs the certificates of the two targets
GRPC_CALL_TOKEN=<the MCP server's token, which both targets accept>
MCP_AUTH_TOKENS=<token>,<token>        # required: who may use the endpoint
# MCP_HTTP_HOST=127.0.0.1              # the address the endpoint binds
./gradlew :grpc-confluence-mcp:run
```

With `GRPC_SECURITY=plaintext` it needs no certificate and no token, and
neither may its targets use TLS.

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
`GetPage` and `ListAttachments`. It never runs a crawl pass and never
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

The live core run proves the whole path, read-only against the site: this
connector, the core and its OKF sink run as three containers from the core's
`compose/compose.yml`, under TLS with a token for each caller. Two `Extract`
passes go over `CLAUDEGRPC`. After the first, every row is delivered, and the
bundle holds every page and attachment the site returns, with the same bytes.
The second starts from the stored cursors and changes no row and no file.

```
CORE_IMAGE=grpc-integration SINKS_IMAGE=grpc-integration-sinks CONNECTOR_IMAGE=grpc-confluence \
  scripts/live-core.sh ../grpc-integration
```

It needs Docker and the same credentials, and prints counts only. In CI:
start the `live-core` workflow with `run_live_core`, which builds the three images.

`scripts/live-core.sh --limits` (in CI, also set `live_core_limits`) shows on a
stack of its own that neither a sink that stopped answering nor a message over
a limit holds up anything else. It writes a page with a body of over 4 MiB, an
attachment on it and a small page to `CLAUDEGRPC`, and removes them for good.
With no limit set they reach the bundle and a second sink. That sink is then
frozen (`docker compose pause`), once with a connection open and once before the
core reaches it; the sinks get a message limit of 1 MiB; and then the core gets
one. The page fails on the small sink alone, and is an `ENTITY_TOO_LARGE` error
of the pass of the small core, which keeps its row. The core's ledger works
through 7 rows at a time on this stack (`LEDGER_BATCH_SIZE`), so every list,
delivery and delete crosses the end of a batch. Each time, the core's
`ListSinkBindingStates` says which binding is paused, and why.

`scripts/live-core.sh --watch` (in CI, also set `live_core_watch`) starts a
watch run with a `full_pass_interval` of 4 minutes over `CLAUDEGRPC` and one
small page, later two, which it removes for good. It kills the connector once the core
has stored the space's cursor, in the middle of the first pass; the pass goes
on from that cursor. The page is then deleted on the site: the passes within
the interval leave its row, and the next full sweep deletes it. Meanwhile one
bundle has an `archive_interval`, so its tree follows a change at once and its
archives when the interval is over, and one has no archives. The core keeps
runs for 180 seconds on this stack (`RUN_RETENTION_SECONDS`): the oldest frame
of the run's log moves on while passes are recorded, the core is then killed,
takes the run up again and delivers a second page, and the cancelled run is
forgotten. The connector sends 5 requests a second
(`CONNECTOR_REQUESTS_PER_SECOND`), so that the first pass lasts long enough to
be broken.

`scripts/live-core.sh --sweep` (in CI, `run_live_core_sweep`) breaks a full pass
twice inside `CLAUDEGRPC`: it kills the core, whose run goes on when it is back,
and then the connector, which fails the run, and starts another. Each time the
space is read on from the page of the listing it had reached, and the last run
completes it and deletes no row. A hook on every page is frozen all the while:
the runs, the cursors and the deliveries do not wait for it, and once it goes on
and refuses its calls, the failure is on the row of each page. The pass lists a
fortieth of the space's pages at a time, 100 at most, and is read-only against
the site.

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
| `GH_CONFLUENCE_NON_ADMIN_USER`, `GH_CONFLUENCE_NON_ADMIN_KEY` | no (the non-admin account and its API token, scoped or not, for a `live_non_admin_token` dispatch) |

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

The container needs the settings of "Confluence proxy": the certificate, the
key and `GRPC_AUTH_TOKENS`, with the two files mounted and readable by user
65532. The core and MCP images build from grpc-integration, whose
`compose/compose.yml` runs the core, the OKF sink and this connector together.
