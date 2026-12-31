# AGENTS.md: grpc-confluence

Read the workspace guide first:
[grpc-integration/AGENTS.md](https://github.com/ai-pipestream/grpc-integration/blob/main/AGENTS.md).
It has the repository map, where the open work lives, the standing rules,
the testing model and what to focus a review on. This file adds what is
specific to the Confluence connector.

## Which branch this describes

`main` has the reads, the write rpcs, the ACL data and custom content.
It also serves the connector platform's
`ai.pipestream.integration.v1.ConnectorService` (`Describe`, `Probe`,
`Discover`, `Extract`, `Fetch`, `Write`, `WatchChanges`, and `InvokeAction`
for the rpcs of `ConfluenceService` that read and for 90 of the 97 that
change Confluence); the other 7 are not custom actions yet (issue #20;
the README's InvokeAction section lists them).

## Build

Check out [grpc-integration](https://github.com/ai-pipestream/grpc-integration)
next to this repository (same branch name when it exists), then:

```
./gradlew build      # unit, fake-server and replay tests; javadoc; never calls Atlassian
buf lint             # STANDARD + COMMENTS on grpc-confluence-api, buf 1.76.0
```

Java 25. Any compiler, javadoc or Gradle deprecation warning fails the
build. Do not change how tests are run.

## Modules

| Module | What |
|---|---|
| `grpc-confluence-api` | `ai.pipestream.confluence.v1`. `confluence_service.proto` is the service; `write.proto` the write messages; `adf.proto` the typed ADF document model; `property.proto` typed property values (no `Struct`); `permission.proto`, `access.proto` (ACL records); `events.proto` (the crawler's change records and the Forge events); `connector.proto` (the settings, secrets and action options the connector platform carries for this connector). |
| `grpc-confluence-service` | The process (port 9095); its classes are listed below the table. |
| `grpc-confluence-forge` | Forge app with no UI: product events into Forge KVS, `event-queue` and `app-api` web triggers behind a shared-secret header. `npm test`. |
| `grpc-confluence-output` | `src/main/okf/confluence.okf.txtpb`, the OKF sink's CEL rules, and the `okfPlugin` task that packs them for the sink's plugin folder; `ConfluenceOkfRulesTest` holds them to the golden OKF entries in `src/test/resources/okf-golden`. |
| `grpc-confluence-mcp` | `confluence_*` tools for the combined MCP server. |

### `grpc-confluence-service`

- rpc entry: `ConfluenceGrpcService` delegates each rpc to one `*Handlers` class per subject, over `ConfluenceHandlers` (shared plumbing) and `ConfluenceSessions` (the process connection every rpc uses; a saved connection is reached only through `ConnectorService.InvokeAction`).
- REST: `ConfluenceClient` (sending, paging, retries, downloads, the Forge route), `RequestBudget` (in-flight slots, rate limit, 429 pause), `ConfluenceRoutes`. Its exceptions and answers (`ConfluenceApiException`, `ResultPage`, ...) are top-level classes.
- JSON to proto: `ConfluenceMapper` (answers that carry a link) and the static `*Mapper` classes, over `MapperSupport`.
- Proto to JSON: `ConfluenceWriter` (the registry of writes), one `*Writes` class per subject, `WriteRequests`, `AdfCodec`. `ConfluenceValidator` checks outgoing messages.
- Crawl: `ConfluenceCrawler` runs the passes over `CrawlerBase`, with the steps `ContentCrawl`, `SecurityCrawl`, `PrincipalCrawl`, `CqlChangeCrawl` and `ItemReread`, into a `ChangeSink`. Deletes by absence are the platform's, after a full pass.
- Forge events: `ForgeEventQueue`, `QueuedEvents` (coalescing, which failures are permanent), `EventResolver` (what is read again for one Forge event).
- The platform's `ConnectorService`: `ConfluenceConnectorGrpcService`, with
  - `ConfluenceKinds`: what `Describe` answers. A new `ConfluenceEntity` variant needs a role there.
  - `ConfluenceExtract`: one `Extract` pass over the crawler.
  - `ConfluenceFetch`: one entity by id through the crawler's `readOne`.
  - `WriteStream` (grpc-integration `grpc-server-support`): the frames of one `Write` call (uploads, dependencies, how many writes run at a time).
  - `ConfluenceWrite`: one write (its checks, the writes it makes and its receipt; the kinds it writes
    and their patch types are `ConfluenceKinds.WRITTEN`, the kinds each is created under `CREATED_UNDER`); it is the stream's `WriteTarget`. `WriteDedupe` (grpc-server-support) keeps idempotency keys in memory.
  - `ConfluenceWatch`: the `WatchSource` of one `WatchChanges` call (its passes, the events of the connection's Forge queue and their acks); the stream itself (open, acks, sequences, pass timing) is `WatchStream` of grpc-server-support.
  - `ConfluenceActions`: the custom actions `Describe` declares and `InvokeAction` runs. Each rpc of `ConfluenceService` carries an `rpc_role` option (`rpc_role.proto`) that says what it is: a read, served by a generic action, or a change of one kind (`RPC_KIND_WRITE`, `NO_ENTITY`, `ACCESS`, `TASK`, `TRANSITION`, or `UNDECLARED_CHANGE` for one that is no action). A new rpc needs one; the class refuses to load without it.
  - `ConfluenceTreeAction`: the receipts of an action whose rpc starts a background task of Confluence, and of what is under an item an action deletes.
  - `ConfluenceTransition`: the wait for the task of a bulk space permission transition.
  - `ConnectorErrors`: the contract's error reasons.
  - `ConfluenceEntities`: a crawled record as the platform's `Entity`. `ChangeSink.Origin` tells it the space and owner the crawler read the record under.

## Contract references

- `docs/upstream/atlassian/confluence-v2.json`: the vendored Confluence
  Cloud REST v2 spec. `confluence-v1.json`: the REST v1 spec.
  `adf-schema-full.json`: the ADF schema.
- `docs/contracts/confluence-gap-analysis.md`: rpc to route map. Its
  "Decisions" section is the owner's ruling and wins over earlier sections.
- `docs/contracts/confluence-fidelity.md`: field-by-field check that every
  response property reaches a typed field.
- `docs/permissions.md`: what each rpc needs from the service user, the
  plan it needs, and whether that is proven on the test site. A pull request
  that adds an rpc or changes what the service user must hold updates it
  (`PermissionsDocTest`).
- v1 routes are used only where v2 has none (groups and their members,
  attachments upload, labels, `permission/check`, space delete, page copy,
  page archive, CQL search and the current user's time zone for it, and the
  routes of section 1d of the gap analysis: content states, page move with
  a position, page tree delete, version restore and delete, attachment
  properties, space update, settings, labels and classic permissions, the
  group picker, the task list, the anonymous user, watches, templates,
  relations, user properties, blueprint draft publishes, the audit log,
  themes, look and feel, system info, body conversion, macro bodies and
  analytics).

## Tests

| Suite | Live task (opt-in) | Replay in `test` | Recordings |
|---|---|---|---|
| `WriteScenarios` | `liveWriteTest` (`CONFLUENCE_LIVE_WRITE=1`) | `ConfluenceWriteReplayTest` | `recordings/confluence/` |
| `ConnectorService` `Extract` and `Fetch` of a blog post, an inline comment, a folder, a whiteboard and a Smart Link the run makes and deletes | `liveWriteTest` (the second test of `ConfluenceLiveWriteIT`) | none | none; one row for each kind on stdout |
| `ConnectorService` `Write`: `LiveWriteProof` makes, changes and deletes one entity of each written kind through the Write stream alone (a space and a group only with `CONFLUENCE_LIVE_WRITE_ADMIN=1`) | `liveWriteTest` (the third test of `ConfluenceLiveWriteIT`) | `ConfluenceWriteTest` (fake server, not a replay) | none; one row for each step on stdout |
| `ConnectorService` `WatchChanges`: `LiveWatchProof` watches the test space over two streams while it makes, changes and deletes one page through `Write` | `liveChangesTest` (the second test of `ConfluenceLiveChangeIT`, after the change steps) | `ConfluenceWatchTest`, and `LiveWatchProofTest` for the proof itself (fake server and fake queue, not a replay) | none; one row for each step on stdout |
| `ConnectorService` `InvokeAction` of the actions that change Confluence: `LiveActionProof` makes, changes and deletes one item of each kind through the actions alone and checks each receipt against `Fetch` and one `Extract` pass | `liveWriteTest` (the fourth test of `ConfluenceLiveWriteIT`) | `ConfluenceActionTest` (fake server, not a replay) | none; one row for each step on stdout |
| pages as the Confluence editor saves them: the space's home page and a page with each element of the editor's insert menu, read in ADF and written back, and one `Extract` pass of the space with ADF bodies | `liveWriteTest` | `ConfluenceWriteReplayTest`, and `ConfluenceAdfOkfTextTest` for the OKF body text of the pages read (golden files in `src/test/resources/okf-adf-text`) | `recordings/confluence-editor-pages/`; the pass is one row on stdout |
| app properties | `liveAppPropertiesTest` | `ConfluenceWriteReplayTest` | `recordings/confluence-app-properties/` |
| `ConnectorService` `InvokeAction` of the app property actions, for a connection that names the Forge app and for one that does not | `liveAppPropertiesTest` (the second test of `ConfluenceLiveAppPropertyIT`) | `ConfluenceActionTest` (fake server, not a replay) | none; one row for each step on stdout |
| custom content | `liveWriteTest` with `CONFLUENCE_LIVE_WRITE_CUSTOM_CONTENT_TYPE` (a Forge custom content type) | `ConfluenceWriteReplayTest` | `recordings/confluence-custom-content/` |
| `AclScenarios` | `liveAclTest` | `ConfluenceAclReplayTest` | `recordings/confluence-acl/` |
| `ChangeScenarios` | `liveChangesTest` | `ConfluenceChangeReplayTest` | `recordings/confluence-changes/` |
| read coverage, three `Extract` passes of one space recorded into the platform's ledger, a `Fetch` of one entity of each kind against what the passes sent, and every read of the run made again through `InvokeAction` (`ActionShadow`: one row for each custom action) | `liveCoverageTest` | `ConfluenceExtractTest` for `Extract`, `ConfluenceFetchTest` for `Fetch` and `ConfluenceActionTest` for `InvokeAction` (fake server, not a replay) | report only |
| two `Extract` passes of the test space through this connector, the core and its OKF sink in three containers, and the bundle compared with the site | `liveCoreTest`, started by `scripts/live-core.sh` (read-only) | `ConfluenceThroughCoreTest` (fake server, not a replay) | report only |
| a frozen sink, and messages over the limit of a sink and of the core, with a page over 4 MiB the run writes to the test space and removes | `liveCoreLimitsTest`, started by `scripts/live-core.sh --limits` (writes) | none: `EntitySizeGuard` and sink delivery have their tests in grpc-integration | report only |
| a watch run whose connector is killed in the first pass, a page only a full sweep finds deleted, bundles whose archives wait or are left out, and a core that removes the run's old frames, is killed and takes the run up again, with two pages the run writes to the test space and removes | `liveCoreWatchTest`, started by `scripts/live-core.sh --watch` (writes) | none: `WatchStream`, the run and the OKF sink have their tests in grpc-integration | report only |
| a full pass that breaks twice inside the test space, by a killed core and a killed connector, and goes on from the page it reached, beside a frozen hook | `liveCoreSweepTest`, started by `scripts/live-core.sh --sweep` (read-only) | `ConfluenceThroughCoreTest` (fake server, not a replay) | report only |
| scale: the test space seeded with `SCALE_PAGES` pages (default 2000, an attachment on every tenth; `ScaleSeed`, left on the site), then a full pass, a pass from the cursors and a pass after 10 edits, timed, with the containers' CPU and memory and the stores' sizes | `liveCoreScaleTest`, started by `scripts/live-core.sh --scale` (writes) | none | report only |
| smoke, and `ConnectorService` through the platform's catalog | `liveSmokeTest` (read-only; runs in each CI run that has the credentials) | `ConfluenceConnectorServiceTest` (fake server, not a replay) | none |

`WriteScenarios` and `ChangeScenarios` list the steps in run order; the
steps themselves are in classes by subject (`PageWriteSteps`,
`SpaceWriteSteps`, ..., `PageChangeSteps`, `GroupChangeSteps`, ...) over the
run state `WriteSteps` and `ChangeSteps` share. The rpc tests against the
fake server are split the same way (`ConfluenceSpaceAndPageRpcTest`,
`ConfluenceAttachmentRpcTest`, ...) over `ConfluenceRpcTestBase`.

Recording and scrubbing rules:
`grpc-confluence-service/src/test/resources/recordings/README.md`.
`RecordingsGuardTest` checks every committed file in every build.

Live runs go through `.github/workflows/ci.yml` `workflow_dispatch` inputs
(`run_live_write`, `live_write_custom_content`, `import_recordings_run_id`,
`run_live_acl`, `import_acl_recordings_run_id`, `run_live_changes` with
`live_changes_group_member` and `forge_environment`, `run_live_coverage`;
`live_minimal_account` runs the coverage and the account probe as the
non-admin test account; `live_non_admin_token` runs the smoke, coverage, write
and ACL runs as the non-admin account, through `CONFLUENCE_API_BASE_URL` on
`api.atlassian.com` when its API token is a scoped one). A write or ACL run as
that account sets `CONFLUENCE_LIVE_NON_ADMIN=1`: each admin-only step must then end
with the refusal `AdminOnly` names for it, and a step that passes, another code or a
scope the token was not granted still fails. The calls whose scope the non-admin
account's scoped token was not granted are listed in `ScopeLeftOut`: their step ends
`SCOPE_REFUSED`, and that refusal of any other call fails its step. Reviewers do not dispatch them. The live steps of the copy, archive and group write rpcs are
in `ChangeScenarios`, not `WriteScenarios` (`ConfluenceWriteRoutes.CHANGE_SUITE`).
The Forge app's development and production environments are both installed
on the test site and both receive its events, so run one change run at a time.
The runs through the core and its OKF sink go through
`.github/workflows/live-core.yml`: `run_live_core` with `live_core_limits` and
`live_core_watch`, `run_live_core_sweep` with `live_core_sweep_rate`, and
`run_live_core_scale` with `live_core_scale_pages` and `live_core_scale_rate`.
Seeded pages make every full pass of the test space slower, `run_live_core`
included, so remove them when the scale work is done: `live_core_scale_cleanup`
set to `count`, then `delete` (`scripts/remove_scale_pages.py`).

## Confluence specifics to keep in mind

- Live behaviour found so far (each has a test or a mapping): the first
  DELETE of a blog post after an update can answer 500 and succeed on retry;
  decimals in property values are stored as doubles, so `decimal_value` is
  refused on writes; a property over the size limit answers 400; one byte
  over the site attachment limit answers a bare 500, mapped to `INTERNAL`
  naming `CONFLUENCE_MAX_ATTACHMENT_BYTES`; attachment, property and label
  writes do not bump the page version; a v2 move fires `updated:page`;
  restrictions that drop the caller's own edit access are refused
  (allow-self-lockout); live sites return `access-class` principals the v2
  spec does not list; a missing group id answers 400, not 404; a deleted
  group can still read back after the delete (2 s in most runs, more than
  30 s in one); a member added to a group is listed a few seconds later; the
  group create does not always answer `managedBy` and `usageType`, the read
  does; an update of an
  archived page answers 404, and no REST route takes a page out of the
  archive; a page tree copy fires `created:page` and `copied:page` for each
  copy; a live doc created through REST fires `initialized:page` and
  `started:page` and no `created:page`; deleting a space fires
  `permissions_updated:space` just before `deleted:space`, and setting a
  space role assignment that is already held fires nothing; a new
  attachment version fires `updated:attachment`; restoring a blog post from
  the trash fires `restored:blogpost`; a v1 move with a position
  (`MovePage`) fires `moved:page`, also when it only reorders siblings;
  moving a principal to another space role fired no
  `permissions_updated:space` within three minutes; a content state removal
  that names no `status` answers 400; an attachment properties update takes
  version current + 1 and leaves the version where it was; an upload to an
  attachment id adds a version; a site on space roles refuses the classic
  space permission removal (400 `InvalidRbacOperationException`), so
  `AddSpacePermission` and `RemoveSpacePermission` are not proven live;
  `SetSpaceCustomContentPermissions` is refused to an API token (400, apps
  only); a write of an item sent right after another write of it can
  answer 409 with "Batch update returned unexpected row count" (seen for a
  content state removal, a second state change, a title update and a page
  update, each passing when sent again): `ConfluenceClient` sends a PUT or
  DELETE again up to four times on that answer, and a 409 for a stale
  version number is not sent again; an inline comment on a selection
  changes the page it marks (the page has another revision after it), and
  the comment's delete left the page as it was; the delete of an old
  version gives the page another version number, so its action sends the
  page's receipt; a page carries a direct update permission for the account
  that made it, with its state open; a grant of another operation to a
  principal that holds one replaces the one it held (after a read grant to
  the page's maker the page lists read alone), and a state that restricts
  edits is `INVALID_ARGUMENT` while the caller holds no update permission;
  `Fetch` serves a draft page by id; Confluence
  Cloud answers 501 (`UNIMPLEMENTED`) for the lists of favourite relations
  and serves a single one; a draft page made through v2 publishes through
  both blueprint routes; the bulk conversion read takes `ids` once for each
  id, and the bulk conversion start takes `expand` as one comma-joined text
  (400 for the array the v1 document types); the test site has no theme, so `SetSpaceTheme` has nothing to set,
  `ResetSpaceTheme` answers 404 and selecting the custom look and feel
  answers 409 ("There is no theme set"), while the custom settings of a
  space are written and reset; an audit record keeps the remote address and
  the author display name the create sends and has no author account id;
  a whiteboard or Smart Link title over 60 characters answers 400
  (`INVALID_ARGUMENT`).
  The live write suite sets the audit retention period to the value it has
  and adds one audit record a run; the record stays in the site's log.
- App property rpcs are served to Forge apps only, so they go through the
  Forge `app-api` trigger (`CONFLUENCE_FORGE_APP_URL` /
  `CONFLUENCE_FORGE_APP_SECRET`).
- Data policy rpcs answer `NOT_FOUND` with API-token auth (live); upstream
  serves them to app credentials only.
- The database field, entry and view reads answer `404 DATABASE_NOT_FOUND`
  for a database created with `CreateDatabase`, still a minute later (live).
  The test space keeps `pipestream-coverage-database` (three fields, one
  view, one row, made through Confluence itself) so the read coverage run can
  call them: do not delete it.
- Custom content is proven live against a custom content type that a Forge
  app declares (PR #46).
- Not proven live: classification levels and Guard Premium redaction (the
  owner chose not to start a Guard Premium trial).

## Review hot spots

- `ConfluenceExtract` and `ConfluenceEntities`: which kinds a scope marker
  lists in full (the platform deletes what a listed kind no longer holds),
  the scope and parents of each kind, what `Entity.access` names. `PassRecorder`
  in the tests stands in for the platform core: it fingerprints each envelope
  and records it into the real ledger. `ConfluenceThroughCoreTest` runs the
  core process itself, with the OKF sink behind it.
- `ConfluenceCrawler.readOne` and `ConfluenceFetch`: a fetched entity must
  be the envelope a pass sends (same payload, scope and parents), or the
  platform sees a new revision each time the two paths alternate. Discover's
  space envelope has the same rule.
- `ConfluenceEntities.revision`: the revision of an envelope is a digest of
  its deterministic bytes, so a payload must be packed with `pack` there,
  and a field added to what the digest leaves out changes every revision.
- `ConfluenceWrite`: a receipt's revision must be the one the next pass
  sends (the platform drops its own echo by it), so it comes from a read
  after the write, never from the write's response. An UPDATE must keep
  what the patch leaves unset, and `expected_revision_id` is checked before
  any call that writes. A patch field that names the target or the parent
  must be empty or the same id.
- `WriteStream` (grpc-server-support): frames arrive on one thread and writes run on
  others; a chunk must never wait on a write that waits on a later frame.
- `ConfluenceWatch`: an event leaves the Forge queue only after an ack
  covers the last frame it produced, and an event waiting for its ack is
  not sent twice on one stream. The changes of an event must be the
  envelopes a pass sends (`EventResolver` with the pass envelope, the
  conversion of `ConfluenceExtract.change`). Frames come from the worker
  thread and acks from the caller's; the terminal call is made once.
- `ConfluenceActions`: an action runs the rpc's own handler on the calling
  thread and turns each response into a `result` frame; the handler's
  failure reaches the dispatch through `ConfluenceHandlers.FAILURE_TAP`,
  which is how 401 and 429 get the contract's reasons. A rpc that changes
  Confluence must have a changing `rpc_role` kind (a test pins those rpcs to
  `ConfluenceWriteRoutes`), or it is declared as an action that reads.
  An action that changes Confluence sends the rpc's result and then a
  receipt whose revision comes from a read after the rpc (`ConfluenceWrite.receiptOf`),
  never from the rpc's response; `WRITES` must name every entity the rpc
  wrote that `Fetch` reads by id, also one the rpc is not named for
  (`CreateInlineComment` names the page it marks; `LiveActionProof` reads
  every page and blog post of its run again after each action and fails on
  one that changed with no receipt), and a rpc is of kind `RPC_KIND_NO_ENTITY` only when
  nothing it writes is in an entity envelope. `ActionShadow` never makes a
  changing call again.
  On the platform path the native id of a property names its owner
  (`ConfluenceEntities.nativeId`; the crawler's record ids stay bare), and
  `ConfluenceCrawler.readOne` reads a label or a property through that
  owner. A label or content property action looks its item's kind up
  before the rpc (`ConfluenceActions.named`) and is refused for a kind
  whose labels and properties no pass reads.
  An rpc of kind `RPC_KIND_ACCESS` rewrites access control: its
  receipts are the difference between two reads of the owner's access
  entities (`ConfluenceFetch.access`, which runs
  `ConfluenceCrawler.readAccess`), one before the rpc and one after, so
  the request must name its owner (`ConfluenceActions.accessOwner`).
  `delete_group` reads the members of the group before the rpc
  (`ConfluenceFetch.group`) and names each in a receipt: Confluence serves
  a group and its members late after a write (the live change recordings
  show a deleted group read once more, and an added member not listed at
  first), so a read after the rpc cannot tell what changed.
  An rpc of kind `RPC_KIND_TASK` answers the id of a background
  task: `ConfluenceTreeAction` reads the pages the request names and
  lists what is under them before the rpc, waits for the task
  (`ConfluenceLimits.actionTaskWait`), and then reads each item again:
  the receipts are what is gone, moved, archived or new. Every frame of
  such an action is sent after the task has ended, and a task that has
  not ended in time or ended with errors sends none.
  An rpc whose `rpc_role` sets `deletes_tree_item` deletes one item of the content
  tree, and Confluence moves what is right under it up (seen live for a
  page): `ConfluenceTreeAction` lists what is under the item before the
  rpc and reads after it what was right under it, and what was under an
  item that is gone. An rpc that deletes an item of the content tree
  sets `deletes_tree_item`.
  An rpc of kind `RPC_KIND_TRANSITION` rewrites the access control
  of many spaces in a task: `ConfluenceActions.transitionOwners` names
  the spaces of the connection the request selects, the service reads
  their access control, `ConfluenceTransition` waits for the task, and
  the receipts are the difference of a second read, as for `RPC_KIND_ACCESS`.
  The client of a connection is set with `forgeAppOnly`: it sends app
  property calls through the Forge app the connection names and refuses
  them without one, and never takes the app of the process environment,
  which may be installed on another site.

- `ConfluenceCrawler`: cursor choice, subtree errors, ACL chain reads,
  `Reconcile` after a full sweep (issues #35, #38, #39, #40).
- `ConfluenceClient`: paging on 3xx and empty bodies (#43), retry rules
  (which answers are sent again, and only for a GET, PUT or DELETE; the 409
  of Confluence's storage is told from a version conflict by its wording).
- The `*Handlers` classes' request validation against what the response
  type can hold (#41).
- `ForgeEventQueue` and `ConfluenceChangeGrpcService`: ack only after
  emit, coalescing, events Forge never sends (#31, #32), which failed
  re-reads are sent unresolved and acknowledged (#57), retries of the
  others with backoff and a cap (`RereadRetry`, #65), one collector per
  queue.
- `RecordingScrubber`: anything that could leak tenant data.
