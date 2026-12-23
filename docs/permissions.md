# Permissions the service user needs

The least privilege each rpc needs in Confluence Cloud, and how each row is
known. Update this file in the same pull request that adds an rpc or changes
what the service user must hold; `PermissionsDocTest` fails the build when an
rpc is not named here.

Live runs use an account that is an organization and site admin, on the Free
plan until 2026-11-22 and on a Premium trial after. On 2026-12-07 the read
coverage and the write suite also ran with a second account that is no admin:
it is in no admin group, holds no `administer` operation on the site, and on
the test space holds `read` and the `create` operations for pages, blog
posts, comments and attachments. It wrote only to content it had created. A
view-only role was not tried. So:

- **Passed as admin**: the rpc passed in a live run with that account. That a
  lesser account is enough is Atlassian's documented requirement (the "Needs"
  column) and is not proven.
- **Passed as non-admin**: the rpc passed with the second account. Reads: run
  47849848415, with the same outcome as the admin at the same commit (run
  47850286600). Writes: runs 47852037718 and
  47871955555. The rpcs added on 2026-12-07: read run 47873232308 and that
  second write run.
- **Proven**: the limit itself was seen live (a refusal on one plan or
  credential, a pass on another).
- **Not run**: never called against a real site.

Last checked against the test site: 2026-12-23 (scoped token); 2026-12-07 otherwise.

## The service user

An Atlassian account with Confluence product access, and an API token for it
(`CONFLUENCE_EMAIL`, `CONFLUENCE_API_TOKEN`; HTTP Basic). The token can do
whatever the account can do, so least privilege is set on the account: its
space roles (or classic space permissions), its global permissions and
whether it is an admin. A scoped API token was tried with the non-admin
account (next section); OAuth and Atlassian service accounts were not tried.

### Scoped API token

A scoped token works only through the API gateway,
`https://api.atlassian.com/ex/confluence/{cloudId}/wiki`
(`CONFLUENCE_API_BASE_URL`, or `ConnectorSettings.api_base_url`); the site
host answers it 401. A route whose scope the token was not granted answers
401 "Unauthorized; scope does not match": the connector maps that to
`PERMISSION_DENIED` (not `UNAUTHENTICATED`), and an `Extract` pass sends an
`EntityError` for the whiteboard, database, folder or Smart Link it cannot
read and goes on with the rest of the space.

Tried on 2026-12-21 with the non-admin account and a token of 50 scopes: the
classic `read:confluence-content.all`, `read:confluence-content.permission`,
`read:confluence-groups`, `read:confluence-props`,
`read:confluence-space.summary`, `read:confluence-user`,
`write:confluence-content`, `write:confluence-file`, `write:confluence-props`
and `search:confluence`; read, write and delete for pages, blog posts,
attachments, comments, custom content, whiteboards and folders; read and
write for content properties, space properties, labels, content
restrictions and tasks; read for content permissions, spaces, space details,
space permissions, content details, content metadata, hierarchical content,
groups and users. Left out on purpose: embed, database, inline task,
configuration, analytics and space write or admin scopes.

- Read coverage (run 50727188311): 144 calls passed. Refused with this
  token and passed with a classic token of the same account:
  `CheckAccessByEmail`, `GetContentViewers`, `GetContentViews`,
  `GetDatabase`, `ListDatabaseFields`, `ListDatabaseEntries`,
  `ListDatabaseViews`, `GetLookAndFeelSettings`, `GetSpaceRoleMode`,
  `GetSystemInfo`, `GetWatchStatus`, `ListBlueprintTemplates`,
  `ListClassificationLevels`, `ListContentTemplates`, `ListContentWatches`,
  `ListCustomContentStates`, `ListSpaceWatches`, `ListThemes`,
  `ListUserPropertyKeys`. `ListRelationSources` and `ListRelationTargets`
  answer `PERMISSION_DENIED` in place of the 501 (`UNIMPLEMENTED`) Confluence
  answers the classic token for the list of favourites. `GetAdminKey`,
  `GetDataPolicyMetadata`, `GetGlobalTheme`,
  `ListSpacePermissionTransitionCombinations` and
  `GetSpacePermissionTransitionTask` answer `PERMISSION_DENIED` in place of
  `NOT_FOUND`. With the change above, three `Extract` passes of the test
  space and the `Fetch` checks pass, the database being one `EntityError`
  (run 50730516897).
- 2026-12-23, the connector platform as this account (read coverage run
  51259187499, write and ACL run 51256181479): every `ConnectorService` rpc
  but `WatchChanges` passed (rows of "By rpc"). A scope the token lacks is
  `PERMISSION_DENIED` for the rpc and its action alike; the calls refused that
  way are the ones below, which the tests list in `ScopeLeftOut`.
- Writes (run 50727589766): 58 steps passed. Refused for a missing scope:
  `AddWatcher`, `RemoveWatcher`, `CreateDatabase`, `CreateSmartLink`,
  `CreateRelation`, `CreateSpaceProperty`, `CreateUserProperty`, and
  `CreateSpace` in the access control run. In that run the same refusals
  through `InvokeAction` (`create_database`, `create_smart_link`) still
  ended `UNAUTHENTICATED`; actions map them to `PERMISSION_DENIED` since. The refusals of the non-admin
  account itself are as with a classic token (purge, `DeleteContentVersion`,
  `GetContentStateSettings`, `CheckContentPermission` of another user).

Smallest account for each use (Atlassian's requirement, not proven with a
lesser account):

| Use | Account | Plan |
|---|---|---|
| Index content | Product access; view on each space. Passed with the non-admin account | Any (passed on Free and Premium) |
| Index content with its access control | The same. It only sees restricted content it is named on; to see all of it, an organization or site admin with the admin key on | Admin key: Premium (passed there; Free and Standard not tried) |
| Write content | Add, edit and delete for each content type on the space; space admin to purge. Passed with the non-admin account on its own content, the purge refused | Any (passed on Free and Premium) |
| Write restrictions | Edit on the content, or space admin. Passed with the non-admin account on its own page | Standard or higher (proven refused on Free, pass on Premium; Standard assumed) |
| Spaces, space roles, groups | Organization or site admin | Passed on Premium; other plans not tried |
| Change stream | The Forge app, installed by a site admin | Passed on Premium; other plans not tried |

## By rpc

| rpcs | Needs | How it is known |
|---|---|---|
| `StreamSpaces`, `GetSpace`, `GetPage`, `GetBlogPost`, `ListPages`, `ListBlogPosts`, `GetAttachment`, `ListAttachments`, `DownloadAttachment`, `DownloadAttachmentThumbnail`, `ListComments`, `GetComment`, `ListCustomContent`, `GetCustomContent`, `GetWhiteboard`, `GetDatabase`, `GetFolder`, `GetSmartLink`, `ListChildren`, `ListDescendants`, `ListAncestors`, `ListLabels`, `ListVersions`, `GetVersion`, `ListLikes`, `GetLikeCount`, `ListOperations`, `ListTasks`, `GetTask`, `ListContentProperties`, `GetContentProperty`, `ListSpaceProperties`, `GetSpaceProperty`, `ResolveContentTypes`, `GetLongRunningTask` | Product access and view on the space; view on the content where it is restricted | Passed as non-admin (`ci` workflow, `run_live_coverage` with `live_minimal_account`), except `GetBlogPost`, an inline `GetComment`, `ListCustomContent`, `GetCustomContent`, `GetWhiteboard`, `GetFolder`, `GetSmartLink` and `GetSpaceProperty`: the coverage run finds none on the site, so they passed as admin only, in the write suite. `GetLongRunningTask` was only called with an unknown id. Proven: a page in the trash is `NOT_FOUND` for the non-admin, also one it trashed itself (`GetPage` with the trashed status, run 47871955555); the admin reads it |
| `ListDatabaseFields`, `ListDatabaseEntries`, `ListDatabaseViews`, `GetDatabaseEntry` | The same | Passed as non-admin on a database with fields, a view and a row. Confluence answers `404 DATABASE_NOT_FOUND` on these routes for a database created with `CreateDatabase`, still a minute later (runs 46047429351, 46047937322) |
| `GetRestrictionState`, `ListContentPermissions`, `ListSpacePermissions`, `ListSpacePermissionAssignments`, `ListSpaceRoles`, `GetSpaceRole`, `ListSpaceRoleAssignments`, `GetSpaceRoleMode`, `GetContentAccess`, `ListGroups`, `GetGroup`, `ListGroupMembers`, `ListUserGroups`, `CheckAccessByEmail` | Product access; view on the space or content read | Passed as non-admin, except `GetGroup`, `ListGroupMembers` and `ListUserGroups`, which the coverage run does not reach and which passed as admin (access control suite, recorded) |
| `ConnectorService`: `Extract` (group directory) | Product access to list the site's groups (`GET /rest/api/group`); without it the pass still emits the groups a permission names | `ListGroups` passed as non-admin. The group directory pass itself was not run with it |
| `BatchGetUsers` | Product access and permission to view user profiles | Passed as non-admin |
| `CheckContentPermission` | Product access for the caller's own access; Confluence administrator to check another user or a group | Proven: a check of another user passes as admin and is refused for the non-admin account (`PERMISSION_DENIED`) |
| `CreatePage`, `UpdatePage`, `UpdatePageTitle`, `DeletePage`, `CopyPage`, `CopyPageHierarchy`, `CreateBlogPost`, `UpdateBlogPost`, `DeleteBlogPost`, `CreateFooterComment`, `UpdateFooterComment`, `DeleteFooterComment`, `CreateInlineComment`, `UpdateInlineComment`, `DeleteInlineComment`, `CreateDatabase`, `DeleteDatabase`, `CreateFolder`, `DeleteFolder`, `CreateWhiteboard`, `DeleteWhiteboard`, `CreateSmartLink`, `DeleteSmartLink`, `UploadAttachment`, `DeleteAttachment`, `UpdateTask`, `CreateContentProperty`, `UpdateContentProperty`, `DeleteContentProperty`, `AddLabels`, `RemoveLabel`, `Mutate` | View on the space plus add, edit or delete for that content type; a purge also needs `manage/content` on the space | Passed as non-admin on content the account created, except `CopyPage` and `CopyPageHierarchy`, which that run does not reach and which passed as admin (recorded). Proven: with `purge` set, `DeletePage`, `DeleteBlogPost` and `DeleteAttachment` are refused for the non-admin (`NOT_FOUND`) and the content stays in the trash; they pass as admin |
| `ArchivePages` | Archive permission on the space | Passed as admin |
| `CreateCustomContent`, `UpdateCustomContent`, `DeleteCustomContent` | The same as other content, and a custom content type that an installed app declares (`grpc-confluence-forge` declares one) | Passed as admin with the Forge type |
| `AddContentPermissions`, `SetContentPermissions`, `DeleteContentPermissions`, `SetRestrictionState` | Edit on the content, or space admin. Standard plan or higher | Proven: refused on Free, pass on Premium. Passed as non-admin on a page the account created |
| `CreateSpaceProperty`, `UpdateSpaceProperty`, `DeleteSpaceProperty`, `DeleteSpace` | Space admin | Passed as admin. Proven: `CreateSpaceProperty` is refused for the non-admin (`NOT_FOUND`) |
| `SetSpaceRoleAssignments` | Permission to manage roles in the space | Passed as admin (Premium) |
| `CreateSpace` | The "create spaces" global permission | Passed as admin |
| `CreateSpaceRole`, `UpdateSpaceRole`, `DeleteSpaceRole` | Organization or site admin | Passed as admin (Premium) |
| `GetAdminKey`, `EnableAdminKey`, `DisableAdminKey` | Organization or site admin | Passed as admin (Premium) |
| `CreateGroup`, `DeleteGroup`, `AddGroupMember`, `RemoveGroupMember` | Site admin | Passed as admin (change suite, recorded) |
| `ListSpacePermissionTransitionCombinations`, `GetSpacePermissionTransitionTask` | Confluence administrator | Proven for the list: it passes as admin and answers `NOT_FOUND` for the non-admin account. The task read was only called with an unknown id (`NOT_FOUND`) |
| `GenerateSpacePermissionTransitionCombinations`, `BulkAssignSpaceRoles`, `BulkRemoveSpaceAccess` | Confluence administrator | Cannot be proven on this site: it is on space roles. As admin (runs 49170039982, 49171411426) Generate answers `NOT_FOUND` and the list of combinations is empty, so the bulk calls have no combination to name and were not run |
| `InviteByEmail` | Product access | Not run: it sends real mail |
| `ListClassificationLevels`, `GetClassificationLevel` | Product access; view on the content | The list passed as non-admin and is empty: the test site defines no levels, so `GetClassificationLevel` answers `NOT_FOUND` |
| `SetContentClassificationLevel`, `ResetContentClassificationLevel` | Edit on the content. Levels exist only with Atlassian Guard Premium | Not run |
| `UpdateSpaceDefaultClassificationLevel`, `DeleteSpaceDefaultClassificationLevel` | `manage/space` on the space. Atlassian Guard Premium | Not run |
| `RedactPage`, `RedactBlogPost` | Edit on the content. Atlassian Guard Premium | Not run |
| `ListAppProperties`, `GetAppProperty`, `SetAppProperty`, `DeleteAppProperty` | A Forge app: Confluence serves them to apps only. They go through the `app-api` trigger of `grpc-confluence-forge` (`CONFLUENCE_FORGE_APP_URL`, `CONFLUENCE_FORGE_APP_SECRET`) | Proven: passed through the app, `PERMISSION_DENIED` with the token alone (run 46045053396) |
| `ListDataPolicySpaces`, `GetDataPolicyMetadata` | An app credential; no route for an API token | Proven: refused with the token (`NOT_FOUND`, run 46045053396). Not served today |
| `SearchContent` | Product access (OAuth scope `search:confluence`). Confluence answers only the content the account can view | Passed as non-admin, and as admin in the change suite (recorded; run 47829155301) |
| `SearchUsers` | Product access (OAuth scope `read:content-details:confluence`); some profile fields stay empty under the users' privacy settings | Passed as non-admin, and as admin in the change suite (recorded; run 47829155301) |
| `GetContentState`, `GetAvailableContentStates`, `ListSpaceContentStates`, `ListContentWithState`, `ListCustomContentStates` | Product access and view on the content or space; edit on the content for `GetAvailableContentStates` (as Confluence documents it) | Passed as admin (read coverage run 47849929967). Passed as non-admin |
| `GetContentStateSettings` | Space admin (as Confluence documents it) | Proven: passes as admin (read coverage run 47849929967), refused for the non-admin (`PERMISSION_DENIED`) |
| `SetContentState`, `RemoveContentState` | Edit on the content; the space must allow the state | Passed as admin (run 47842370199, recorded). Confluence refuses a removal that names no `status` (400), so `target` is required. Passed as non-admin on a page the account created |
| `GetSpaceSettings` | View on the space | Passed as admin (read coverage run 47849929967). Passed as non-admin |
| `UpdateSpace`, `UpdateSpaceSettings`, `AddSpaceLabels`, `RemoveSpaceLabel` | Space admin | Passed as admin on the run's own space (run 47842370199, recorded) |
| `AddSpacePermission`, `RemoveSpacePermission` | Space admin, as a user: Confluence refuses these routes to apps, also when they act for a user | Not proven: the test site is on space roles and refuses the removal as admin (400 `InvalidRbacOperationException`, runs 47840252611 and 47842370199), so the add that puts the permission back never ran |
| `SetSpaceCustomContentPermissions` | An app credential: Confluence serves this route to the app that owns the custom content types only, so the service user is refused | Proven refused with the service user's token (400, run 47840252611). Not run with an app credential |
| `MovePage` | Move on the page (edit on the page and its new parent) | Passed as admin (runs 47842370199 and 47843889246, recorded). Passed as non-admin on pages the account created |
| `DeletePageTree` | Delete on the pages of the tree | Passed as admin (run 47842370199, recorded). As non-admin the account's own tree went to the trash (seen there as admin), but the run could not read it back: the trash is `NOT_FOUND` for the non-admin (run 47871955555) |
| `RestoreContentVersion`, `UpdateAttachmentProperties` | Edit on the content | Passed as admin (run 47842370199, recorded). Passed as non-admin on content the account created |
| `DeleteContentVersion` | Space admin: Confluence asks for "manage all content in space" | Proven: passes as admin (run 47842370199, recorded), refused for the non-admin on its own page (`INVALID_ARGUMENT`, Confluence 400) |
| `SearchGroups`, `ListLongRunningTasks`, `GetAnonymousUser` | Product access | Passed as admin (read coverage run 47849929967). Passed as non-admin |
| `GetWatchStatus`, `AddWatcher`, `RemoveWatcher` | Product access, and view on the content or space watched; naming another user in `account_id` needs the Confluence administrator permission (as Confluence documents it) | Passed as admin for the caller's own watches on a page, a label and a space (runs 47855790445 and 47860849844, recorded). Not run for another user. Passed as non-admin for its own watches |
| `ListContentWatches`, `ListSpaceWatches` | Product access (as Confluence documents it) | Passed as admin (read coverage run 47867195372). Passed as non-admin |
| `ListContentTemplates`, `ListBlueprintTemplates`, `GetContentTemplate` | View on the space for its templates; product access for the global ones | Passed as admin (read coverage run 47867195372). Passed as non-admin |
| `CreateContentTemplate`, `UpdateContentTemplate`, `DeleteContentTemplate` | Space admin for a template of a space; the Confluence administrator permission for a global one | Passed as admin for a template of the run's own space (runs 47855790445 and 47860849844, recorded). Not run for a global template |
| `ListRelationTargets`, `ListRelationSources`, `GetRelation`, `DeleteRelation` | View on the source and the target of the relation (as Confluence documents it) | `GetRelation` and `DeleteRelation` passed as admin for a `favourite` of the caller (runs 47855790445 and 47860849844, recorded). The two lists are not proven: Confluence Cloud answers 501 for the list of favourites (`UNIMPLEMENTED`, read coverage run 47867195372), and no other relation was tried. `DeleteRelation` passed as non-admin; the two lists answer the same 501 for it |
| `CreateRelation` | Product access (as Confluence documents it) | Passed as admin for a `favourite` of the caller (runs 47855790445 and 47860849844, recorded). Passed as non-admin |
| `ListUserPropertyKeys`, `GetUserProperty`, `CreateUserProperty`, `UpdateUserProperty`, `DeleteUserProperty` | Product access | Passed as admin for the caller's own properties (runs 47855790445 and 47860849844, recorded). `ListUserPropertyKeys`, `CreateUserProperty`, `UpdateUserProperty` and `DeleteUserProperty` passed as non-admin for its own properties |
| `PublishBlueprintDraft` | View on the draft and add on the space | Passed as admin through both routes on a draft page (runs 47855790445 and 47860849844, recorded). Passed as non-admin through both routes |
| `ListAuditRecords`, `ListRecentAuditRecords`, `ExportAuditRecords`, `GetAuditRetentionPeriod` | The Confluence administrator permission | Proven: they pass as admin (read coverage run 47867195372) and are refused for the non-admin (`PERMISSION_DENIED`) |
| `SetAuditRetentionPeriod`, `CreateAuditRecord` | The Confluence administrator permission. Both change the whole site: the retention period is one site setting, and an audit record cannot be removed | Passed as admin (runs 47889099281 and 47891661887, recorded): the retention period was set to the value it had, and one record of each run was created and found in the audit log. Not run as non-admin |
| `ListThemes`, `GetGlobalTheme`, `GetTheme`, `GetSystemInfo` | Product access | `ListThemes` and `GetSystemInfo` passed as admin (read coverage run 47867195372). The test site has no theme: the list is empty, `GetGlobalTheme` answers `NOT_FOUND` and `GetTheme` had no key to read. `ListThemes` and `GetSystemInfo` passed as non-admin |
| `GetSpaceTheme`, `GetLookAndFeelSettings` | View on the space named; product access for the site's own settings | `GetLookAndFeelSettings` passed as admin for the site and for a space (read coverage run 47867195372). `GetSpaceTheme` answers `NOT_FOUND`: the test site has no theme. `GetLookAndFeelSettings` passed as non-admin for both |
| `SetSpaceTheme`, `ResetSpaceTheme`, `SelectLookAndFeel` | Space admin | Not proven: the test site has no theme. `SetSpaceTheme` had none to set, `ResetSpaceTheme` answers 404 ("does not have a Theme set"), and `SelectLookAndFeel` passed for the global settings and was refused for the custom ones (409 "There is no theme set"; run 47860849844, recorded) |
| `UpdateCustomLookAndFeel`, `ResetCustomLookAndFeel` | Space admin for a space; the Confluence administrator permission for the site | Passed as admin on the run's own space (runs 47855790445 and 47860849844, recorded). Not run for the site's own settings |
| `StartBodyConversion`, `GetBodyConversion`, `StartBodyConversions`, `BatchGetBodyConversions` | Product access, and view on the content or space a conversion names as its context | Passed as admin (runs 47855790445 and 47860849844, recorded; with expansions, read coverage run 47867195372). Passed as non-admin |
| `GetMacroBody`, `ConvertMacroBody`, `StartMacroBodyConversion` | View on the content that holds the macro | Passed as admin (runs 47855790445 and 47860849844, recorded). Passed as non-admin on a page the account created |
| `GetContentViews`, `GetContentViewers` | View on the content (as Confluence documents it) | Passed as admin (read coverage run 47867195372). Passed as non-admin |
| `ConnectorService` of the connector platform (`ai.pipestream.integration.v1`): `Describe`, `Probe`, `Discover` | `Describe` reads nothing. `Probe` reads the caller (`GET /rest/api/user/current`) and the first spaces; `Discover` reads what `StreamSpaces` reads: product access and view on the space | Run as admin through the platform's catalog by the live smoke (`ConfluenceLiveSmokeIT`, each CI run that has the site's credentials). Passed as non-admin with the scoped token through the API gateway (live smoke of run 51256181479) |
| `ConnectorService`: `Extract` | What the crawl reads: product access and view on each space for the content; with `include_security` also the permission, restriction and ancestor routes of the crawl, where a refusal marks the owner `UNAVAILABLE` and does not fail the pass; product access to list the group directory | Passed as admin: three passes of the test space with security, recorded into the platform's ledger (a full pass, a second full pass that wrote and deleted no row, a pass from the first one's cursors; read coverage run 47946270788). A blog post, an inline comment, a folder, a whiteboard and a Smart Link, which the site holds only while a write run has made them, were extracted in live write run 47954434452. Passed as non-admin with the scoped token (read coverage run 51259187499): the same three passes; the database, whose scope the token lacks, was one `EntityError` and the space still listed its content kinds in full, leaving out the tree, the database records and the access controls. A pass from a cursor with security sent the access chain, the restriction state and the permissions of a restricted page, the space grants, the caller's group and its members (ACL run 51256181479), the database left out the same way |
| `ConnectorService`: `Fetch` | View on the entity, and for a comment or an attachment on the item it is on (read to name its space); with `include_security` the permission, restriction and ancestor routes of the entity, where a refusal marks its access `UNAVAILABLE`; with `include_content` the attachment download | Passed as admin for a space, a page, a footer comment, an attachment and a database: each is the envelope the pass sent and a replay in the platform's ledger; the attachment's bytes arrive with their size and digest, and a lower `max_bytes` is refused (read coverage run 47950205180). A blog post, an inline comment, a folder, a whiteboard and a Smart Link, made and deleted by the run, passed the same check in live write run 47954434452. A label and a content property of a page and a property of the test space, read by id through their owner, were the entities of their receipts with the revisions a pass sent (live write run 48314808460). A `content_permission`, the `restriction_state` and the `access_chain` of a page, read by id through the permission, restriction and ancestor routes of the page, were the entities of their receipts, and a permission an action deleted was `NOT_FOUND` (live write run 48480920538). The `space_access`, a `space_permission_assignment` and a `space_role_assignment` of a space the run made, read by id through the permission and role assignment routes of the space, were the entities of their receipts, and the ones an action removed were `NOT_FOUND` (admin live write run 48485820137). A group and a member of it, made by the run and read by id (`/rest/api/group/by-id` and the member route of the group), were the entities of their receipts and the ones one pass with security sent (admin live write run 48572372849); a user by id: not run against the site. Passed as non-admin with the scoped token for a space, a page, a footer comment and an attachment with its bytes and the `max_bytes` refusal (read coverage run 51259187499), and for a blog post, an inline comment, a folder and a whiteboard made by the run (live write run 51256181479); the Smart Link was not made, its create refused for a scope the token lacks |
| `ConnectorService`: `Write` | What the `ConfluenceService` write it makes needs (the rows of the page, blog post, comment, attachment, whiteboard, database, folder, Smart Link, label, property, space and group writes above), and view on the target and the parent, which are read before the write and after it | Passed as admin (live write run 48052021666), through the Write stream alone in the test space: a page, a folder and a page under it in one stream (`parent_write_id`), a footer and an inline comment, a blog post, a whiteboard, a database, a Smart Link and an attachment from chunks were created; the page, both comments, the blog post and the attachment (new bytes, then its title) were changed; each was deleted in the modes its kind has. Every receipt carried the revision the next read sent, and one `Extract` pass sent the same revisions. A wrong digest, a stale `expected_revision_id`, a delete mode the kind lacks and a target that is gone were refused with the contract's reasons; a dry run and a patch that asks for what is stored changed nothing; a repeated idempotency key was answered with the first receipt. 43 steps, 41 writes, nothing left behind. Through Write as admin (live write run 49347296893, 55 steps, 50 writes): a label on the page, a property of the page and one of the test space were created, both properties changed with the key and version taken from the read, and all three deleted and no longer read; each receipt held the revision `Fetch` and one `Extract` pass sent, and a label delete in `DELETE_MODE_RECYCLE` was `WRITE_UNSUPPORTED`. A space, a group and its member through Write as admin (admin live write run 49361260076, 65 steps, 58 writes): a group was created under nothing, the caller added to it and removed, and the group deleted and no longer read; a space was created under nothing, renamed by its key with a new revision, refused in `DELETE_MODE_RECYCLE` (`WRITE_UNSUPPORTED`) and deleted, the write waiting for Confluence's task, and no longer read. Each receipt held the revision `Fetch` sent. Passed as non-admin with the scoped token (live write run 51256181479, 53 steps, 51 writes): the steps of the plain run passed, except the creates of a database, a Smart Link and a property of the space, refused for a scope the token lacks (`ScopeLeftOut` in the tests), and the purges, refused to the account (`AdminOnly`), which leave the run's items in the trash; the pass after the writes listed `comment` in full |
| `ConnectorService`: `WatchChanges` | What `Extract` needs for its passes, with what `SearchContent` needs for the CQL step of each pass (`GET /rest/api/search`, `GET /rest/api/user/current`); for an event, what `Fetch` needs for the object it names. The Forge app's event queue is named by the connection (`ConnectorSettings.forge_queue_url`, `ConnectorSecrets.forge_queue_secret`) | Passed as admin (live change run 48078733074, second attempt, development environment of the Forge app), in the test space, with the real Forge queue: a watch with no cursor started with a full pass, recorded into the platform's ledger; a page made through `Write` arrived as the change of its Forge event with the revision of the Write receipt, the envelope `Fetch` reads; the event stayed in the Forge queue until its frames were acknowledged and left it after the ack; a change of the page arrived the same way, and when the stream ended before its ack the event stayed queued and came again on a second stream, a replay in the ledger; that stream, opened with the cursors of the first pass, started with a pass from them that sent the changed page; the delete of the page arrived as a delete change; the caller's close ended the stream with `OK`. 16 steps, nothing left behind. Not run as non-admin: the live change run has no input for the non-admin account |
| `ConnectorService`: `InvokeAction` | What the rpc of `ConfluenceService` the action runs needs (its row above). The app property actions need the Forge app the connection names (`ConnectorSettings.forge_app_url`, `ConnectorSecrets.forge_app_secret`) | Passed as admin. The read coverage run made 91 of the 107 actions again after the direct calls of the rpcs (run 48112529864): 84 answered the same bytes, 5 differed only in fields that change between two calls (a search's duration, the time of a user search result, the ids of new conversion tasks, the state of a running conversion), and `list_app_properties` and `get_app_property` were `FAILED_PRECONDITION` for a connection that names no app. Those two answered what the rpcs answer through the real Forge app, for a property the run set and deleted and for a key that is not set (live change run 48127514805, development environment of the app). No call to compare with, so not run: `get_blog_post`, `list_custom_content`, `get_custom_content`, `get_whiteboard`, `get_folder`, `get_smart_link`, `get_space_property`, `get_group`, `list_group_members`, `list_user_groups`, `get_relation`, `get_user_property`, `get_theme`, `get_macro_body`, `convert_macro_body`, `start_macro_body_conversion`. The actions that change Confluence, as admin (live write runs 48170152460, 48173422120, 48178973261, 48185273214 and 48221867642): through the actions alone the run made, changed, moved, copied and deleted pages, a footer and an inline comment, a blog post, a folder, a whiteboard, a database, a Smart Link and the properties of an attachment, published a draft, and set, changed and deleted a user property of the caller: 31 of the first 46 actions, 40 steps. Each receipt held the revision `Fetch` sent right after, one `Extract` pass sent every written entity with that revision, a call repeated under its idempotency key made nothing, and no page or blog post changed without a receipt. Not run through their actions: `create_space`, `update_space`, the content template, audit, look and feel, theme and space settings actions (site-level writes, which the plain live write run does not make) and `redact_page` and `redact_blog_post` (Guard Premium). The six further actions `set_content_state`, `remove_content_state`, `restore_content_version`, `delete_content_version`, `create_relation` and `delete_relation` passed as admin (live write run 48231808371, all 47 steps, 37 of the 52 actions): each of the first four sent the receipt of the page with the revision `Fetch` sent right after, and a favourite of the caller was made and deleted with no receipt and no change of the page. The run before (48226170081) found that the delete of an old version gives the page another version number; the action sent no receipt for the page then and does now. The label and property actions passed as admin (live write run 48314808460, all 58 steps, 47 of the 64 actions): `add_labels` and `remove_label` on a page, the create, update and delete of a property of that page and of a property of the test space each sent the receipt of the label or property, with the revision `Fetch` and one `Extract` pass sent for it, and no page changed without a receipt; `add_space_labels` and `remove_space_label` answered their result alone and left the space as `Fetch` sends it. `set_app_property` and `delete_app_property` set and deleted a property through the real Forge app, each with its result alone, and were `FAILED_PRECONDITION` for a connection that names no app (live change run 48316682476, development environment of the app): 49 of the 64 actions run. The access control actions of a content item passed as admin (live write run 48480920538, all 64 steps, 51 of the 72 actions; 53 with the two app property actions): on a page of the run, `add_content_permissions`, `set_content_permissions`, `set_restriction_state` to edit restricted and back to open, and `delete_content_permissions` each sent a receipt for every access control entity the call changed or removed and for none other, each with the revision `Fetch` sent, and one `Extract` pass with security sent every one of them with the revision of its receipt. Seen in those runs: a page carries an update permission for the account that made it, so a grant of that permission changes nothing and sends its result alone (runs 48328369492, 48334597532); a grant of read to that account replaces its update permission, which gets a receipt as removed; Confluence refuses a state that restricts edits while the caller holds no update permission (`INVALID_ARGUMENT`, run 48343489910). `set_space_role_assignments` passed as admin in the admin live write run 48485820137 (all 68 steps, 53 of the 72 actions; 55 with the two app property actions): in a space the run made through `create_space`, whose receipt held the revision `Fetch` sent, taking one principal's role away sent the receipts of the role assignment and of the permission assignments that role gave as removed and of the `space_access` as changed (28 access control entities fewer), and setting the role again sent the receipts of them all with the revisions `Fetch` sent. The space was deleted through `DeleteSpace`. Not run against the site: `add_space_permission`, `remove_space_permission` and `set_space_custom_content_permissions`, whose rpcs the test site refuses (their rows above). The task and custom content actions passed as admin (live write run 48566878876 with the Forge app's custom content type, all 70 steps): `update_task` on a task of a page the run made sent the receipt of the page, with another revision than before and the one `Fetch` and one `Extract` pass sent; the create, update and delete of custom content on a page answered their result alone and left the page as it was. The group and space role actions passed as admin (admin live write run 48572372849, all 78 steps): `create_group` sent the receipt of the group, `add_group_member` the receipt of the member with the revision `Fetch` and one pass with security sent, `remove_group_member` the member's receipt with no revision, and `delete_group` the receipts of the group and of the member it had; Confluence served the removed member and the deleted group for about a second more and the added member at once. `create_space_role`, `update_space_role` and `delete_space_role` answered their result alone and the role was gone. 66 of the 83 actions have run against the site. The background task actions passed as admin (live write run 48660330641, all 78 steps): `copy_page_hierarchy` of a page with a page under it and one under that sent, once its task had ended, the receipt of each of the three copies with the revision `Fetch` sent (the task named 3 pages); `archive_pages` of the top copy sent the receipt of that page, read as archived, and of the page right under it, which Confluence moved up to the archived page's parent, and none for the page one level further down, which did not change; `delete_page_tree` sent a receipt with no revision for each of the three pages, which `Fetch` then read as in the trash. Each task ended within about two seconds. The run before (48634106529) found that `delete_page` of a page that has a page under it moves that page up to the page above and gives it another revision, with no receipt for it; in run 48660330641 the action sent the deleted page's receipt and the receipt of the page that moved up with the revision `Fetch` sent, and the page under that one kept its revision. `delete_space` passed as admin (admin live write run 48790592557, all 91 steps): for the space the run made through `create_space`, the action waited for the task, which ended in about two seconds, and sent the receipt of the space with no revision, and `Fetch` no longer found the space right after. Not run against the site: the delete of a folder, whiteboard, database or Smart Link that has items under it. 70 of the 87 actions have run against the site. As non-admin with the scoped token: the read coverage run made the reads again through their actions (run 51259187499), and each answered what its rpc answered, the refusals for a scope the token lacks included; the actions that change Confluence passed (live write run 51256181479, 70 steps, 97 actions), except `create_database`, `create_smart_link`, `create_space_property` and `create_user_property`, refused for a scope the token lacks |

## The Forge app

`grpc-confluence-forge` is installed on the site once by a site admin. It
holds these scopes (`manifest.yml`): `storage:app`,
`read:confluence-content.summary`, `read:confluence-content.all`,
`read:confluence-space.summary`, `read:confluence-user`,
`read:confluence-groups`, `write:confluence-content`,
`write:confluence-space`, `read:app-data:confluence`,
`write:app-data:confluence`, `read:custom-content:confluence`,
`write:custom-content:confluence`, `delete:custom-content:confluence`. A
scope change needs a new major version of the app and an upgrade of the
install. Whether each scope is needed was not tried one by one. The Forge
events reference asks `read:confluence-content.summary` for the whiteboard,
database, Smart Link, folder and live doc events, and
`read:confluence-space.summary` plus `write:confluence-space` for
`permissions_updated:space:V2`; all are held, so subscribing to them changed
no scope. `npm test` in `grpc-confluence-forge` checks the manifest with
`@forge/manifest` and checks every subscribed event's scopes against the
reference.

## Open

- Run on 2026-12-07 as a non-admin account that is a collaborator on the
  test space (`live_non_admin_token`, unscoped API token): the smoke passes,
  the read coverage answers 58 OK, and the write run passes 42 steps. Refused
  to that account: `CreateSpace` (403), `CheckContentPermission` for another
  user (403), `CreateSpaceProperty` (404) and the purge step of `DeletePage`
  and `DeleteBlogPost` (404; the trash step works). A viewer-only account is not
  yet run; a scoped API token was run on 2026-12-21 (see "Scoped API token").
- Through `CONFLUENCE_API_BASE_URL` on `api.atlassian.com` the same account
  gets the same answers. Attachment uploads through the gateway pass (2026-12-13,
  with and without a body length); attachment downloads go through the
  gateway since the download link is resolved under the API base URL.
- The reads and writes are proven with a non-admin account that can create
  content on the space. Not tried: an account with only a viewer role, a
  non-admin write to content another account created, and `ArchivePages`,
  `CopyPage`, `CopyPageHierarchy` and custom content as non-admin.
- Confluence answers the non-admin's refused `DeleteContentVersion` with a
  400, so the rpc answers `INVALID_ARGUMENT`, not `PERMISSION_DENIED`.
- An Atlassian service account and OAuth were not tried.
- The Premium trial of the test site ends about 2026-12-22. After that the
  restriction writes are refused again in live runs.
- Classification and redaction need Atlassian Guard Premium and stay
  unproven by the owner's choice.
