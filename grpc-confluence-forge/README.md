# grpc-confluence-forge

A Forge app that queues Confluence product events so `grpc-confluence` can
collect them, and forwards app property calls made as the app. It has no UI. Each event is written to
Forge storage (`@forge/kvs`, kept 7 days) with only the fields `ForgeEventQueue` reads (about 330 bytes
instead of about 2.4 KB): every take reads each queued event again, and KVS reads are metered. The
`event-queue` web trigger lets
the connector take the oldest events and acknowledge them once handled.
`ConnectorService.WatchChanges` drains it (see `ForgeEventQueue`).

## Queue protocol

`POST` to the web trigger URL with header `x-pipestream-queue-secret`:

* `{"action":"take","max":100}` answers `{"events":[{"key":"evt:...","event":{...}}]}`, oldest first, without removing anything.
* `{"action":"ack","keys":["evt:..."]}` removes those events.

* `{"action":"take","max":100}` also answers each event's `expireTime`.

## One collector per queue

`take` removes nothing, and `ack` removes for everyone. Two collectors that
take before either acknowledges both get an event; once one has acknowledged
it, the other never sees it. An `ack` of a key that is already gone is
accepted. Run one `WatchChanges` stream per queue; a second environment of
the app has its own queue.

## Expiry

An event nobody collects is dropped 7 days after it was stored. Forge removes
expired entries up to 48 hours late and may still answer them until then, so
an event can be delivered up to 9 days after it was stored. The live change
run fails when it finds an older event in the queue.

## App API forwarding

`POST` to the `app-api` web trigger URL with the same header and
`{"method":...,"path":...,"body":<json or null>}`. It calls Confluence as the app and
answers `{"status":<int>,"body":<json or null>}`. Allowed:

* `GET`, `PUT`, `DELETE` on `/wiki/api/v2/app/properties[/{key}][?query]`
* `GET`, `POST`, `PUT`, `DELETE` on `/wiki/api/v2/custom-content[/{id}][?query]`

Other methods and paths get a 400.

## Custom content type

The `pipestream-record` module defines a custom content type (storage body, in spaces and
pages). Its type id is `forge:<app id>:<environment id>:pipestream-record`.

## Deploy (once per site)

With Forge CLI 16 or later:

```sh
npm install
forge register                     # writes the real app id into manifest.yml
forge variables set --encrypt QUEUE_SECRET   # prompts for it; --read-secret-value reads stdin
forge deploy -e development
forge install -e development --product confluence --site <site>.atlassian.net
forge webtrigger                   # prints the queue and app-api URLs
```

Use `-e production` on each command for the production environment. Each
environment has its own queue, secret, web trigger URLs and custom content
type id. The CI job `live-confluence-changes` deploys the environment its
`forge_environment` input names; both are installed on the test site. The
job reads custom content of the environment's type through the `app-api`
trigger, with the environment ids kept in `ci.yml`.

Then start `grpc-confluence` with `CONFLUENCE_FORGE_QUEUE_URL` set to that URL
and `CONFLUENCE_FORGE_QUEUE_SECRET` set to the same secret.

## Scopes

`write:confluence-content` and `write:confluence-space` are required by Forge
to receive trashed/deleted events, and `write:confluence-space` also for
`permissions_updated:space:V2`; the app makes no content or space writes.
`read:app-data:confluence` and `write:app-data:confluence` cover the app
property forwarding.

## Labels

The app subscribes to `avi:confluence:added:label` and
`avi:confluence:removed:label`, which the Forge events reference lists with
the scopes `read:confluence-content.summary` and
`read:confluence-space.summary` (both held). A label change moves no content
version and no CQL `lastmodified`, so no pass from a cursor finds it; these events
are the only signal. The server re-reads the labelled page or blog post on
each, and sends a removed label as a delete of its record. Both were
delivered on the test site (live change run 47829155301).

The event-to-scope map of `@forge/manifest` 13.10.0, which `forge lint` and
`forge deploy` check triggers against, does not list the label events, the
whiteboard, database, folder and Smart Link `created`, `moved` and `copied`
events, `initialized:page`, `published:page` or
`permissions_updated:space:V2`; `@forge/manifest` asks no scope for an event
it does not map. For those events `src/manifest.test.js` is the only check
of the name and the scopes, against its copy of the reference's table.

## Whiteboards, databases, folders and Smart Links

The app subscribes to `created`, `moved` and `copied` of `whiteboard`,
`database`, `folder` and `embed` (Smart Links), and to
`permissions_updated` of the first three (and of `embed`, which
`@forge/manifest` maps although the reference does not list it). The server
re-reads the item on each. Forge has no `updated`, `trashed` or `deleted`
event for any of them: their deletes reach the platform only with a full
pass, after which the platform deletes what the pass no longer sent.

Delivered on the test site (live change run 47829155301): `created` and
`permissions_updated` of a folder, a whiteboard and a database, and
`created` of a Smart Link. Not seen: `permissions_updated:embed` (no live
step yet) and every `moved` and `copied` event (no REST route moves or
copies these items).

## Live docs

`avi:confluence:initialized:page` (a live doc was created),
`started:page` and `snapshotted:page` (an editing session ended) and
`published:page` (converted to a page) are subscribed. Other page events
of a live doc carry `subType: "live"`, which the server keeps in
`ConfluenceEvent.content_sub_type`. Each is resolved by re-reading the page.

A live doc created through REST fires `initialized:page` and
`started:page` at the same time, both with `subType: "live"`, and no
`created:page` (live change run 47829155301). `snapshotted` and
`published` need an editing session and have not been seen.

## Space permissions

`avi:confluence:permissions_updated:space:V2` is subscribed; the server
re-reads the space with its permission and role assignments. The reference
asks `write:confluence-space` for it (held).

Seen on the test site when a space is deleted, just before
`deleted:space:V2` (live change run 47829155301). Creating a space fires
none, and setting a role assignment the space already holds queued none in
three minutes. Moving a principal of a space to another role queued none
in three minutes either (live change run 47843889246).

## Events the reference does not list

`permissions_updated:attachment`, `permissions_updated:comment` and
`permissions_updated:embed` are not in the Forge events reference but are
in the event-to-scope map of `@forge/manifest`, so Forge accepts them; they
stay subscribed (issue #32 tracks events Forge never sends).

## Test

```sh
npm test
```

Besides the queue, `src/manifest.test.js` validates `manifest.yml` with
`@forge/manifest` (full and product trigger validation) and checks that
every subscribed event is in the Forge events reference (or the
`@forge/manifest` event map) and that the manifest holds the scopes the
reference names for it.
