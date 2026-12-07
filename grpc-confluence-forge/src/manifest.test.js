import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const require = createRequire(import.meta.url);
const { FullValidationProcessor, ProductTriggerValidationProcessor } = require('@forge/manifest');
const { parse } = require('yaml');

const appDir = join(dirname(fileURLToPath(import.meta.url)), '..');
const manifestPath = join(appDir, 'manifest.yml');

const SUMMARY = 'read:confluence-content.summary';
const SPACE_SUMMARY = 'read:confluence-space.summary';

/**
 * The Confluence events of the Forge events reference
 * (https://developer.atlassian.com/platform/forge/events-reference/confluence/)
 * this app subscribes to, with the scopes the reference names for each.
 */
const REFERENCE = {
  'avi:confluence:created:page': [SUMMARY],
  'avi:confluence:updated:page': [SUMMARY],
  'avi:confluence:moved:page': [SUMMARY],
  'avi:confluence:copied:page': [SUMMARY],
  'avi:confluence:children_reordered:page': [SUMMARY],
  'avi:confluence:permissions_updated:page': [SUMMARY],
  'avi:confluence:trashed:page': [SUMMARY, 'write:confluence-content'],
  'avi:confluence:restored:page': [SUMMARY],
  'avi:confluence:deleted:page': [SUMMARY, 'write:confluence-content'],
  'avi:confluence:archived:page': [SUMMARY],
  'avi:confluence:unarchived:page': [SUMMARY],
  'avi:confluence:initialized:page': [SUMMARY],
  'avi:confluence:started:page': [SUMMARY],
  'avi:confluence:snapshotted:page': [SUMMARY],
  'avi:confluence:published:page': [SUMMARY],
  'avi:confluence:created:blogpost': [SUMMARY],
  'avi:confluence:updated:blogpost': [SUMMARY],
  'avi:confluence:permissions_updated:blogpost': [SUMMARY],
  'avi:confluence:trashed:blogpost': [SUMMARY, 'write:confluence-content'],
  'avi:confluence:restored:blogpost': [SUMMARY],
  'avi:confluence:deleted:blogpost': [SUMMARY, 'write:confluence-content'],
  'avi:confluence:created:whiteboard': [SUMMARY],
  'avi:confluence:moved:whiteboard': [SUMMARY],
  'avi:confluence:copied:whiteboard': [SUMMARY],
  'avi:confluence:permissions_updated:whiteboard': [SUMMARY],
  'avi:confluence:created:database': [SUMMARY],
  'avi:confluence:moved:database': [SUMMARY],
  'avi:confluence:copied:database': [SUMMARY],
  'avi:confluence:permissions_updated:database': [SUMMARY],
  'avi:confluence:created:embed': [SUMMARY],
  'avi:confluence:moved:embed': [SUMMARY],
  'avi:confluence:copied:embed': [SUMMARY],
  'avi:confluence:created:folder': [SUMMARY],
  'avi:confluence:moved:folder': [SUMMARY],
  'avi:confluence:copied:folder': [SUMMARY],
  'avi:confluence:permissions_updated:folder': [SUMMARY],
  'avi:confluence:created:task': ['read:confluence-content.all'],
  'avi:confluence:updated:task': ['read:confluence-content.all'],
  'avi:confluence:removed:task': ['read:confluence-content.all'],
  'avi:confluence:created:comment': [SUMMARY],
  'avi:confluence:updated:comment': [SUMMARY],
  'avi:confluence:deleted:comment': [SUMMARY],
  'avi:confluence:created:space:V2': [SPACE_SUMMARY],
  'avi:confluence:updated:space:V2': [SPACE_SUMMARY],
  'avi:confluence:permissions_updated:space:V2': [SPACE_SUMMARY, 'write:confluence-space'],
  'avi:confluence:deleted:space:V2': [SPACE_SUMMARY, 'write:confluence-space'],
  'avi:confluence:created:attachment': [SUMMARY],
  'avi:confluence:updated:attachment': [SUMMARY],
  'avi:confluence:archived:attachment': [SUMMARY],
  'avi:confluence:unarchived:attachment': [SUMMARY],
  'avi:confluence:trashed:attachment': [SUMMARY],
  'avi:confluence:restored:attachment': [SUMMARY],
  'avi:confluence:deleted:attachment': [SUMMARY],
  'avi:confluence:created:custom_content': [SUMMARY],
  'avi:confluence:updated:custom_content': [SUMMARY],
  'avi:confluence:permissions_updated:custom_content': [SUMMARY],
  'avi:confluence:trashed:custom_content': [SUMMARY],
  'avi:confluence:restored:custom_content': [SUMMARY],
  'avi:confluence:deleted:custom_content': [SUMMARY],
  'avi:confluence:added:label': [SUMMARY, SPACE_SUMMARY],
  'avi:confluence:removed:label': [SUMMARY, SPACE_SUMMARY],
  'avi:confluence:created:user': ['read:confluence-user'],
  'avi:confluence:deleted:user': ['read:confluence-user'],
  'avi:confluence:created:group': ['read:confluence-groups'],
  'avi:confluence:deleted:group': ['read:confluence-groups'],
};

/**
 * Events the reference does not list that the event-to-scope map of
 * @forge/manifest does, so Forge accepts them; they are kept in case Forge
 * sends them (issue #32 tracks events Forge never sends).
 */
const MAPPED_ONLY = [
  'avi:confluence:permissions_updated:attachment',
  'avi:confluence:permissions_updated:comment',
  'avi:confluence:permissions_updated:embed',
];

/** The event-to-scope map @forge/manifest validates triggers with (Shipyard-generated). */
const EVENT_MAP = new Map(JSON.parse(readFileSync(join(dirname(require.resolve('@forge/manifest')),
  'mapping', 'product-event-to-scope-mapping.json'), 'utf8')).mapping
  .map((entry) => [entry.productEvent, entry.oAuthScopes.current ?? []]));

const manifest = parse(readFileSync(manifestPath, 'utf8'));
const events = manifest.modules.trigger.flatMap((trigger) => trigger.events);
const scopes = manifest.permissions.scopes;

test('the manifest passes the full and the product trigger validation of @forge/manifest', async () => {
  const full = await new FullValidationProcessor({}).process(manifestPath);
  assert.deepEqual(full.errors, []);
  assert.equal(full.success, true);
  const triggers = await new ProductTriggerValidationProcessor().process(manifestPath);
  assert.deepEqual(triggers.errors, []);
  assert.equal(triggers.success, true);
});

test('every subscribed event is a documented or mapped Confluence event, once', () => {
  assert.equal(new Set(events).size, events.length);
  for (const event of events) {
    assert.ok(event in REFERENCE || MAPPED_ONLY.includes(event), `${event} is not a Forge event`);
  }
});

test('the manifest holds every scope the reference names for each subscribed event', () => {
  for (const event of events.filter((e) => e in REFERENCE)) {
    for (const scope of REFERENCE[event]) {
      assert.ok(scopes.includes(scope), `${event} needs ${scope}`);
    }
  }
});

test('the copied reference names every scope the @forge/manifest map names for an event', () => {
  for (const [event, copied] of Object.entries(REFERENCE)) {
    for (const scope of EVENT_MAP.get(event) ?? []) {
      assert.ok(copied.includes(scope), `${event}: the map names ${scope}, the copy does not`);
    }
  }
  for (const event of events) {
    for (const scope of EVENT_MAP.get(event) ?? []) {
      assert.ok(scopes.includes(scope), `${event} needs ${scope} by the @forge/manifest map`);
    }
  }
});

test('every event kept only because @forge/manifest maps it is in that map', () => {
  for (const event of MAPPED_ONLY) {
    assert.ok(EVENT_MAP.has(event), `${event} is in neither the reference nor the map`);
    assert.ok(!(event in REFERENCE), `${event} is in the reference now; move it to REFERENCE`);
  }
});

test('the app subscribes to the tree, live doc and space permission events', () => {
  for (const event of [
    'avi:confluence:created:whiteboard', 'avi:confluence:moved:whiteboard',
    'avi:confluence:copied:whiteboard', 'avi:confluence:created:database',
    'avi:confluence:moved:database', 'avi:confluence:copied:database',
    'avi:confluence:created:embed', 'avi:confluence:moved:embed', 'avi:confluence:copied:embed',
    'avi:confluence:created:folder', 'avi:confluence:moved:folder',
    'avi:confluence:copied:folder', 'avi:confluence:initialized:page',
    'avi:confluence:started:page', 'avi:confluence:snapshotted:page',
    'avi:confluence:published:page', 'avi:confluence:permissions_updated:space:V2',
  ]) {
    assert.ok(events.includes(event), `${event} is not subscribed`);
  }
});
