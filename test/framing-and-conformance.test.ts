import { test } from 'node:test';
import assert from 'node:assert/strict';
import { existsSync, readFileSync } from 'node:fs';
import { PassThrough } from 'node:stream';

import {
  McplConnection,
  ManifestDigestError,
  advertisedCapabilitiesFromInitialize,
  capabilityGranted,
  capabilityPatternMatches,
  deriveFeatureSets,
  grantFromUpdate,
  isManifestRevision,
  manifestCanonicalString,
  manifestDigest,
  sortSetArray,
} from '../src/index.js';
import type { InitializeCapabilities } from '../src/index.js';

function createStreamPair() {
  const c2s = new PassThrough();
  const s2c = new PassThrough();
  const client = McplConnection.fromStreams(s2c, c2s);
  const server = McplConnection.fromStreams(c2s, s2c);
  return { client, server, c2s, s2c };
}

test('framing: outbound U+2028 and U+2029 are escaped on wire and roundtrip losslessly', async () => {
  const c2s = new PassThrough();
  const s2c = new PassThrough();
  const rawWireChunks: string[] = [];
  c2s.on('data', (chunk: Buffer) => rawWireChunks.push(chunk.toString('utf8')));

  const client = McplConnection.fromStreams(s2c, c2s);
  const server = McplConnection.fromStreams(c2s, s2c);

  const payloadText = 'line1\u2028line2\u2029end';
  server.on('request', (req) => {
    server.sendResponse(req.id, { echoed: (req.params as { text: string }).text });
  });

  const res = (await client.sendRequest('echo', { text: payloadText })) as { echoed: string };
  assert.equal(res.echoed, payloadText);

  const wire = rawWireChunks.join('');
  assert.ok(wire.includes('\\u2028'), 'wire bytes must escape U+2028');
  assert.ok(wire.includes('\\u2029'), 'wire bytes must escape U+2029');
  assert.ok(!wire.includes('\u2028'), 'wire bytes must not contain raw U+2028');
  assert.ok(!wire.includes('\u2029'), 'wire bytes must not contain raw U+2029');

  client.close();
  server.close();
});

test('framing: incoming raw U+2028/U+2029 inside JSON string does not split message', async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const conn = McplConnection.fromStreams(input, output);
  const errors: Error[] = [];
  conn.on('error', (err) => errors.push(err));

  const msgPromise = conn.nextMessage();
  const rawLine = '{"jsonrpc":"2.0","method":"notify/sep","params":{"text":"a\u2028b\u2029c"}}\n';
  input.write(Buffer.from(rawLine, 'utf8'));

  const msg = await msgPromise;
  assert.equal(msg.type, 'notification');
  assert.equal((msg.notification.params as { text: string }).text, 'a\u2028b\u2029c');
  assert.equal(errors.length, 0);

  conn.close();
});

test('framing: chunked partial frames and multi-byte UTF-8 split across chunks reassemble cleanly', async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const conn = McplConnection.fromStreams(input, output);
  const errors: Error[] = [];
  conn.on('error', (err) => errors.push(err));

  const payload = 'hello 🚀 𐀀 café \u2028 world';
  const frame1 = Buffer.from(
    JSON.stringify({ jsonrpc: '2.0', method: 'chunk/one', params: { payload } }) + '\r\n',
    'utf8',
  );
  const frame2 = Buffer.from(
    '   \t\r\n' + JSON.stringify({ jsonrpc: '2.0', method: 'chunk/two', params: { ok: true } }) + '\n',
    'utf8',
  );
  const combined = Buffer.concat([frame1, frame2]);

  // Write 1 byte at a time to stress multi-byte UTF-8 and partial-line buffering.
  for (let i = 0; i < combined.length; i++) {
    input.write(combined.subarray(i, i + 1));
  }

  const m1 = await conn.nextMessage();
  const m2 = await conn.nextMessage();

  assert.equal(m1.type, 'notification');
  assert.equal(m1.notification.method, 'chunk/one');
  assert.equal((m1.notification.params as { payload: string }).payload, payload);
  assert.equal(m2.type, 'notification');
  assert.equal(m2.notification.method, 'chunk/two');
  assert.equal(errors.length, 0);

  conn.close();
});

test('framing: malformed JSON-RPC fuzz lines emit errors and recover cleanly for subsequent frames', async () => {
  const input = new PassThrough();
  const output = new PassThrough();
  const conn = McplConnection.fromStreams(input, output);

  const errors: Error[] = [];
  conn.on('error', (err) => errors.push(err));

  const malformedLines = [
    '{not valid json',
    '{"jsonrpc":"2.0",}',
    '{"unterminated": "abc',
    ']]]',
  ];
  // Non-object JSON values are valid JSON but not JSON-RPC messages; they are ignored without error.
  const ignoredPrimitives = ['42', '"hello"', 'null', 'true', '[1,2,3]'];

  for (const bad of malformedLines) input.write(bad + '\n');
  for (const prim of ignoredPrimitives) input.write(prim + '\n');
  input.write(JSON.stringify({ jsonrpc: '2.0', id: 99, method: 'ping', params: { alive: true } }) + '\n');

  const msg = await conn.nextMessage();
  assert.equal(msg.type, 'request');
  assert.equal(msg.request.id, 99);
  assert.equal(msg.request.method, 'ping');
  assert.equal(errors.length, malformedLines.length);
  for (const err of errors) {
    assert.match(err.message, /Malformed JSON-RPC message/);
  }
  assert.equal(conn.isClosed, false);

  conn.close();
});

test('framing: concurrent request/response roundtrip over stream pair survives interleaved notifications', async () => {
  const { client, server } = createStreamPair();
  const seenNotifications: string[] = [];

  server.on('request', (req) => {
    const n = (req.params as { n: number }).n;
    server.sendNotification('progress', { step: n });
    server.sendResponse(req.id, { doubled: n * 2 });
  });
  client.on('notification', (n) => seenNotifications.push(`${n.method}:${(n.params as { step: number }).step}`));

  const results = await Promise.all([
    client.sendRequest('double', { n: 1 }),
    client.sendRequest('double', { n: 2 }),
    client.sendRequest('double', { n: 3 }),
  ]);

  assert.deepEqual(results, [{ doubled: 2 }, { doubled: 4 }, { doubled: 6 }]);
  assert.equal(seenNotifications.length, 3);

  client.close();
  server.close();
});

test('capability tree masking enforces exact depth-4 wildcards and fail-closed conflicts', () => {
  const initCaps: InitializeCapabilities = {
    tools: {},
    experimental: {
      mcpl: {
        version: '0.5',
        inferenceRequest: true,
        contextHooks: { beforeInference: true },
        channels: true,
      },
    },
  };

  const advertised = advertisedCapabilitiesFromInitialize(initCaps);
  assert.ok(advertised.has('tools'));
  assert.ok(advertised.has('inferenceRequest.streaming'));
  assert.ok(advertised.has('contextHooks.beforeInference.inject.system'));
  assert.ok(advertised.has('channels.streaming'));

  // Single-segment '*' matching rules (SPEC §5.4)
  assert.equal(capabilityPatternMatches('channels.*', 'channels.publish'), true);
  assert.equal(capabilityPatternMatches('channels.*', 'channels.publish.extra'), false);
  assert.equal(capabilityPatternMatches('contextHooks.*', 'contextHooks.beforeInference.inject.system'), false);
  assert.equal(capabilityPatternMatches('contextHooks.*.inject.*', 'contextHooks.beforeInference.inject.beforeUser'), true);
  assert.equal(capabilityPatternMatches('channels', 'channels.publish'), false);
  assert.equal(capabilityPatternMatches('*', 'pushEvents'), true);
  assert.equal(capabilityPatternMatches('*', 'channels.publish'), false);

  // Mask out depth-4 system inject and inferenceRequest.streaming
  const grant = ['tools', 'inferenceRequest', 'contextHooks.beforeInference.observe', 'contextHooks.beforeInference.inject.beforeUser', 'channels.*'];
  assert.equal(capabilityGranted(grant, 'contextHooks.beforeInference.inject.system'), false);
  assert.equal(capabilityGranted(grant, 'contextHooks.beforeInference.inject.beforeUser'), true);
  assert.equal(capabilityGranted(grant, 'inferenceRequest'), true);
  assert.equal(capabilityGranted(grant, 'inferenceRequest.streaming'), false);
  assert.equal(capabilityGranted(grant, 'channels.streaming'), true);

  // Conflict fails closed
  const bad = grantFromUpdate(
    null,
    { effectiveCapabilities: ['tools'], deniedCapabilities: ['tools'] },
    'request',
  );
  assert.equal(bad.malformed, true);
  assert.equal(bad.state.ready, false);
  assert.deepEqual(bad.state.effectiveCapabilities, []);

  // Feature-set derivation rejects missing leaves & invalid uses
  const derived = deriveFeatureSets(
    {
      ok: { description: 'ok', uses: ['tools', 'channels.publish'] },
      denied: { description: 'denied', uses: ['contextHooks.beforeInference.inject.system'] },
      bad: { description: 'bad', uses: [] },
    },
    grant,
  );
  assert.deepEqual(derived.enabled, ['ok']);
  assert.equal(derived.disabled.denied?.reason, 'capability_denied');
  assert.equal(derived.disabled.bad?.reason, 'invalid_uses');
});

const EXTERNAL_MCPL_VECTORS = '/Users/hyperfounderm5touch/anima-research/mcpl/conformance/manifest-digest-vectors.json';

test('conformance: direct check against sibling mcpl/conformance/manifest-digest-vectors.json when present', (t) => {
  if (!existsSync(EXTERNAL_MCPL_VECTORS)) {
    t.skip('sibling mcpl repo manifest-digest-vectors.json not present');
    return;
  }

  const doc = JSON.parse(readFileSync(EXTERNAL_MCPL_VECTORS, 'utf8')) as {
    vectors: Array<{
      name: string;
      input: unknown;
      canonicalJson?: string;
      digest?: string;
      expectError?: string;
    }>;
    sortVectors?: Array<{ name: string; input: string[]; sorted: string[] }>;
  };

  assert.ok(doc.vectors.length >= 20, `expected >= 20 vectors, got ${doc.vectors.length}`);

  for (const v of doc.vectors) {
    if (v.expectError) {
      assert.throws(
        () => manifestDigest(v.input as Record<string, unknown>),
        (err: unknown) => err instanceof ManifestDigestError && err.code === v.expectError,
        `vector ${v.name} should fail with ${v.expectError}`,
      );
    } else {
      assert.equal(
        manifestCanonicalString(v.input as Record<string, unknown>),
        v.canonicalJson,
        `canonicalJson mismatch for ${v.name}`,
      );
      const digest = manifestDigest(v.input as Record<string, unknown>);
      assert.equal(digest, v.digest, `digest mismatch for ${v.name}`);
      assert.equal(isManifestRevision(digest), true, `invalid revision format for ${v.name}`);
    }
  }

  for (const sv of doc.sortVectors ?? []) {
    assert.deepEqual(sortSetArray(sv.input), sv.sorted, `sortVector mismatch for ${sv.name}`);
  }
});
