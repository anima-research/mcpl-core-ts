import { test } from 'node:test';
import assert from 'node:assert/strict';

import {
  MCPL_VERSION_05,
  buildMcpl05ServerCapabilities,
  handleFeatureSetsUpdate,
  isFeatureSetActive,
  isManifestRevision,
  negotiateMcpl05Init,
} from '../src/index.js';
import type { FeatureSetDeclaration } from '../src/index.js';

const FEATURE_SETS: Record<string, FeatureSetDeclaration> = {
  'screen.capture': {
    description: 'Capture screenshots on request',
    uses: ['tools'],
  },
  'screen.push': {
    description: 'Push frame change events',
    uses: ['pushEvents'],
  },
  'screen.inject': {
    description: 'Inject context before inference',
    uses: ['contextHooks.beforeInference.observe', 'contextHooks.beforeInference.inject.beforeUser'],
  },
};

test('buildMcpl05ServerCapabilities puts tools at outer level and optionally attaches revision', () => {
  const caps = buildMcpl05ServerCapabilities({
    tools: true,
    pushEvents: true,
    contextHooks: { beforeInference: { observe: true, inject: { beforeUser: true } } },
    featureSets: FEATURE_SETS,
    includeRevision: true,
  });

  assert.deepEqual(caps.tools, {});
  assert.equal(caps.experimental?.mcpl?.version, MCPL_VERSION_05);
  assert.equal(caps.experimental?.mcpl?.tools, undefined);
  assert.equal(caps.experimental?.mcpl?.pushEvents, true);
  assert.ok(isManifestRevision(caps.experimental?.mcpl?.revision));
});

test('negotiateMcpl05Init starts fail-closed and extracts host capabilities', () => {
  const init = negotiateMcpl05Init(
    {
      protocolVersion: '2024-11-05',
      clientInfo: { name: 'test-host', version: '1.0.0' },
      capabilities: {
        tools: {},
        experimental: {
          mcpl: {
            version: '0.5',
            pushEvents: true,
            channels: { publish: true, incoming: true },
          },
        },
      },
    },
    {
      serverInfo: { name: 'screen-mcpl', version: '0.1.0' },
      capabilities: {
        tools: true,
        pushEvents: true,
        featureSets: FEATURE_SETS,
      },
    },
  );

  assert.equal(init.result.protocolVersion, '2024-11-05');
  assert.equal(init.result.serverInfo.name, 'screen-mcpl');
  assert.equal(init.hostMcpl?.version, '0.5');
  assert.ok(init.hostCapabilities.has('pushEvents'));
  assert.ok(init.hostCapabilities.has('channels.publish'));
  assert.ok(init.hostCapabilities.has('tools'));
  assert.equal(init.grantState.ready, false);
  assert.deepEqual(init.grantState.effectiveCapabilities, []);
  assert.equal(isFeatureSetActive(init.grantState, FEATURE_SETS, 'screen.capture'), false);
});

test('handleFeatureSetsUpdate computes full and degraded acceptance receipts', () => {
  const full = handleFeatureSetsUpdate(
    null,
    {
      effectiveCapabilities: [
        'tools',
        'pushEvents',
        'contextHooks.beforeInference.observe',
        'contextHooks.beforeInference.inject.beforeUser',
      ],
    },
    'request',
    FEATURE_SETS,
  );
  assert.equal(full.ok, true);
  if (!full.ok) return;
  assert.equal(full.state.ready, true);
  assert.deepEqual(full.activeFeatureSets, ['screen.capture', 'screen.push', 'screen.inject']);
  assert.deepEqual(full.receipt, { accepted: true });
  assert.equal(isFeatureSetActive(full.state, FEATURE_SETS, 'screen.push'), true);

  const degraded = handleFeatureSetsUpdate(
    full.state,
    {
      effectiveCapabilities: ['tools'],
      disabled: [],
    },
    'request',
    FEATURE_SETS,
  );
  assert.equal(degraded.ok, true);
  if (!degraded.ok) return;
  assert.deepEqual(degraded.activeFeatureSets, ['screen.capture']);
  assert.equal(degraded.receipt.accepted, true);
  if (degraded.receipt.accepted) {
    assert.equal(degraded.receipt.mode, 'degraded');
    assert.equal(degraded.receipt.unavailableFeatures?.length, 2);
  }
  assert.equal(isFeatureSetActive(degraded.state, FEATURE_SETS, 'screen.capture'), true);
  assert.equal(isFeatureSetActive(degraded.state, FEATURE_SETS, 'screen.push'), false);
});

test('handleFeatureSetsUpdate refuses when required feature sets are unavailable', () => {
  const res = handleFeatureSetsUpdate(
    null,
    { effectiveCapabilities: ['pushEvents'] },
    'request',
    FEATURE_SETS,
    { requiredFeatureSets: ['screen.capture'], fallback: 'close' },
  );
  assert.equal(res.ok, true);
  if (!res.ok) return;
  assert.equal(res.receipt.accepted, false);
  if (!res.receipt.accepted) {
    assert.equal(res.receipt.fallback, 'close');
    assert.ok(res.receipt.missingCapabilities?.includes('tools'));
  }
});

test('handleFeatureSetsUpdate fails closed on conflicting effective/denied capabilities', () => {
  const res = handleFeatureSetsUpdate(
    null,
    {
      effectiveCapabilities: ['tools', 'pushEvents'],
      deniedCapabilities: ['pushEvents'],
    },
    'request',
    FEATURE_SETS,
  );
  assert.equal(res.ok, false);
  if (res.ok) return;
  assert.equal(res.error.code, -32602);
  assert.deepEqual(res.conflicts, ['pushEvents']);
  assert.equal(res.state.ready, false);
  assert.deepEqual(res.state.effectiveCapabilities, []);
});

test('handleFeatureSetsUpdate notification cannot widen grants or establish ready, but disabled subtracts', () => {
  const initial = handleFeatureSetsUpdate(
    null,
    { effectiveCapabilities: ['tools', 'pushEvents'] },
    'request',
    FEATURE_SETS,
  );
  assert.equal(initial.ok, true);
  if (!initial.ok) return;

  const notif = handleFeatureSetsUpdate(
    initial.state,
    {
      effectiveCapabilities: ['tools', 'pushEvents', 'contextHooks.beforeInference.observe'],
      disabled: ['screen.push'],
    },
    'notification',
    FEATURE_SETS,
  );
  assert.equal(notif.ok, true);
  if (!notif.ok) return;
  assert.deepEqual(notif.discarded, ['effectiveCapabilities']);
  assert.deepEqual(notif.state.effectiveCapabilities, ['tools', 'pushEvents']);
  assert.equal(isFeatureSetActive(notif.state, FEATURE_SETS, 'screen.push'), false);
  assert.equal(isFeatureSetActive(notif.state, FEATURE_SETS, 'screen.capture'), true);
});
