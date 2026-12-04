import type {
  CapabilityGrantState,
  CapabilityPath,
  ChannelsCap,
  ContextHooksCap,
  InferenceRequestCap,
  InitializeCapabilities,
  ImplementationInfo,
  McplCapabilities,
  McplInitializeParams,
  McplInitializeResult,
} from './capabilities.js';
import {
  advertisedCapabilitiesFromInitialize,
  deriveFeatureSets,
  emptyGrantState,
  extractMcpl,
  featureSetSelected,
  grantFromUpdate,
} from './capabilities.js';
import { withRevision } from './manifest.js';
import type {
  FeatureSetDeclaration,
  FeatureSetsUpdateAccepted,
  FeatureSetsUpdateParams,
  FeatureSetsUpdateRefused,
  FeatureSetsUpdateResult,
  UnavailableFeature,
} from './methods.js';
import type { JsonRpcError } from './types.js';

export const MCPL_VERSION_05 = '0.5';
export const DEFAULT_MCP_PROTOCOL_VERSION = '2024-11-05';

export interface Mcpl05ServerCapabilitiesOptions {
  /** Standard MCP tools capability (advertised at outer `capabilities.tools`, SPEC §5.1). */
  tools?: boolean | Record<string, unknown>;
  /** Standard MCP resources capability. */
  resources?: Record<string, unknown>;
  /** Standard MCP prompts capability. */
  prompts?: Record<string, unknown>;
  pushEvents?: boolean;
  modelInfo?: boolean;
  inferenceRequest?: boolean | InferenceRequestCap;
  inferenceLifecycle?: boolean;
  contextHooks?: boolean | ContextHooksCap;
  channels?: boolean | ChannelsCap;
  featureSets?: Record<string, FeatureSetDeclaration>;
  /** Compute and attach the canonical RFC-003 §3.1 `revision` digest. */
  includeRevision?: boolean;
}

/**
 * Build an MCPL v0.5-compliant `InitializeCapabilities` object for a server's
 * `initialize` response (SPEC §5.1).
 *
 * Ensures `tools` is advertised at the outer `capabilities.tools` member rather
 * than inside `experimental.mcpl`, and optionally attaches the canonical
 * manifest `revision` digest (§17.2).
 */
export function buildMcpl05ServerCapabilities(
  options: Mcpl05ServerCapabilitiesOptions,
): InitializeCapabilities {
  const mcplBase: McplCapabilities = {
    version: MCPL_VERSION_05,
    ...(options.pushEvents !== undefined && { pushEvents: options.pushEvents }),
    ...(options.modelInfo !== undefined && { modelInfo: options.modelInfo }),
    ...(options.inferenceRequest !== undefined && { inferenceRequest: options.inferenceRequest }),
    ...(options.inferenceLifecycle !== undefined && { inferenceLifecycle: options.inferenceLifecycle }),
    ...(options.contextHooks !== undefined && { contextHooks: options.contextHooks }),
    ...(options.channels !== undefined && { channels: options.channels }),
    ...(options.featureSets !== undefined && { featureSets: options.featureSets }),
  };

  const mcpl = options.includeRevision ? withRevision(mcplBase) : mcplBase;

  const capabilities: InitializeCapabilities = {
    experimental: { mcpl },
  };

  if (options.tools === true) {
    capabilities.tools = {};
  } else if (options.tools && typeof options.tools === 'object') {
    capabilities.tools = options.tools;
  }
  if (options.resources !== undefined) capabilities.resources = options.resources;
  if (options.prompts !== undefined) capabilities.prompts = options.prompts;

  return capabilities;
}

export interface NegotiateMcpl05InitConfig {
  serverInfo: ImplementationInfo;
  capabilities: Mcpl05ServerCapabilitiesOptions;
  /** Override protocolVersion; defaults to client's protocolVersion or `'2024-11-05'`. */
  protocolVersion?: string;
}

export interface NegotiatedMcpl05Init {
  result: McplInitializeResult;
  hostMcpl: McplCapabilities | undefined;
  hostCapabilities: Set<CapabilityPath>;
  /** Fail-closed initial grant state until `featureSets/update` Request completes (§5.3). */
  grantState: CapabilityGrantState;
}

/**
 * Negotiate an incoming MCP/MCPL `initialize` request for an MCPL v0.5 server.
 *
 * Returns the `McplInitializeResult`, the host's advertised capabilities, and a
 * fail-closed initial `CapabilityGrantState` (ready: false, effectiveCapabilities: []).
 */
export function negotiateMcpl05Init(
  params: McplInitializeParams | undefined | null,
  config: NegotiateMcpl05InitConfig,
): NegotiatedMcpl05Init {
  const hostCaps = params?.capabilities;
  const hostMcpl = hostCaps ? extractMcpl(hostCaps) : undefined;
  const hostCapabilities = advertisedCapabilitiesFromInitialize(hostCaps);
  const protocolVersion =
    config.protocolVersion ??
    (typeof params?.protocolVersion === 'string' && params.protocolVersion.length > 0
      ? params.protocolVersion
      : DEFAULT_MCP_PROTOCOL_VERSION);

  const result: McplInitializeResult = {
    protocolVersion,
    capabilities: buildMcpl05ServerCapabilities(config.capabilities),
    serverInfo: config.serverInfo,
  };

  return {
    result,
    hostMcpl,
    hostCapabilities,
    grantState: emptyGrantState(),
  };
}

export interface HandleFeatureSetsUpdateOptions {
  /**
   * Feature sets that MUST be active for the server to operate. If any are
   * unavailable after derivation and selection, a `FeatureSetsUpdateRefused`
   * receipt (`accepted: false`) is returned (§6.7).
   */
  requiredFeatureSets?: readonly string[];
  /** Fallback declared when refusing due to missing required feature sets. */
  fallback?: 'mcp-only' | 'close';
  /** Optional custom human-readable effect per feature set name. */
  effects?: Record<string, string>;
}

export type HandleFeatureSetsUpdateOutcome =
  | {
      ok: true;
      state: CapabilityGrantState;
      activeFeatureSets: string[];
      unavailableFeatures: UnavailableFeature[];
      discarded: string[];
      receipt: FeatureSetsUpdateResult;
    }
  | {
      ok: false;
      state: CapabilityGrantState;
      conflicts: string[];
      error: JsonRpcError;
    };

/**
 * Process an incoming `featureSets/update` Request or Notification (§5.3, §5.4, §6.4, §6.7).
 *
 * - On malformed Request (overlapping `effectiveCapabilities` and `deniedCapabilities`),
 *   fails closed with `ok: false` and a JSON-RPC `-32602` Invalid Params error.
 * - Derives enabled/degraded feature sets against the effective grant and host selection.
 * - Produces a spec-compliant degradation receipt (`FeatureSetsUpdateAccepted` or
 *   `FeatureSetsUpdateRefused`).
 */
export function handleFeatureSetsUpdate(
  previous: CapabilityGrantState | null | undefined,
  params: FeatureSetsUpdateParams | undefined | null,
  form: 'request' | 'notification',
  featureSets: Record<string, FeatureSetDeclaration> | undefined | null,
  options: HandleFeatureSetsUpdateOptions = {},
): HandleFeatureSetsUpdateOutcome {
  const safeParams: FeatureSetsUpdateParams = params ?? {};
  const step = grantFromUpdate(previous, safeParams, form);

  if (step.malformed) {
    return {
      ok: false,
      state: step.state,
      conflicts: step.conflicts,
      error: {
        code: -32602,
        message: `Malformed featureSets/update: overlapping effectiveCapabilities and deniedCapabilities (${step.conflicts.join(', ')})`,
        data: { conflicts: step.conflicts },
      },
    };
  }

  const declared = featureSets ?? {};
  const derived = deriveFeatureSets(declared, step.state.effectiveCapabilities);

  const activeFeatureSets: string[] = [];
  const unavailableFeatures: UnavailableFeature[] = [];
  const missingCapSet = new Set<CapabilityPath>();

  for (const [name, decl] of Object.entries(declared)) {
    const disabledInfo = derived.disabled[name];
    if (disabledInfo) {
      const missingCaps = disabledInfo.missingCapabilities.filter(
        (c): c is CapabilityPath => (decl.uses as readonly string[]).includes(c),
      );
      for (const c of missingCaps) missingCapSet.add(c);
      unavailableFeatures.push({
        featureSet: name,
        missingCapabilities: missingCaps,
        effect:
          options.effects?.[name] ??
          (disabledInfo.reason === 'invalid_uses'
            ? `Feature set "${name}" disabled due to invalid uses declaration`
            : `Feature set "${name}" disabled: missing ${missingCaps.join(', ')}`),
      });
      continue;
    }

    if (!featureSetSelected(step.state, name)) {
      unavailableFeatures.push({
        featureSet: name,
        missingCapabilities: [],
        effect: options.effects?.[name] ?? `Feature set "${name}" disabled by host policy`,
      });
      continue;
    }

    activeFeatureSets.push(name);
  }

  const required = options.requiredFeatureSets ?? [];
  const missingRequired = required.filter((r) => !activeFeatureSets.includes(r));

  let receipt: FeatureSetsUpdateResult;
  if (missingRequired.length > 0) {
    const refused: FeatureSetsUpdateRefused = {
      accepted: false,
      fallback: options.fallback ?? 'mcp-only',
      ...(missingCapSet.size > 0 && { missingCapabilities: [...missingCapSet] }),
      reason: `Required feature sets unavailable: ${missingRequired.join(', ')}`,
    };
    receipt = refused;
  } else {
    const accepted: FeatureSetsUpdateAccepted = {
      accepted: true,
      ...(unavailableFeatures.length > 0 && {
        mode: 'degraded',
        unavailableFeatures,
      }),
    };
    receipt = accepted;
  }

  return {
    ok: true,
    state: step.state,
    activeFeatureSets,
    unavailableFeatures,
    discarded: step.discarded,
    receipt,
  };
}

/**
 * Convenience guard for MCPL v0.5 servers: returns true iff the policy
 * handshake has completed (`state.ready`), the feature set is selected by host
 * policy, and all capabilities in its `uses` are present in the effective grant.
 */
export function isFeatureSetActive(
  state: CapabilityGrantState | null | undefined,
  featureSets: Record<string, FeatureSetDeclaration> | undefined | null,
  name: string,
): boolean {
  if (!state || !state.ready || !featureSets || !Object.prototype.hasOwnProperty.call(featureSets, name)) {
    return false;
  }
  if (!featureSetSelected(state, name)) return false;
  const derived = deriveFeatureSets({ [name]: featureSets[name]! }, state.effectiveCapabilities);
  return derived.enabled.includes(name);
}
