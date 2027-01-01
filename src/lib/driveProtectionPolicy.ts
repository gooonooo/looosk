/**
 * Centralized Google Drive protection policy, delete guard, HTTP error
 * classification, native permission capability inspection, and safe audit logging.
 *
 * Authoritative environment variable (server-side only):
 *   VEYLO_DRIVE_ALLOW_CUSTOMER_DELETE=false
 *
 * Rules:
 * - Default when unset/empty: false
 * - Valid explicit values: strictly "true" or "false" (case-insensitive trimmed)
 * - Invalid values fail safely to false (never treated as true)
 * - Workspace-scoped admin override (stored in existing PostgreSQL sync_records
 *   module='workspace' field `allowCustomerDriveDelete`) may customize policy
 *   without a database migration, and can NEVER bypass Google Drive native permissions.
 * - Does NOT restrict CRM soft-deletion / Recycle Bin inside PostgreSQL.
 */

export const DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY = 'VEYLO_DRIVE_ALLOW_CUSTOMER_DELETE';

export const DRIVE_PROTECTION_EXPLANATION =
  'When disabled, Veylo protects canonical CRM storage files and folders from deletion through the application. Your Google Drive account owner may still have the ability to delete their own files directly in Google Drive.';

export const PROTECTED_DRIVE_RESOURCE_TYPES = [
  'contacts',
  'companies',
  'deals',
  'activities',
  'tasks',
  'quotes',
  'bills',
  'crmHistory',
  'documents',
  'attachments',
  'imports',
  'exports',
  'shared_documents',
  'shared_files',
  'parquet_snapshot',
  'manifest',
  'jsonl_journal',
  'schema',
  'canonical_folder',
  'workspace_folder',
  'member_folder',
  'crm_folder',
] as const;

export type DriveProtectionLogTag =
  | '[stage2-drive-protection]'
  | '[stage2-drive-delete-blocked]'
  | '[stage2-drive-folder-missing]'
  | '[stage2-drive-folder-repaired]'
  | '[stage2-drive-file-missing]'
  | '[stage2-drive-recovery]'
  | '[stage2-drive-persistence-retry]';

export interface DriveProtectionLogPayload {
  workspaceId: string;
  resourceType: string;
  operation: string;
  result: string;
  reason: string;
  recoveryStatus?: string;
  resourceId?: string | null;
  previousFolderId?: string | null;
  newFolderId?: string | null;
  policySource?: string;
  status?: number;
  actorUid?: string | null;
}

export function logDriveProtectionEvent(
  tag: DriveProtectionLogTag,
  payload: DriveProtectionLogPayload
): void {
  const safeEntry = {
    workspaceId: String(payload.workspaceId || '').slice(0, 128),
    resourceType: String(payload.resourceType || 'unknown').slice(0, 80),
    operation: String(payload.operation || 'unknown').slice(0, 80),
    result: String(payload.result || 'unknown').slice(0, 80),
    reason: String(payload.reason || 'unspecified').slice(0, 300),
    timestamp: new Date().toISOString(),
    recoveryStatus: String(payload.recoveryStatus || 'not_applicable').slice(0, 80),
    ...(payload.resourceId ? { resourceId: String(payload.resourceId).slice(0, 200) } : {}),
    ...(payload.previousFolderId
      ? { previousFolderId: String(payload.previousFolderId).slice(0, 200) }
      : {}),
    ...(payload.newFolderId ? { newFolderId: String(payload.newFolderId).slice(0, 200) } : {}),
    ...(payload.policySource ? { policySource: String(payload.policySource).slice(0, 64) } : {}),
    ...(typeof payload.status === 'number' ? { status: payload.status } : {}),
    ...(payload.actorUid ? { actorUid: String(payload.actorUid).slice(0, 128) } : {}),
  };
  if (tag === '[stage2-drive-delete-blocked]' || payload.result === 'error' || payload.result === 'failed') {
    console.warn(tag, JSON.stringify(safeEntry));
    return;
  }
  console.info(tag, JSON.stringify(safeEntry));
}

export interface ParsedEnvDeletePolicy {
  allow: boolean;
  source: 'default' | 'env' | 'invalid_env_fallback';
  invalidEnvValue: boolean;
}

export function resolveDriveAllowCustomerDelete(
  env: Record<string, string | undefined> = process.env
): ParsedEnvDeletePolicy {
  const raw = env[DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY];
  if (raw === undefined || raw.trim() === '') {
    return { allow: false, source: 'default', invalidEnvValue: false };
  }
  const normalized = raw.trim().toLowerCase();
  if (normalized === 'true') {
    return { allow: true, source: 'env', invalidEnvValue: false };
  }
  if (normalized === 'false') {
    return { allow: false, source: 'env', invalidEnvValue: false };
  }
  logDriveProtectionEvent('[stage2-drive-protection]', {
    workspaceId: '_system',
    resourceType: 'env_policy',
    operation: 'parse_env',
    result: 'fallback_false',
    reason: `Invalid ${DRIVE_ALLOW_CUSTOMER_DELETE_ENV_KEY} value; safely defaulting to false.`,
    recoveryStatus: 'not_applicable',
    policySource: 'invalid_env_fallback',
  });
  return { allow: false, source: 'invalid_env_fallback', invalidEnvValue: true };
}

export interface EffectiveDriveDeletePolicy {
  envDefaultAllowCustomerDelete: boolean;
  envSource: ParsedEnvDeletePolicy['source'];
  envInvalidValue: boolean;
  workspaceOverrideAllowCustomerDelete: boolean | null;
  effectiveAllowCustomerDelete: boolean;
  effectiveSource: 'env_default' | 'env' | 'invalid_env_fallback' | 'workspace_override';
}

export function resolveEffectiveDriveDeletePolicy(params?: {
  workspaceOverride?: unknown;
  env?: Record<string, string | undefined>;
}): EffectiveDriveDeletePolicy {
  const parsedEnv = resolveDriveAllowCustomerDelete(params?.env);
  const overrideVal =
    typeof params?.workspaceOverride === 'boolean' ? params.workspaceOverride : null;

  const effectiveAllowCustomerDelete =
    overrideVal !== null ? overrideVal : parsedEnv.allow;
  const effectiveSource: EffectiveDriveDeletePolicy['effectiveSource'] =
    overrideVal !== null
      ? 'workspace_override'
      : parsedEnv.source === 'default'
        ? 'env_default'
        : parsedEnv.source;

  return {
    envDefaultAllowCustomerDelete: parsedEnv.allow,
    envSource: parsedEnv.source,
    envInvalidValue: parsedEnv.invalidEnvValue,
    workspaceOverrideAllowCustomerDelete: overrideVal,
    effectiveAllowCustomerDelete,
    effectiveSource,
  };
}

export function classifyDriveResourceType(input: {
  sourceCategory?: string | null;
  subfolderKind?: string | null;
  relativePath?: string | null;
  filename?: string | null;
  isFolder?: boolean;
}): string {
  if (input.isFolder) {
    const clean = String(input.relativePath || input.filename || '').toLowerCase();
    if (clean.includes('members')) return 'member_folder';
    if (clean.includes('crm')) return 'crm_folder';
    if (clean.includes('workspace')) return 'workspace_folder';
    return 'canonical_folder';
  }
  const cat = String(input.sourceCategory || '').toLowerCase();
  const path = String(input.relativePath || '').toLowerCase();
  const name = String(input.filename || '').toLowerCase();
  const sub = String(input.subfolderKind || '').toLowerCase();

  if (cat.startsWith('crm_parquet_') || name.endsWith('.parquet') || path.includes('/snapshots/')) {
    return 'parquet_snapshot';
  }
  if (cat.startsWith('crm_manifest_') || name === 'manifest.json' || name.endsWith('/manifest.json') || path === 'manifest.json' || path.endsWith('/manifest.json')) {
    return 'manifest';
  }
  if (cat.startsWith('crm_journal_') || name === 'changes.jsonl' || name.endsWith('/changes.jsonl') || path === 'changes.jsonl' || path.endsWith('/changes.jsonl') || path.includes('/journal/')) {
    return 'jsonl_journal';
  }
  if (cat.startsWith('crm_schema_') || name === 'schema.json' || name.endsWith('/schema.json') || path === 'schema.json' || path.endsWith('/schema.json')) {
    return 'schema';
  }
  if (sub === 'shared_documents' || path.includes('shareddocuments/')) {
    return 'shared_documents';
  }
  if (sub === 'shared_files' || path.includes('sharedfiles/')) {
    return 'shared_files';
  }
  if (sub === 'imports' || path.includes('imports/')) return 'imports';
  if (sub === 'exports' || path.includes('exports/')) return 'exports';
  if (sub === 'documents' || path.includes('documents/')) return 'documents';
  if (sub === 'attachments' || path.includes('attachments/') || name.startsWith('attachment_')) {
    return 'attachments';
  }
  if (cat.includes('contact')) return 'contacts';
  if (cat.includes('compan')) return 'companies';
  if (cat.includes('deal')) return 'deals';
  if (cat.includes('activit')) return 'activities';
  if (cat.includes('task')) return 'tasks';
  if (cat.includes('quote')) return 'quotes';
  if (cat.includes('bill')) return 'bills';
  if (cat.includes('history')) return 'crmHistory';
  if (sub === 'crm' || cat.startsWith('crm_')) return 'crm_folder';
  if (path.startsWith('collections/') || path.startsWith('_journal/') || path.startsWith('meta/')) {
    return 'parquet_snapshot';
  }
  return 'attachments';
}

export class DriveDeleteProtectedError extends Error {
  readonly status: number;
  readonly code: 'DRIVE_DELETE_DISABLED' | 'DRIVE_LAST_COPY_PROTECTED';

  constructor(
    status: number,
    code: 'DRIVE_DELETE_DISABLED' | 'DRIVE_LAST_COPY_PROTECTED',
    message: string
  ) {
    super(message);
    this.name = 'DriveDeleteProtectedError';
    this.status = status;
    this.code = code;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

export type DriveDeleteInitiateKind =
  | 'customer'
  | 'internal_rotation'
  | 'internal_atomic_replace';

export function assertDriveDeleteAllowed(params: {
  workspaceId: string;
  resourceType: string;
  resourceId?: string | null;
  actorUid?: string | null;
  operation: string;
  initiateKind: DriveDeleteInitiateKind;
  policy: EffectiveDriveDeletePolicy;
  lastRecoverableCopy?: boolean;
}): void {
  if (params.lastRecoverableCopy === true) {
    logDriveProtectionEvent('[stage2-drive-delete-blocked]', {
      workspaceId: params.workspaceId,
      resourceType: params.resourceType,
      resourceId: params.resourceId ?? null,
      actorUid: params.actorUid ?? null,
      operation: params.operation,
      result: 'blocked',
      reason: 'last_verified_recoverable_copy',
      policySource: params.policy.effectiveSource,
      recoveryStatus: 'protected',
    });
    throw new DriveDeleteProtectedError(
      409,
      'DRIVE_LAST_COPY_PROTECTED',
      'Cannot delete the only verified recoverable copy of this CRM storage file.'
    );
  }

  if (
    params.initiateKind === 'internal_rotation' ||
    params.initiateKind === 'internal_atomic_replace'
  ) {
    logDriveProtectionEvent('[stage2-drive-protection]', {
      workspaceId: params.workspaceId,
      resourceType: params.resourceType,
      resourceId: params.resourceId ?? null,
      actorUid: params.actorUid ?? null,
      operation: params.operation,
      result: 'allowed_internal',
      reason: params.initiateKind,
      policySource: 'internal_authorized',
      recoveryStatus: 'verified_copy_preserved',
    });
    return;
  }

  if (!params.policy.effectiveAllowCustomerDelete) {
    logDriveProtectionEvent('[stage2-drive-delete-blocked]', {
      workspaceId: params.workspaceId,
      resourceType: params.resourceType,
      resourceId: params.resourceId ?? null,
      actorUid: params.actorUid ?? null,
      operation: params.operation,
      result: 'blocked',
      reason: 'customer_delete_disabled',
      policySource: params.policy.effectiveSource,
      recoveryStatus: 'protected',
    });
    throw new DriveDeleteProtectedError(
      403,
      'DRIVE_DELETE_DISABLED',
      'Deleting Google Drive CRM storage files and folders through Veylo is disabled by your Google Drive Protection policy.'
    );
  }

  logDriveProtectionEvent('[stage2-drive-protection]', {
    workspaceId: params.workspaceId,
    resourceType: params.resourceType,
    resourceId: params.resourceId ?? null,
    actorUid: params.actorUid ?? null,
    operation: params.operation,
    result: 'allowed',
    reason: 'customer_delete_enabled',
    policySource: params.policy.effectiveSource,
    recoveryStatus: 'not_applicable',
  });
}

export type DriveHttpErrorKind =
  | 'missing'
  | 'auth_expired'
  | 'permission_denied'
  | 'rate_limited'
  | 'network_or_transient';

export function classifyDriveHttpStatus(status: number): DriveHttpErrorKind {
  if (status === 404) return 'missing';
  if (status === 401) return 'auth_expired';
  if (status === 403) return 'permission_denied';
  if (status === 429) return 'rate_limited';
  return 'network_or_transient';
}

export interface GoogleDriveNativePermissionCapabilities {
  storageKind: 'my_drive' | 'shared_drive' | 'unknown';
  veyloDeletionBlocked: boolean;
  nativeDeleteRestrictionAvailable: boolean;
  ownerCanDeleteDirectly: boolean;
  requiresCustomerAction: boolean;
  driveRole: string | null;
  sharedDriveRoleGuidance: Array<{
    role: string;
    canDeleteOrMove: boolean;
    summary: string;
  }>;
  summary: string;
  limitationNote: string;
}

const SHARED_DRIVE_ROLE_GUIDANCE: GoogleDriveNativePermissionCapabilities['sharedDriveRoleGuidance'] = [
  {
    role: 'Contributor',
    canDeleteOrMove: false,
    summary: 'Can add and edit files, but cannot move files to trash or delete folders in the Shared Drive.',
  },
  {
    role: 'Content manager (fileOrganizer)',
    canDeleteOrMove: true,
    summary: 'Can add, edit, move, and trash files inside the Shared Drive.',
  },
  {
    role: 'Manager (organizer)',
    canDeleteOrMove: true,
    summary: 'Full access including managing members, permissions, and deleting files or the Shared Drive.',
  },
];

export async function inspectGoogleDrivePermissionCapabilities(params: {
  accessToken: string | null;
  folderId: string | null;
  effectiveAllowCustomerDelete: boolean;
  fetchImpl?: typeof fetch;
}): Promise<GoogleDriveNativePermissionCapabilities> {
  const fetchImpl = params.fetchImpl ?? fetch;
  const veyloDeletionBlocked = !params.effectiveAllowCustomerDelete;

  const fallback = (
    storageKind: GoogleDriveNativePermissionCapabilities['storageKind'],
    summary: string,
    requiresCustomerAction: boolean
  ): GoogleDriveNativePermissionCapabilities => ({
    storageKind,
    veyloDeletionBlocked,
    nativeDeleteRestrictionAvailable: storageKind === 'shared_drive',
    ownerCanDeleteDirectly: true,
    requiresCustomerAction,
    driveRole: null,
    sharedDriveRoleGuidance: SHARED_DRIVE_ROLE_GUIDANCE,
    summary,
    limitationNote:
      storageKind === 'shared_drive'
        ? 'Veylo never changes Google Drive sharing permissions or member roles automatically. A Google Workspace admin must configure Shared Drive roles directly in Google Drive.'
        : 'For personal Google My Drive accounts, the account owner retains direct delete capability in Google Drive. Veylo cannot revoke owner permissions on personal My Drive.',
  });

  if (!params.accessToken || !params.folderId) {
    return fallback(
      'unknown',
      'Connect Google Drive and verify your canonical folder to inspect native Drive permissions.',
      true
    );
  }

  try {
    const fields = encodeURIComponent('id,name,driveId,ownedByMe,capabilities(canDelete,canTrash,canDeleteChildren)');
    const resp = await fetchImpl(
      `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(params.folderId)}?fields=${fields}`,
      { headers: { Authorization: `Bearer ${params.accessToken}` } }
    );
    if (!resp.ok) {
      return fallback(
        'unknown',
        `Unable to verify native Google Drive permissions right now (HTTP ${resp.status}). Direct Google Drive deletion is not assumed blocked.`,
        true
      );
    }
    const meta = (await resp.json()) as {
      id?: string;
      driveId?: string;
      ownedByMe?: boolean;
      capabilities?: {
        canDelete?: boolean;
        canTrash?: boolean;
        canDeleteChildren?: boolean;
      };
    };

    if (meta.driveId) {
      const canDeleteOrTrash = Boolean(meta.capabilities?.canDelete || meta.capabilities?.canTrash);
      let inferredRole: string | null = null;
      if (meta.capabilities?.canDeleteChildren === true && meta.capabilities?.canDelete === true) {
        inferredRole = 'organizer_or_fileOrganizer';
      } else if (meta.capabilities?.canDelete === false && meta.capabilities?.canTrash === false) {
        inferredRole = 'contributor_or_lower';
      }
      return {
        storageKind: 'shared_drive',
        veyloDeletionBlocked,
        nativeDeleteRestrictionAvailable: true,
        ownerCanDeleteDirectly: canDeleteOrTrash,
        requiresCustomerAction: canDeleteOrTrash,
        driveRole: inferredRole,
        sharedDriveRoleGuidance: SHARED_DRIVE_ROLE_GUIDANCE,
        summary: canDeleteOrTrash
          ? 'This workspace uses a Google Workspace Shared Drive. The connected account currently has delete/trash capability; assign Contributor role in Google Drive to restrict direct deletion.'
          : 'This workspace uses a Google Workspace Shared Drive where the connected account cannot directly delete or trash the canonical folder.',
        limitationNote:
          'Veylo never modifies Shared Drive memberships or roles automatically. Managers retain full control in Google Workspace.',
      };
    }

    return fallback(
      'my_drive',
      'This workspace uses a personal Google My Drive folder. The Google Drive account owner can still delete files directly in Google Drive.',
      false
    );
  } catch {
    return fallback(
      'unknown',
      'Unable to inspect native Google Drive permissions due to a network error. Direct Google Drive deletion is not assumed blocked.',
      true
    );
  }
}
