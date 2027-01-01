import crypto from 'node:crypto';
import {
  runAdvisoryLockTransaction,
  type PostgresExecutor,
  type PostgresQueryable,
} from './postgresPool.ts';
import {
  createWorkspaceLifecycleService,
  recordOwnershipAuditEvent,
  WorkspaceLifecycleError,
} from './workspaceLifecycleService.ts';

export type DriveHandoverKind = 'admin_transfer' | 'staff_departure';
export type DriveHandoverDriveType =
  | 'my_drive_personal'
  | 'my_drive_workspace'
  | 'shared_drive'
  | 'unknown';

export type DriveHandoverStatus =
  | 'initiated'
  | 'source_authorization_pending'
  | 'destination_authorization_pending'
  | 'inventory_in_progress'
  | 'ownership_transfer_in_progress'
  | 'copy_in_progress'
  | 'verification_in_progress'
  | 'cutover_ready'
  | 'destination_activated'
  | 'old_connection_retirement_pending'
  | 'completed'
  | 'failed_recoverable';

export type HandoverItemStrategy =
  | 'preserve_shared_drive'
  | 'ownership_transfer'
  | 'copy_stream'
  | 'skip';

export type HandoverItemStatus =
  | 'pending'
  | 'ownership_requested'
  | 'ownership_accepted'
  | 'copied'
  | 'verified'
  | 'skipped'
  | 'failed';

export interface DriveInventoryEntry {
  sourceDriveId: string;
  sourceParentId: string | null;
  sourceName?: string;
  itemKind: 'folder' | 'file';
  mimeType: string;
  sizeBytes: number;
  sourceSha256?: string | null;
  md5Checksum?: string | null;
  isShortcut?: boolean;
  shortcutTargetId?: string | null;
  ownedByMe?: boolean;
  canCopy?: boolean;
  driveOwnerEmail?: string | null;
  ownershipTransferEligible?: boolean;
  skipReason?: string | null;
}

export interface DriveHandoverMigration {
  id: string;
  workspaceId: string;
  handoverKind: DriveHandoverKind;
  sourceOwnerUid: string;
  destinationOwnerUid: string;
  driveType: DriveHandoverDriveType;
  status: DriveHandoverStatus;
  sourceRootFolderId: string | null;
  destinationRootFolderId: string | null;
  sharedDriveId: string | null;
  sourceGoogleAccount: string | null;
  destinationGoogleAccount: string | null;
  sourceTokenRef: string | null;
  destinationTokenRef: string | null;
  sourceAuthorizedAt: string | null;
  destinationAuthorizedAt: string | null;
  estimatedSizeBytes: number;
  totalDiscoveredFolders: number;
  totalDiscoveredFiles: number;
  ownershipTransfersRequested: number;
  ownershipTransfersAccepted: number;
  filesCopied: number;
  filesVerified: number;
  filesSkipped: number;
  filesFailed: number;
  inventoryWatermarkSeq: number;
  checkpointCursor: string | null;
  pendingFolderQueue: string[];
  lastErrorCode: string | null;
  lastErrorMessage: string | null;
  idempotencyKey: string | null;
  startedByUid: string;
  activatedAt: string | null;
  completedAt: string | null;
  createdAt: string;
  updatedAt: string;
}

export interface DriveHandoverItem {
  migrationId: string;
  sourceDriveId: string;
  destinationDriveId: string | null;
  sourceParentId: string | null;
  destinationParentId: string | null;
  sourceName: string;
  itemKind: 'folder' | 'file';
  mimeType: string;
  sizeBytes: number;
  sourceSha256: string | null;
  destinationSha256: string | null;
  md5Checksum: string | null;
  isShortcut: boolean;
  shortcutTargetId: string | null;
  ownedByMe: boolean;
  canCopy: boolean;
  driveOwnerEmail: string | null;
  resumableSessionUri: string | null;
  bytesTransferred: number;
  transferStrategy: HandoverItemStrategy;
  status: HandoverItemStatus;
  skipReason: string | null;
  errorCode: string | null;
  errorMessage: string | null;
  attempts: number;
  verificationDetails: Record<string, unknown>;
  verifiedAt: string | null;
}

export interface DriveHandoverAdapter {
  /** True when the adapter enumerates one folder at a time using BFS pending_folder_queue_json. */
  supportsFolderQueueTraversal?: boolean;

  /** Shared Drive organizer verification (MUST NOT copy files on Shared Drives). */
  verifySharedDriveOrganizer?(params: {
    sharedDriveId: string;
    destinationGoogleAccount: string;
  }): Promise<{ isOrganizer: boolean; reason?: string; errorCode?: string }>;

  /** Paginated Drive inventory fetcher. Returns one page at a time. */
  listInventoryPage?(params: {
    sourceRootFolderId: string;
    folderId?: string;
    cursor: string | null;
  }): Promise<{ items: DriveInventoryEntry[]; nextCursor: string | null }>;

  /** Consumer / Workspace ownership transfer request & read-back verification (only return accepted=true if API confirmed!). */
  requestAndVerifyOwnershipTransfer?(params: {
    item: DriveHandoverItem;
    destinationGoogleAccount: string;
    destinationParentId?: string | null;
  }): Promise<{ requested: boolean; accepted: boolean; reason?: string }>;

  /** Streaming copy + resumable upload for a single item (never buffers entire Drive in memory). */
  streamCopyItem?(params: {
    item: DriveHandoverItem;
    destinationParentId: string | null;
    destinationGoogleAccount: string;
  }): Promise<{
    destinationDriveId: string;
    destinationSha256: string | null;
    sourceSha256?: string | null;
  }>;

  /** Pre-cutover destination integrity & Parquet/ZSTD check. */
  verifyItemIntegrity?(params: {
    item: DriveHandoverItem;
  }): Promise<{ ok: boolean; reason?: string; details?: Record<string, unknown> }>;
}

export class DriveHandoverError extends WorkspaceLifecycleError {
  readonly retryable: boolean;

  constructor(status: number, code: string, message: string, retryable = false) {
    super(status, code, message);
    this.name = 'DriveHandoverError';
    this.retryable = retryable;
  }
}

export function classifyDriveHandoverHttpError(status: number): {
  code: string;
  retryable: boolean;
} {
  if (status === 401) return { code: 'DRIVE_AUTH_EXPIRED', retryable: false };
  if (status === 403) return { code: 'DRIVE_PERMISSION_DENIED', retryable: false };
  if (status === 404) return { code: 'DRIVE_SOURCE_NOT_FOUND', retryable: false };
  if (status === 410) return { code: 'DRIVE_SESSION_EXPIRED', retryable: true };
  if (status === 416) return { code: 'DRIVE_RANGE_NOT_SATISFIABLE', retryable: true };
  if (status === 429) return { code: 'DRIVE_RATE_LIMITED', retryable: true };
  if (status >= 500) return { code: 'DRIVE_UPSTREAM_ERROR', retryable: true };
  return { code: 'DRIVE_HANDOVER_FAILED', retryable: false };
}

function parseJsonStringArray(raw: unknown): string[] {
  if (Array.isArray(raw)) {
    return raw.map((v) => String(v || '').trim()).filter(Boolean);
  }
  if (typeof raw === 'string' && raw.trim()) {
    try {
      const parsed = JSON.parse(raw);
      if (Array.isArray(parsed)) {
        return parsed.map((v) => String(v || '').trim()).filter(Boolean);
      }
    } catch {
      return [];
    }
  }
  return [];
}

function parseJsonObject(raw: unknown): Record<string, unknown> {
  if (raw && typeof raw === 'object' && !Array.isArray(raw)) {
    return raw as Record<string, unknown>;
  }
  if (typeof raw === 'string' && raw.trim()) {
    try {
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      return {};
    }
  }
  return {};
}

function mapMigrationRow(row: Record<string, unknown>): DriveHandoverMigration {
  return {
    id: String(row.id),
    workspaceId: String(row.workspace_id),
    handoverKind: String(row.handover_kind) as DriveHandoverKind,
    sourceOwnerUid: String(row.source_owner_uid),
    destinationOwnerUid: String(row.destination_owner_uid),
    driveType: String(row.drive_type) as DriveHandoverDriveType,
    status: String(row.status) as DriveHandoverStatus,
    sourceRootFolderId: row.source_root_folder_id ? String(row.source_root_folder_id) : null,
    destinationRootFolderId: row.destination_root_folder_id ? String(row.destination_root_folder_id) : null,
    sharedDriveId: row.shared_drive_id ? String(row.shared_drive_id) : null,
    sourceGoogleAccount: row.source_google_account ? String(row.source_google_account) : null,
    destinationGoogleAccount: row.destination_google_account ? String(row.destination_google_account) : null,
    sourceTokenRef: row.source_token_ref ? String(row.source_token_ref) : null,
    destinationTokenRef: row.destination_token_ref ? String(row.destination_token_ref) : null,
    sourceAuthorizedAt: row.source_authorized_at
      ? new Date(String(row.source_authorized_at)).toISOString()
      : null,
    destinationAuthorizedAt: row.destination_authorized_at
      ? new Date(String(row.destination_authorized_at)).toISOString()
      : null,
    estimatedSizeBytes: Number(row.estimated_size_bytes || 0),
    totalDiscoveredFolders: Number(row.total_discovered_folders || 0),
    totalDiscoveredFiles: Number(row.total_discovered_files || 0),
    ownershipTransfersRequested: Number(row.ownership_transfers_requested || 0),
    ownershipTransfersAccepted: Number(row.ownership_transfers_accepted || 0),
    filesCopied: Number(row.files_copied || 0),
    filesVerified: Number(row.files_verified || 0),
    filesSkipped: Number(row.files_skipped || 0),
    filesFailed: Number(row.files_failed || 0),
    inventoryWatermarkSeq: Number(row.inventory_watermark_seq || 0),
    checkpointCursor: row.checkpoint_cursor ? String(row.checkpoint_cursor) : null,
    pendingFolderQueue: parseJsonStringArray(row.pending_folder_queue_json),
    lastErrorCode: row.last_error_code ? String(row.last_error_code) : null,
    lastErrorMessage: row.last_error_message ? String(row.last_error_message) : null,
    idempotencyKey: row.idempotency_key ? String(row.idempotency_key) : null,
    startedByUid: String(row.started_by_uid),
    activatedAt: row.activated_at ? new Date(String(row.activated_at)).toISOString() : null,
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

function mapItemRow(row: Record<string, unknown>): DriveHandoverItem {
  return {
    migrationId: String(row.migration_id),
    sourceDriveId: String(row.source_drive_id),
    destinationDriveId: row.destination_drive_id ? String(row.destination_drive_id) : null,
    sourceParentId: row.source_parent_id ? String(row.source_parent_id) : null,
    destinationParentId: row.destination_parent_id ? String(row.destination_parent_id) : null,
    sourceName: row.source_name ? String(row.source_name) : String(row.source_drive_id),
    itemKind: String(row.item_kind) as 'folder' | 'file',
    mimeType: String(row.mime_type || 'application/octet-stream'),
    sizeBytes: Number(row.size_bytes || 0),
    sourceSha256: row.source_sha256 ? String(row.source_sha256) : null,
    destinationSha256: row.destination_sha256 ? String(row.destination_sha256) : null,
    md5Checksum: row.md5_checksum ? String(row.md5_checksum) : null,
    isShortcut: Boolean(row.is_shortcut),
    shortcutTargetId: row.shortcut_target_id ? String(row.shortcut_target_id) : null,
    ownedByMe: Boolean(row.owned_by_me),
    canCopy: row.can_copy === undefined || row.can_copy === null ? true : Boolean(row.can_copy),
    driveOwnerEmail: row.drive_owner_email ? String(row.drive_owner_email) : null,
    resumableSessionUri: row.resumable_session_uri ? String(row.resumable_session_uri) : null,
    bytesTransferred: Number(row.bytes_transferred || 0),
    transferStrategy: String(row.transfer_strategy) as HandoverItemStrategy,
    status: String(row.status) as HandoverItemStatus,
    skipReason: row.skip_reason ? String(row.skip_reason) : null,
    errorCode: row.error_code ? String(row.error_code) : null,
    errorMessage: row.error_message ? String(row.error_message) : null,
    attempts: Number(row.attempts || 0),
    verificationDetails: parseJsonObject(row.verification_details_json),
    verifiedAt: row.verified_at ? new Date(String(row.verified_at)).toISOString() : null,
  };
}

async function runBoundedConcurrency<T>(
  items: T[],
  concurrency: number,
  worker: (item: T) => Promise<void>
): Promise<void> {
  const limit = Math.max(1, Math.min(8, Math.floor(concurrency)));
  let idx = 0;
  const runners = Array.from({ length: Math.min(limit, items.length) }, async () => {
    while (idx < items.length) {
      const current = items[idx++];
      await worker(current);
    }
  });
  await Promise.all(runners);
}

/**
 * Orders folders topologically (root / parent before children) so every child folder
 * resolves its destinationParentId cleanly during multi-level copy.
 */
function sortFoldersTopologically(folders: DriveHandoverItem[]): DriveHandoverItem[] {
  const folderById = new Map<string, DriveHandoverItem>();
  for (const f of folders) folderById.set(f.sourceDriveId, f);

  const depthMemo = new Map<string, number>();
  const visiting = new Set<string>();
  const computeDepth = (id: string): number => {
    if (depthMemo.has(id)) return depthMemo.get(id)!;
    if (visiting.has(id)) return 0;
    visiting.add(id);
    const node = folderById.get(id);
    const depth =
      node && node.sourceParentId && folderById.has(node.sourceParentId)
        ? 1 + computeDepth(node.sourceParentId)
        : 0;
    visiting.delete(id);
    depthMemo.set(id, depth);
    return depth;
  };

  return [...folders].sort((a, b) => {
    const da = computeDepth(a.sourceDriveId);
    const db = computeDepth(b.sourceDriveId);
    if (da !== db) return da - db;
    return a.sourceDriveId.localeCompare(b.sourceDriveId);
  });
}

/**
 * Atomically remaps ALL Stage 2 PostgreSQL Google Drive canonical IDs within an active
 * transaction after verified handover completion. Strictly workspace-isolated and only
 * maps verified sourceDriveId -> destinationDriveId entries.
 */
export async function cutoverStage2DriveReferencesInTx(
  tx: PostgresQueryable,
  params: {
    workspaceId: string;
    migration: DriveHandoverMigration;
    idMap: Record<string, string>;
    destinationRootFolderId: string | null;
    promotedTokenRef?: string | null;
  }
): Promise<{ tablesUpdated: number }> {
  const { workspaceId, migration, idMap, destinationRootFolderId, promotedTokenRef } = params;
  const remap = (oldId: string | null | undefined): string | null => {
    if (!oldId) return oldId ?? null;
    return idMap[oldId] ?? oldId;
  };

  let tablesUpdated = 0;

  // 1. workspace_drive_connections
  const connRes = await tx.query<Record<string, unknown>>(
    `SELECT * FROM workspace_drive_connections WHERE workspace_id = $1 FOR UPDATE`,
    [workspaceId]
  );
  if (connRes.rows[0]) {
    const c = connRes.rows[0];
    const nextRoot =
      destinationRootFolderId ??
      remap(c.root_folder_id ? String(c.root_folder_id) : null);
    const nextWsRoot =
      remap(c.workspace_root_folder_id ? String(c.workspace_root_folder_id) : null) ??
      nextRoot;
    const nextMembersRoot = remap(
      c.members_folder_id ? String(c.members_folder_id) : null
    );
    await tx.query(
      `UPDATE workspace_drive_connections
       SET root_folder_id = $2,
           workspace_root_folder_id = $3,
           members_folder_id = $4,
           google_account_id = COALESCE($5, google_account_id),
           encrypted_refresh_token_reference = COALESCE($6, encrypted_refresh_token_reference),
           connected_by_user_id = $7,
           connection_status = 'connected',
           last_error = NULL,
           verified_at = NOW(),
           updated_at = NOW()
       WHERE workspace_id = $1`,
      [
        workspaceId,
        nextRoot,
        nextWsRoot,
        nextMembersRoot,
        migration.destinationGoogleAccount ?? null,
        promotedTokenRef ?? migration.destinationTokenRef ?? null,
        migration.destinationOwnerUid,
      ]
    );
    tablesUpdated += 1;
  }

  // 2. workspace_member_drive_folders
  const memberRes = await tx.query<Record<string, unknown>>(
    `SELECT * FROM workspace_member_drive_folders WHERE workspace_id = $1`,
    [workspaceId]
  );
  for (const m of memberRes.rows) {
    const nextMemberRoot = remap(m.member_root_folder_id ? String(m.member_root_folder_id) : null);
    const nextCrm = remap(m.crm_folder_id ? String(m.crm_folder_id) : null);
    const nextOther = remap(
      m.other_collections_folder_id ? String(m.other_collections_folder_id) : null
    );
    const nextImports = remap(m.imports_folder_id ? String(m.imports_folder_id) : null);
    const nextAttachments = remap(m.attachments_folder_id ? String(m.attachments_folder_id) : null);
    const nextExports = remap(m.exports_folder_id ? String(m.exports_folder_id) : null);
    const nextDocs = remap(m.documents_folder_id ? String(m.documents_folder_id) : null);
    const changed =
      nextMemberRoot !== (m.member_root_folder_id ?? null) ||
      nextCrm !== (m.crm_folder_id ?? null) ||
      nextOther !== (m.other_collections_folder_id ?? null) ||
      nextImports !== (m.imports_folder_id ?? null) ||
      nextAttachments !== (m.attachments_folder_id ?? null) ||
      nextExports !== (m.exports_folder_id ?? null) ||
      nextDocs !== (m.documents_folder_id ?? null);

    if (changed) {
      await tx.query(
        `UPDATE workspace_member_drive_folders
         SET member_root_folder_id = $3,
             crm_folder_id = $4,
             other_collections_folder_id = $5,
             imports_folder_id = $6,
             attachments_folder_id = $7,
             exports_folder_id = $8,
             documents_folder_id = $9,
             verified_at = NOW(),
             updated_at = NOW()
         WHERE workspace_id = $1 AND user_id = $2`,
        [
          workspaceId,
          String(m.user_id),
          nextMemberRoot,
          nextCrm,
          nextOther,
          nextImports,
          nextAttachments,
          nextExports,
          nextDocs,
        ]
      );
      tablesUpdated += 1;
    }
  }

  // 3. workspace_shared_drive_folders
  const sharedRes = await tx.query<Record<string, unknown>>(
    `SELECT * FROM workspace_shared_drive_folders WHERE workspace_id = $1`,
    [workspaceId]
  );
  if (sharedRes.rows[0]) {
    const s = sharedRes.rows[0];
    const nextSharedRoot = remap(s.shared_root_folder_id ? String(s.shared_root_folder_id) : null);
    const nextSharedFiles = remap(s.shared_files_folder_id ? String(s.shared_files_folder_id) : null);
    const nextSharedDocs = remap(
      s.shared_documents_folder_id ? String(s.shared_documents_folder_id) : null
    );
    if (
      nextSharedRoot !== (s.shared_root_folder_id ?? null) ||
      nextSharedFiles !== (s.shared_files_folder_id ?? null) ||
      nextSharedDocs !== (s.shared_documents_folder_id ?? null)
    ) {
      await tx.query(
        `UPDATE workspace_shared_drive_folders
         SET shared_root_folder_id = $2,
             shared_files_folder_id = $3,
             shared_documents_folder_id = $4,
             verified_at = NOW(),
             updated_at = NOW()
         WHERE workspace_id = $1`,
        [workspaceId, nextSharedRoot, nextSharedFiles, nextSharedDocs]
      );
      tablesUpdated += 1;
    }
  }

  // 4. workspace_drive_files
  const filesRes = await tx.query<Record<string, unknown>>(
    `SELECT * FROM workspace_drive_files WHERE workspace_id = $1`,
    [workspaceId]
  );
  for (const f of filesRes.rows) {
    const oldDriveId = String(f.drive_file_id);
    const nextDriveId = idMap[oldDriveId] ?? oldDriveId;
    const oldParentId = String(f.parent_folder_id);
    const nextParentId = idMap[oldParentId] ?? oldParentId;
    const oldMemberFolder = f.member_folder_id ? String(f.member_folder_id) : null;
    const nextMemberFolder = remap(oldMemberFolder);
    const mappedOwnerUid =
      idMap[oldDriveId] && String(f.owner_uid) === migration.sourceOwnerUid
        ? migration.destinationOwnerUid
        : String(f.owner_uid);

    if (
      nextDriveId !== oldDriveId ||
      nextParentId !== oldParentId ||
      nextMemberFolder !== oldMemberFolder ||
      mappedOwnerUid !== String(f.owner_uid)
    ) {
      await tx.query(
        `UPDATE workspace_drive_files
         SET drive_file_id = $3,
             parent_folder_id = $4,
             member_folder_id = $5,
             owner_uid = $6,
             updated_at = NOW()
         WHERE workspace_id = $1 AND id = $2`,
        [workspaceId, f.id, nextDriveId, nextParentId, nextMemberFolder, mappedOwnerUid]
      );
      tablesUpdated += 1;
    }
  }

  // 5. workspace_drive_collection_sync
  const colRes = await tx.query<Record<string, unknown>>(
    `SELECT * FROM workspace_drive_collection_sync WHERE workspace_id = $1`,
    [workspaceId]
  );
  for (const cs of colRes.rows) {
    const nextColFolder = remap(cs.collection_folder_id ? String(cs.collection_folder_id) : null);
    const nextSnapsFolder = remap(cs.snapshots_folder_id ? String(cs.snapshots_folder_id) : null);
    const nextJournalFolder = remap(cs.journal_folder_id ? String(cs.journal_folder_id) : null);
    const nextManifestFile = remap(cs.manifest_file_id ? String(cs.manifest_file_id) : null);
    const nextSchemaFile = remap(cs.schema_file_id ? String(cs.schema_file_id) : null);
    const nextLatestSnap = remap(
      cs.latest_snapshot_file_id ? String(cs.latest_snapshot_file_id) : null
    );
    const nextJournalFile = remap(cs.journal_file_id ? String(cs.journal_file_id) : null);

    let prevChanged = false;
    let nextPrevSnapshots: unknown = cs.previous_snapshots_json ?? [];
    const parsedPrev = Array.isArray(cs.previous_snapshots_json)
      ? cs.previous_snapshots_json
      : typeof cs.previous_snapshots_json === 'string'
        ? (() => {
            try {
              const p = JSON.parse(String(cs.previous_snapshots_json));
              return Array.isArray(p) ? p : [];
            } catch {
              return [];
            }
          })()
        : [];
    const remappedPrev = parsedPrev.map((entry) => {
      if (entry && typeof entry === 'object' && 'driveFileId' in entry) {
        const oldSnapId = String((entry as { driveFileId?: unknown }).driveFileId || '');
        if (oldSnapId && idMap[oldSnapId] && idMap[oldSnapId] !== oldSnapId) {
          prevChanged = true;
          return { ...entry, driveFileId: idMap[oldSnapId] };
        }
      }
      return entry;
    });
    nextPrevSnapshots = remappedPrev;

    const changed =
      prevChanged ||
      nextColFolder !== (cs.collection_folder_id ?? null) ||
      nextSnapsFolder !== (cs.snapshots_folder_id ?? null) ||
      nextJournalFolder !== (cs.journal_folder_id ?? null) ||
      nextManifestFile !== (cs.manifest_file_id ?? null) ||
      nextSchemaFile !== (cs.schema_file_id ?? null) ||
      nextLatestSnap !== (cs.latest_snapshot_file_id ?? null) ||
      nextJournalFile !== (cs.journal_file_id ?? null);

    if (changed) {
      await tx.query(
        `UPDATE workspace_drive_collection_sync
         SET collection_folder_id = $4,
             snapshots_folder_id = $5,
             journal_folder_id = $6,
             manifest_file_id = $7,
             schema_file_id = $8,
             latest_snapshot_file_id = $9,
             journal_file_id = $10,
             previous_snapshots_json = $11::jsonb,
             last_verified_at = NOW(),
             updated_at = NOW()
         WHERE workspace_id = $1 AND owner_uid = $2 AND collection_name = $3`,
        [
          workspaceId,
          String(cs.owner_uid),
          String(cs.collection_name),
          nextColFolder,
          nextSnapsFolder,
          nextJournalFolder,
          nextManifestFile,
          nextSchemaFile,
          nextLatestSnap,
          nextJournalFile,
          JSON.stringify(nextPrevSnapshots),
        ]
      );
      tablesUpdated += 1;
    }
  }

  // 6. workspace_drive_folder_identities
  const identRes = await tx.query<Record<string, unknown>>(
    `SELECT * FROM workspace_drive_folder_identities WHERE workspace_id = $1`,
    [workspaceId]
  );
  for (const ident of identRes.rows) {
    const oldFolderId = String(ident.drive_folder_id);
    const nextFolderId = idMap[oldFolderId] ?? oldFolderId;
    const oldParentId = ident.parent_folder_id ? String(ident.parent_folder_id) : null;
    const nextParentId = remap(oldParentId);
    if (nextFolderId !== oldFolderId || nextParentId !== oldParentId) {
      await tx.query(
        `UPDATE workspace_drive_folder_identities
         SET previous_drive_folder_id = CASE WHEN $3 <> drive_folder_id THEN drive_folder_id ELSE previous_drive_folder_id END,
             drive_folder_id = $3,
             parent_folder_id = $4,
             replaced_at = CASE WHEN $3 <> drive_folder_id THEN NOW() ELSE replaced_at END,
             verification_status = 'verified',
             verified_at = NOW(),
             updated_at = NOW()
         WHERE workspace_id = $1 AND folder_key = $2`,
        [workspaceId, String(ident.folder_key), nextFolderId, nextParentId]
      );
      tablesUpdated += 1;
    }
  }

  return { tablesUpdated };
}

export interface DriveHandoverServiceOptions {
  leaseTtlMs?: number;
  nowMs?: () => number;
}

export function createDriveHandoverService(
  executor: PostgresExecutor,
  serviceOptions: DriveHandoverServiceOptions = {}
) {
  const lifecycle = createWorkspaceLifecycleService(executor);
  const defaultLeaseTtlMs = Math.max(5_000, serviceOptions.leaseTtlMs ?? 90_000);
  const nowMs = serviceOptions.nowMs ?? (() => Date.now());

  async function claimPhaseLease(
    migrationId: string,
    leaseOwner?: string,
    leaseTtlMs = defaultLeaseTtlMs
  ): Promise<{ acquired: boolean; leaseOwner: string; leaseExpiresAtIso: string | null }> {
    const owner = leaseOwner || `dh_worker_${process.pid}_${crypto.randomBytes(6).toString('hex')}`;
    const nowIso = new Date(nowMs()).toISOString();
    const expiresAtIso = new Date(nowMs() + Math.max(5_000, leaseTtlMs)).toISOString();
    const res = await executor.query<{ id: string }>(
      `UPDATE workspace_drive_handover_migrations
       SET lease_owner = $2,
           lease_expires_at = $3::timestamptz,
           updated_at = NOW()
       WHERE id = $1
         AND (
           lease_owner IS NULL
           OR lease_owner = $2
           OR lease_expires_at IS NULL
           OR lease_expires_at < $4::timestamptz
         )
       RETURNING id`,
      [migrationId, owner, expiresAtIso, nowIso]
    );
    return {
      acquired: res.rows.length > 0,
      leaseOwner: owner,
      leaseExpiresAtIso: res.rows.length > 0 ? expiresAtIso : null,
    };
  }

  async function renewPhaseLease(
    migrationId: string,
    leaseOwner: string,
    leaseTtlMs = defaultLeaseTtlMs
  ): Promise<boolean> {
    const expiresAtIso = new Date(nowMs() + Math.max(5_000, leaseTtlMs)).toISOString();
    const res = await executor.query<{ id: string }>(
      `UPDATE workspace_drive_handover_migrations
       SET lease_expires_at = $3::timestamptz,
           updated_at = NOW()
       WHERE id = $1 AND lease_owner = $2
       RETURNING id`,
      [migrationId, leaseOwner, expiresAtIso]
    );
    return res.rows.length > 0;
  }

  async function releasePhaseLease(
    migrationId: string,
    leaseOwner: string
  ): Promise<void> {
    await executor
      .query(
        `UPDATE workspace_drive_handover_migrations
         SET lease_owner = NULL,
             lease_expires_at = NULL,
             updated_at = NOW()
         WHERE id = $1 AND lease_owner = $2`,
        [migrationId, leaseOwner]
      )
      .catch(() => undefined);
  }

  async function withPhaseLease<T>(
    migrationId: string,
    fn: (leaseOwner: string) => Promise<T>,
    opts: { leaseOwner?: string; leaseTtlMs?: number } = {}
  ): Promise<{ acquired: boolean; result?: T }> {
    const ttlMs = Math.max(5_000, opts.leaseTtlMs ?? defaultLeaseTtlMs);
    const claim = await claimPhaseLease(migrationId, opts.leaseOwner, ttlMs);
    if (!claim.acquired) {
      return { acquired: false };
    }
    const heartbeatIntervalMs = Math.max(2_000, Math.floor(ttlMs / 3));
    const heartbeatTimer = setInterval(() => {
      void renewPhaseLease(migrationId, claim.leaseOwner, ttlMs).catch(() => undefined);
    }, heartbeatIntervalMs);
    heartbeatTimer.unref?.();
    try {
      const result = await fn(claim.leaseOwner);
      return { acquired: true, result };
    } finally {
      clearInterval(heartbeatTimer);
      await releasePhaseLease(migrationId, claim.leaseOwner);
    }
  }

  async function refreshMigrationCounts(migrationId: string): Promise<DriveHandoverMigration> {
    const agg = await executor.query<Record<string, unknown>>(
      `SELECT
         COUNT(*) FILTER (WHERE item_kind = 'folder')::int AS folders,
         COUNT(*) FILTER (WHERE item_kind = 'file')::int AS files,
         COALESCE(SUM(size_bytes), 0)::bigint AS total_bytes,
         COUNT(*) FILTER (WHERE transfer_strategy = 'ownership_transfer' AND status IN ('ownership_requested', 'ownership_accepted', 'verified'))::int AS own_req,
         COUNT(*) FILTER (WHERE transfer_strategy = 'ownership_transfer' AND status IN ('ownership_accepted', 'verified'))::int AS own_acc,
         COUNT(*) FILTER (WHERE status = 'copied' OR (status = 'verified' AND transfer_strategy = 'copy_stream'))::int AS copied,
         COUNT(*) FILTER (WHERE status = 'verified')::int AS verified,
         COUNT(*) FILTER (WHERE status = 'skipped')::int AS skipped,
         COUNT(*) FILTER (WHERE status = 'failed')::int AS failed
       FROM workspace_drive_handover_items
       WHERE migration_id = $1`,
      [migrationId]
    );
    const a = agg.rows[0] || {};
    const updated = await executor.query<Record<string, unknown>>(
      `UPDATE workspace_drive_handover_migrations
       SET total_discovered_folders = $2,
           total_discovered_files = $3,
           estimated_size_bytes = $4,
           ownership_transfers_requested = $5,
           ownership_transfers_accepted = $6,
           files_copied = $7,
           files_verified = $8,
           files_skipped = $9,
           files_failed = $10,
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [
        migrationId,
        Number(a.folders || 0),
        Number(a.files || 0),
        Number(a.total_bytes || 0),
        Number(a.own_req || 0),
        Number(a.own_acc || 0),
        Number(a.copied || 0),
        Number(a.verified || 0),
        Number(a.skipped || 0),
        Number(a.failed || 0),
      ]
    );
    return mapMigrationRow(updated.rows[0]);
  }

  async function readSyncWatermarkSeq(
    workspaceId: string,
    queryable: PostgresQueryable = executor
  ): Promise<number> {
    try {
      const res = await queryable.query<{ max_seq: string | null }>(
        `SELECT MAX(seq_no)::text AS max_seq FROM sync_operations WHERE workspace_id = $1`,
        [workspaceId]
      );
      return Number(res.rows[0]?.max_seq || 0);
    } catch {
      return 0;
    }
  }

  async function markMigrationFailed(
    migrationId: string,
    code: string,
    message: string
  ): Promise<DriveHandoverMigration> {
    await refreshMigrationCounts(migrationId).catch(() => undefined);
    const res = await executor.query<Record<string, unknown>>(
      `UPDATE workspace_drive_handover_migrations
       SET status = 'failed_recoverable',
           last_error_code = $2,
           last_error_message = $3,
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [migrationId, code.slice(0, 80), message.slice(0, 280)]
    );
    return mapMigrationRow(res.rows[0]);
  }

  async function executeTransfersUnlocked(params: {
    migration: DriveHandoverMigration;
    items: DriveHandoverItem[];
    adapter: DriveHandoverAdapter;
    concurrency?: number;
  }): Promise<DriveHandoverMigration> {
    const { migration, items, adapter } = params;
    if (migration.driveType === 'shared_drive') {
      return migration;
    }

    const pendingItems = items.filter(
      (i) => i.status === 'pending' || i.status === 'ownership_requested' || i.status === 'failed'
    );
    const destAccount = migration.destinationGoogleAccount || '';
    const parentIdMap = new Map<string, string>();
    for (const item of items) {
      if (item.destinationDriveId) {
        parentIdMap.set(item.sourceDriveId, item.destinationDriveId);
      }
    }

    // Helper to copy a single folder or file via streaming upload
    const copyOne = async (item: DriveHandoverItem) => {
      if (!adapter.streamCopyItem) {
        await executor.query(
          `UPDATE workspace_drive_handover_items
           SET status = 'failed',
               error_code = 'COPY_ADAPTER_MISSING',
               error_message = 'Streaming copy adapter is not configured.',
               attempts = attempts + 1,
               updated_at = NOW()
           WHERE migration_id = $1 AND source_drive_id = $2`,
          [migration.id, item.sourceDriveId]
        );
        return;
      }
      try {
        const destParent = item.sourceParentId
          ? parentIdMap.get(item.sourceParentId) ?? null
          : null;
        const copied = await adapter.streamCopyItem({
          item,
          destinationParentId: destParent,
          destinationGoogleAccount: destAccount,
        });
        parentIdMap.set(item.sourceDriveId, copied.destinationDriveId);
        await executor.query(
          `UPDATE workspace_drive_handover_items
           SET status = 'copied',
               destination_drive_id = $3,
               destination_parent_id = $4,
               destination_sha256 = $5,
               source_sha256 = COALESCE($6, source_sha256),
               resumable_session_uri = NULL,
               attempts = attempts + 1,
               error_code = NULL,
               error_message = NULL,
               updated_at = NOW()
           WHERE migration_id = $1 AND source_drive_id = $2`,
          [
            migration.id,
            item.sourceDriveId,
            copied.destinationDriveId,
            destParent,
            copied.destinationSha256,
            copied.sourceSha256 ?? null,
          ]
        );
      } catch (err) {
        const rawStatus =
          typeof (err as { status?: unknown })?.status === 'number'
            ? Number((err as { status: number }).status)
            : 500;
        const classified = classifyDriveHandoverHttpError(rawStatus);
        const msg = (err instanceof Error ? err.message : String(err)).slice(0, 280);
        await executor.query(
          `UPDATE workspace_drive_handover_items
           SET status = 'failed',
               error_code = $3,
               error_message = $4,
               attempts = attempts + 1,
               updated_at = NOW()
           WHERE migration_id = $1 AND source_drive_id = $2`,
          [migration.id, item.sourceDriveId, classified.code, msg]
        );
      }
    };

    // 1. Recreate destination folder hierarchy topologically FIRST so parentIdMap
    // holds canonical destination folder IDs before ownership transfers move files into them.
    const copyFolders = sortFoldersTopologically(
      items.filter(
        (i) =>
          i.transferStrategy === 'copy_stream' &&
          i.itemKind === 'folder' &&
          i.status !== 'copied' &&
          i.status !== 'verified' &&
          i.status !== 'skipped'
      )
    );
    if (copyFolders.length > 0) {
      await executor.query(
        `UPDATE workspace_drive_handover_migrations
         SET status = 'copy_in_progress', updated_at = NOW()
         WHERE id = $1`,
        [migration.id]
      );
      for (const folder of copyFolders) {
        await copyOne(folder);
      }
    }

    // 2. Direct / consumer ownership transfers (only accepted if verified by Google API!)
    const ownershipCandidatesRaw = pendingItems.filter(
      (i) => i.transferStrategy === 'ownership_transfer'
    );
    const ownershipCandidates = [
      ...sortFoldersTopologically(ownershipCandidatesRaw.filter((i) => i.itemKind === 'folder')),
      ...ownershipCandidatesRaw.filter((i) => i.itemKind !== 'folder'),
    ];
    if (ownershipCandidates.length > 0) {
      await executor.query(
        `UPDATE workspace_drive_handover_migrations
         SET status = 'ownership_transfer_in_progress', updated_at = NOW()
         WHERE id = $1`,
        [migration.id]
      );
      for (const item of ownershipCandidates) {
        if (!adapter.requestAndVerifyOwnershipTransfer) {
          await executor.query(
            `UPDATE workspace_drive_handover_items
             SET transfer_strategy = 'copy_stream', updated_at = NOW()
             WHERE migration_id = $1 AND source_drive_id = $2`,
            [migration.id, item.sourceDriveId]
          );
          item.transferStrategy = 'copy_stream';
          continue;
        }
        try {
          const destParentForOwnership = item.sourceParentId
            ? parentIdMap.get(item.sourceParentId) ?? null
            : null;
          const res = await adapter.requestAndVerifyOwnershipTransfer({
            item,
            destinationGoogleAccount: destAccount,
            destinationParentId: destParentForOwnership,
          });
          if (res.accepted) {
            await executor.query(
              `UPDATE workspace_drive_handover_items
               SET status = 'ownership_accepted',
                   destination_drive_id = source_drive_id,
                   destination_parent_id = COALESCE($3, destination_parent_id),
                   destination_sha256 = source_sha256,
                   attempts = attempts + 1,
                   error_code = NULL,
                   error_message = NULL,
                   updated_at = NOW()
               WHERE migration_id = $1 AND source_drive_id = $2`,
              [migration.id, item.sourceDriveId, destParentForOwnership]
            );
            item.status = 'ownership_accepted';
            item.destinationDriveId = item.sourceDriveId;
            if (destParentForOwnership) {
              item.destinationParentId = destParentForOwnership;
            }
            item.destinationSha256 = item.sourceSha256;
            parentIdMap.set(item.sourceDriveId, item.sourceDriveId);
          } else if (res.requested && adapter.streamCopyItem) {
            await executor.query(
              `UPDATE workspace_drive_handover_items
               SET transfer_strategy = 'copy_stream',
                   status = 'pending',
                   attempts = attempts + 1,
                   error_message = $3,
                   updated_at = NOW()
               WHERE migration_id = $1 AND source_drive_id = $2`,
              [
                migration.id,
                item.sourceDriveId,
                res.reason ? res.reason.slice(0, 280) : null,
              ]
            );
            item.transferStrategy = 'copy_stream';
            item.status = 'pending';
          } else {
            await executor.query(
              `UPDATE workspace_drive_handover_items
               SET status = 'ownership_requested',
                   attempts = attempts + 1,
                   error_message = $3,
                   updated_at = NOW()
               WHERE migration_id = $1 AND source_drive_id = $2`,
              [
                migration.id,
                item.sourceDriveId,
                (res.reason || 'Awaiting Google Drive ownership acceptance.').slice(0, 280),
              ]
            );
            item.status = 'ownership_requested';
          }
        } catch (err) {
          const rawStatus =
            typeof (err as { status?: unknown })?.status === 'number'
              ? Number((err as { status: number }).status)
              : 500;
          const classified = classifyDriveHandoverHttpError(rawStatus);
          const msg = (err instanceof Error ? err.message : String(err)).slice(0, 280);
          await executor.query(
            `UPDATE workspace_drive_handover_items
             SET status = 'failed',
                 error_code = $3,
                 error_message = $4,
                 attempts = attempts + 1,
                 updated_at = NOW()
             WHERE migration_id = $1 AND source_drive_id = $2`,
            [migration.id, item.sourceDriveId, classified.code, msg]
          );
          item.status = 'failed';
        }
      }
    }

    // 3. Streaming copy for remaining files (including ownership_transfer fallbacks)
    const copyFiles = items.filter(
      (i) =>
        i.transferStrategy === 'copy_stream' &&
        i.itemKind === 'file' &&
        i.status !== 'copied' &&
        i.status !== 'verified' &&
        i.status !== 'skipped'
    );
    if (copyFiles.length > 0) {
      await executor.query(
        `UPDATE workspace_drive_handover_migrations
         SET status = 'copy_in_progress', updated_at = NOW()
         WHERE id = $1`,
        [migration.id]
      );
      await runBoundedConcurrency(copyFiles, params.concurrency ?? 3, copyOne);
    }

    return refreshMigrationCounts(migration.id);
  }

  async function verifyTransfersUnlocked(params: {
    migration: DriveHandoverMigration;
    adapter: DriveHandoverAdapter;
  }): Promise<DriveHandoverMigration> {
    const { migration, adapter } = params;

    await executor.query(
      `UPDATE workspace_drive_handover_migrations
       SET status = 'verification_in_progress', updated_at = NOW()
       WHERE id = $1`,
      [migration.id]
    );

    if (migration.driveType === 'shared_drive') {
      if (!adapter.verifySharedDriveOrganizer) {
        return markMigrationFailed(
          migration.id,
          'SHARED_DRIVE_VERIFIER_REQUIRED',
          'Shared Drive organizer verification adapter is required.'
        );
      }
      const check = await adapter.verifySharedDriveOrganizer({
        sharedDriveId: migration.sharedDriveId || migration.sourceRootFolderId || '',
        destinationGoogleAccount: migration.destinationGoogleAccount || '',
      });
      if (!check.isOrganizer) {
        return markMigrationFailed(
          migration.id,
          check.errorCode || 'SHARED_DRIVE_ORGANIZER_REQUIRED',
          check.reason || 'New Company Admin must be granted Organizer access on the Shared Drive.'
        );
      }
      await executor.query(
        `UPDATE workspace_drive_handover_migrations
         SET status = 'cutover_ready',
             destination_root_folder_id = source_root_folder_id,
             last_error_code = NULL,
             last_error_message = NULL,
             updated_at = NOW()
         WHERE id = $1`,
        [migration.id]
      );
      return refreshMigrationCounts(migration.id);
    }

    const latestItemsRes = await executor.query<Record<string, unknown>>(
      `SELECT * FROM workspace_drive_handover_items WHERE migration_id = $1`,
      [migration.id]
    );
    const latestItems = latestItemsRes.rows.map(mapItemRow);
    const destIdBySourceId = new Map<string, string>();
    for (const it of latestItems) {
      if (it.destinationDriveId) {
        destIdBySourceId.set(it.sourceDriveId, it.destinationDriveId);
      }
    }
    let anyUnverified = false;
    let firstFailureCode: string | null = null;
    let firstFailureMessage: string | null = null;

    for (const item of latestItems) {
      if (item.status === 'skipped' || item.status === 'verified') continue;
      if (item.status !== 'copied' && item.status !== 'ownership_accepted') {
        anyUnverified = true;
        firstFailureCode = firstFailureCode ?? (item.errorCode || 'ITEM_NOT_COPIED');
        firstFailureMessage =
          firstFailureMessage ?? (item.errorMessage || `Item ${item.sourceDriveId} is in state ${item.status}.`);
        continue;
      }
      if (!item.destinationDriveId) {
        anyUnverified = true;
        firstFailureCode = firstFailureCode ?? 'MISSING_DEST_ID';
        firstFailureMessage = firstFailureMessage ?? 'Destination Drive ID missing.';
        await executor.query(
          `UPDATE workspace_drive_handover_items
           SET status = 'failed',
               error_code = 'MISSING_DEST_ID',
               error_message = 'Destination Drive ID missing.',
               updated_at = NOW()
           WHERE migration_id = $1 AND source_drive_id = $2`,
          [migration.id, item.sourceDriveId]
        );
        continue;
      }
      if (item.sourceParentId !== null && item.sourceDriveId !== migration.sourceRootFolderId) {
        const expectedDestParent = destIdBySourceId.get(item.sourceParentId);
        if (!expectedDestParent || item.destinationParentId !== expectedDestParent) {
          anyUnverified = true;
          firstFailureCode = firstFailureCode ?? 'PARENT_HIERARCHY_MISMATCH';
          firstFailureMessage =
            firstFailureMessage ??
            `Destination parent folder mismatch for ${item.sourceDriveId}: expected ${expectedDestParent || 'unknown'}, got ${item.destinationParentId || 'none'}.`;
          await executor.query(
            `UPDATE workspace_drive_handover_items
             SET status = 'failed',
                 error_code = 'PARENT_HIERARCHY_MISMATCH',
                 error_message = $3,
                 updated_at = NOW()
             WHERE migration_id = $1 AND source_drive_id = $2`,
            [migration.id, item.sourceDriveId, firstFailureMessage.slice(0, 280)]
          );
          continue;
        }
      }
      if (
        item.itemKind === 'file' &&
        item.sourceSha256 &&
        item.destinationSha256 &&
        item.sourceSha256.toLowerCase() !== item.destinationSha256.toLowerCase()
      ) {
        anyUnverified = true;
        firstFailureCode = firstFailureCode ?? 'CHECKSUM_MISMATCH';
        firstFailureMessage = firstFailureMessage ?? 'Destination file checksum does not match source.';
        await executor.query(
          `UPDATE workspace_drive_handover_items
           SET status = 'failed',
               error_code = 'CHECKSUM_MISMATCH',
               error_message = 'Destination file checksum does not match source.',
               updated_at = NOW()
           WHERE migration_id = $1 AND source_drive_id = $2`,
          [migration.id, item.sourceDriveId]
        );
        continue;
      }
      if (adapter.verifyItemIntegrity) {
        try {
          const check = await adapter.verifyItemIntegrity({ item });
          if (!check.ok) {
            anyUnverified = true;
            firstFailureCode = firstFailureCode ?? 'INTEGRITY_CHECK_FAILED';
            firstFailureMessage =
              firstFailureMessage ?? (check.reason || 'Integrity verification failed.');
            await executor.query(
              `UPDATE workspace_drive_handover_items
               SET status = 'failed',
                   error_code = 'INTEGRITY_CHECK_FAILED',
                   error_message = $3,
                   verification_details_json = $4::jsonb,
                   updated_at = NOW()
               WHERE migration_id = $1 AND source_drive_id = $2`,
              [
                migration.id,
                item.sourceDriveId,
                (check.reason || 'Integrity verification failed.').slice(0, 280),
                JSON.stringify({ ok: false, reason: check.reason || null, ...(check.details || {}) }),
              ]
            );
            continue;
          }
          await executor.query(
            `UPDATE workspace_drive_handover_items
             SET status = 'verified',
                 verified_at = NOW(),
                 verification_details_json = $3::jsonb,
                 error_code = NULL,
                 error_message = NULL,
                 updated_at = NOW()
             WHERE migration_id = $1 AND source_drive_id = $2`,
            [
              migration.id,
              item.sourceDriveId,
              JSON.stringify({ ok: true, ...(check.details || {}) }),
            ]
          );
        } catch (err) {
          anyUnverified = true;
          const rawStatus =
            typeof (err as { status?: unknown })?.status === 'number'
              ? Number((err as { status: number }).status)
              : 500;
          const classified = classifyDriveHandoverHttpError(rawStatus);
          const msg = (err instanceof Error ? err.message : String(err)).slice(0, 280);
          firstFailureCode = firstFailureCode ?? classified.code;
          firstFailureMessage = firstFailureMessage ?? msg;
          await executor.query(
            `UPDATE workspace_drive_handover_items
             SET status = 'failed',
                 error_code = $3,
                 error_message = $4,
                 updated_at = NOW()
             WHERE migration_id = $1 AND source_drive_id = $2`,
            [migration.id, item.sourceDriveId, classified.code, msg]
          );
        }
        continue;
      }

      await executor.query(
        `UPDATE workspace_drive_handover_items
         SET status = 'verified',
             verified_at = NOW(),
             updated_at = NOW()
         WHERE migration_id = $1 AND source_drive_id = $2`,
        [migration.id, item.sourceDriveId]
      );
    }

    const refreshed = await refreshMigrationCounts(migration.id);
    const nextStatus: DriveHandoverStatus =
      anyUnverified || refreshed.filesFailed > 0 ? 'failed_recoverable' : 'cutover_ready';
    const destRoot =
      nextStatus === 'cutover_ready' && migration.sourceRootFolderId
        ? latestItems.find((i) => i.sourceDriveId === migration.sourceRootFolderId)
            ?.destinationDriveId ?? migration.destinationRootFolderId
        : migration.destinationRootFolderId;

    const updated = await executor.query<Record<string, unknown>>(
      `UPDATE workspace_drive_handover_migrations
       SET status = $2,
           destination_root_folder_id = COALESCE($3, destination_root_folder_id),
           last_error_code = CASE WHEN $2 = 'failed_recoverable' THEN $4 ELSE NULL END,
           last_error_message = CASE WHEN $2 = 'failed_recoverable' THEN $5 ELSE NULL END,
           updated_at = NOW()
       WHERE id = $1
       RETURNING *`,
      [
        migration.id,
        nextStatus,
        destRoot ?? null,
        (firstFailureCode || 'VERIFICATION_INCOMPLETE').slice(0, 80),
        (
          firstFailureMessage ||
          'One or more items failed verification; old Drive connection preserved.'
        ).slice(0, 280),
      ]
    );
    return mapMigrationRow(updated.rows[0]);
  }

  return {
    claimPhaseLease,
    renewPhaseLease,
    releasePhaseLease,

    async listRecoverableMigrations(limit = 25): Promise<DriveHandoverMigration[]> {
      const nowIso = new Date(nowMs()).toISOString();
      const res = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_drive_handover_migrations
         WHERE status IN (
           'inventory_in_progress',
           'ownership_transfer_in_progress',
           'copy_in_progress',
           'verification_in_progress'
         )
         AND (lease_owner IS NULL OR lease_expires_at IS NULL OR lease_expires_at < $1::timestamptz)
         ORDER BY updated_at ASC
         LIMIT $2`,
        [nowIso, Math.max(1, Math.min(100, limit))]
      );
      return res.rows.map(mapMigrationRow);
    },

    async startMigration(input: {
      workspaceId: string;
      callerUid: string;
      handoverKind: DriveHandoverKind;
      sourceOwnerUid: string;
      destinationOwnerUid: string;
      driveType: DriveHandoverDriveType;
      sourceRootFolderId?: string | null;
      sharedDriveId?: string | null;
      sourceGoogleAccount?: string | null;
      destinationGoogleAccount?: string | null;
      idempotencyKey?: string | null;
    }): Promise<DriveHandoverMigration> {
      await lifecycle.assertActiveMember(input.workspaceId, input.callerUid, { requireAdmin: true });

      const activeRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_drive_handover_migrations
         WHERE workspace_id = $1
           AND handover_kind = $2
           AND source_owner_uid = $3
           AND status NOT IN ('completed', 'failed_recoverable')
         LIMIT 1`,
        [input.workspaceId, input.handoverKind, input.sourceOwnerUid]
      );
      if (activeRes.rows[0]) {
        throw new DriveHandoverError(
          409,
          'HANDOVER_ALREADY_ACTIVE',
          'A Drive handover migration is already in progress for this owner.'
        );
      }

      const watermarkSeq = await readSyncWatermarkSeq(input.workspaceId);
      const id = `dh_${Date.now()}_${crypto.randomBytes(6).toString('hex')}`;
      const sharedDriveId =
        input.sharedDriveId ??
        (input.driveType === 'shared_drive' ? input.sourceRootFolderId ?? null : null);

      const inserted = await executor.query<Record<string, unknown>>(
        `INSERT INTO workspace_drive_handover_migrations (
           id, workspace_id, handover_kind, source_owner_uid, destination_owner_uid,
           drive_type, status, source_root_folder_id, shared_drive_id, source_google_account,
           destination_google_account, inventory_watermark_seq, idempotency_key, started_by_uid
         ) VALUES (
           $1, $2, $3, $4, $5,
           $6, 'initiated', $7, $8, $9,
           $10, $11, $12, $13
         )
         RETURNING *`,
        [
          id,
          input.workspaceId,
          input.handoverKind,
          input.sourceOwnerUid,
          input.destinationOwnerUid,
          input.driveType,
          input.sourceRootFolderId ?? null,
          sharedDriveId,
          input.sourceGoogleAccount ?? null,
          input.destinationGoogleAccount ?? null,
          watermarkSeq,
          input.idempotencyKey ?? null,
          input.callerUid,
        ]
      );

      await recordOwnershipAuditEvent(executor, {
        workspaceId: input.workspaceId,
        actorUid: input.callerUid,
        previousAdminUid: input.sourceOwnerUid,
        newAdminUid: input.destinationOwnerUid,
        operation: 'drive_handover_started',
        result: 'pending',
        details: {
          migrationId: id,
          handoverKind: input.handoverKind,
          driveType: input.driveType,
          watermarkSeq,
        },
      });

      return mapMigrationRow(inserted.rows[0]);
    },

    async getMigration(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
    }): Promise<{ migration: DriveHandoverMigration; items: DriveHandoverItem[] }> {
      await lifecycle.assertActiveMember(input.workspaceId, input.callerUid, { requireAdmin: true });
      const migRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_drive_handover_migrations WHERE id = $1 AND workspace_id = $2`,
        [input.migrationId, input.workspaceId]
      );
      if (!migRes.rows[0]) {
        throw new DriveHandoverError(404, 'HANDOVER_NOT_FOUND', 'Drive handover migration not found.');
      }
      const itemsRes = await executor.query<Record<string, unknown>>(
        `SELECT * FROM workspace_drive_handover_items WHERE migration_id = $1 ORDER BY item_kind DESC, source_drive_id ASC`,
        [input.migrationId]
      );
      return {
        migration: mapMigrationRow(migRes.rows[0]),
        items: itemsRes.rows.map(mapItemRow),
      };
    },

    async bindAuthorization(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      role: 'source' | 'destination';
      googleAccount: string | null;
      tokenRef: string;
      sharedDriveId?: string | null;
      sourceRootFolderId?: string | null;
    }): Promise<DriveHandoverMigration> {
      const { migration } = await this.getMigration(input);
      if (migration.status === 'completed' || migration.status === 'destination_activated') {
        throw new DriveHandoverError(
          409,
          'HANDOVER_ALREADY_COMPLETED',
          'Cannot rebind OAuth credentials after Drive handover cutover is completed.'
        );
      }

      const updated =
        input.role === 'source'
          ? await executor.query<Record<string, unknown>>(
              `UPDATE workspace_drive_handover_migrations
               SET source_google_account = COALESCE($2, source_google_account),
                   source_token_ref = $3,
                   source_authorized_at = NOW(),
                   source_root_folder_id = COALESCE($4, source_root_folder_id),
                   shared_drive_id = COALESCE($5, shared_drive_id),
                   status = CASE
                     WHEN status IN ('initiated', 'source_authorization_pending') THEN 'destination_authorization_pending'
                     ELSE status
                   END,
                   last_error_code = NULL,
                   last_error_message = NULL,
                   updated_at = NOW()
               WHERE id = $1
               RETURNING *`,
              [
                migration.id,
                input.googleAccount ?? null,
                input.tokenRef,
                input.sourceRootFolderId ?? null,
                input.sharedDriveId ?? null,
              ]
            )
          : await executor.query<Record<string, unknown>>(
              `UPDATE workspace_drive_handover_migrations
               SET destination_google_account = COALESCE($2, destination_google_account),
                   destination_token_ref = $3,
                   destination_authorized_at = NOW(),
                   shared_drive_id = COALESCE($4, shared_drive_id),
                   last_error_code = NULL,
                   last_error_message = NULL,
                   updated_at = NOW()
               WHERE id = $1
               RETURNING *`,
              [
                migration.id,
                input.googleAccount ?? null,
                input.tokenRef,
                input.sharedDriveId ?? null,
              ]
            );

      await recordOwnershipAuditEvent(executor, {
        workspaceId: input.workspaceId,
        actorUid: input.callerUid,
        previousAdminUid: migration.sourceOwnerUid,
        newAdminUid: migration.destinationOwnerUid,
        operation: 'drive_handover_oauth_bound',
        result: 'succeeded',
        details: {
          migrationId: migration.id,
          role: input.role,
          googleAccount: input.googleAccount ?? undefined,
        },
      });

      return mapMigrationRow(updated.rows[0]);
    },

    async updateItemResumableProgress(input: {
      migrationId: string;
      sourceDriveId: string;
      resumableSessionUri: string | null;
      bytesTransferred: number;
      sourceSha256?: string | null;
    }): Promise<void> {
      await executor.query(
        `UPDATE workspace_drive_handover_items
         SET resumable_session_uri = $3,
             bytes_transferred = $4,
             source_sha256 = COALESCE($5, source_sha256),
             updated_at = NOW()
         WHERE migration_id = $1 AND source_drive_id = $2`,
        [
          input.migrationId,
          input.sourceDriveId,
          input.resumableSessionUri,
          Math.max(0, Math.floor(input.bytesTransferred || 0)),
          input.sourceSha256 ?? null,
        ]
      );
    },

    /**
     * Durable paginated Drive inventory discovery.
     * Supports recursive BFS traversal with PG-persisted folder queue + page cursor
     * (resumes across restarts without duplicating items or holding tree in memory).
     */
    async runInventory(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      adapter: DriveHandoverAdapter;
      requireOAuthBinding?: boolean;
      leaseOwner?: string;
      leaseTtlMs?: number;
    }): Promise<DriveHandoverMigration> {
      const lockOutcome = await withPhaseLease(
        input.migrationId,
        async () => {
          const { migration } = await this.getMigration(input);

          if (migration.status === 'completed' || migration.status === 'destination_activated') {
            throw new DriveHandoverError(
              409,
              'HANDOVER_ALREADY_COMPLETED',
              'Drive handover has already been cut over.'
            );
          }

          if (migration.driveType === 'shared_drive') {
            if (input.requireOAuthBinding && !migration.destinationTokenRef) {
              throw new DriveHandoverError(
                401,
                'DESTINATION_OAUTH_REQUIRED',
                'Shared Drive destination Admin must authorize Google Drive OAuth when existing connection belongs to departing Admin.'
              );
            }
            await executor.query(
              `UPDATE workspace_drive_handover_migrations
               SET status = 'verification_in_progress', updated_at = NOW()
               WHERE id = $1`,
              [migration.id]
            );
            if (!input.adapter.verifySharedDriveOrganizer) {
              throw new DriveHandoverError(
                400,
                'SHARED_DRIVE_VERIFIER_REQUIRED',
                'Shared Drive organizer verification adapter is required.'
              );
            }
            const targetSharedDriveId =
              migration.sharedDriveId || migration.sourceRootFolderId || '';
            const check = await input.adapter.verifySharedDriveOrganizer({
              sharedDriveId: targetSharedDriveId,
              destinationGoogleAccount: migration.destinationGoogleAccount || '',
            });
            if (!check.isOrganizer) {
              return markMigrationFailed(
                migration.id,
                check.errorCode || 'SHARED_DRIVE_ORGANIZER_REQUIRED',
                check.reason ||
                  'New Company Admin must be granted Organizer access on the Shared Drive.'
              );
            }
            if (targetSharedDriveId) {
              await executor.query(
                `INSERT INTO workspace_drive_handover_items (
                   migration_id, source_drive_id, destination_drive_id, source_name, item_kind,
                   mime_type, size_bytes, transfer_strategy, status, verified_at
                 ) VALUES ($1, $2, $2, 'Shared Drive Root', 'folder', 'application/vnd.google-apps.folder', 0, 'preserve_shared_drive', 'verified', NOW())
                 ON CONFLICT (migration_id, source_drive_id) DO UPDATE
                 SET status = 'verified',
                     destination_drive_id = EXCLUDED.destination_drive_id,
                     verified_at = NOW()`,
                [migration.id, targetSharedDriveId]
              );
            }
            await refreshMigrationCounts(migration.id);
            const ready = await executor.query<Record<string, unknown>>(
              `UPDATE workspace_drive_handover_migrations
               SET status = 'cutover_ready',
                   destination_root_folder_id = COALESCE(source_root_folder_id, shared_drive_id),
                   last_error_code = NULL,
                   last_error_message = NULL,
                   updated_at = NOW()
               WHERE id = $1
               RETURNING *`,
              [migration.id]
            );
            return mapMigrationRow(ready.rows[0]);
          }

          if (input.requireOAuthBinding && !migration.sourceTokenRef) {
            throw new DriveHandoverError(
              401,
              'SOURCE_OAUTH_REQUIRED',
              'Source Google Drive OAuth authorization is required before inventory.'
            );
          }

          if (!input.adapter.listInventoryPage || !migration.sourceRootFolderId) {
            throw new DriveHandoverError(
              400,
              'INVENTORY_ADAPTER_REQUIRED',
              'Source root folder ID and inventory adapter are required for My Drive handover.'
            );
          }

          await executor.query(
            `UPDATE workspace_drive_handover_migrations
             SET status = 'inventory_in_progress',
                 last_error_code = NULL,
                 last_error_message = NULL,
                 updated_at = NOW()
             WHERE id = $1`,
            [migration.id]
          );

          try {
            if (input.adapter.supportsFolderQueueTraversal) {
              // Seed queue from DB or initialize with sourceRootFolderId
              const existingFoldersRes = await executor.query<{ source_drive_id: string }>(
                `SELECT source_drive_id FROM workspace_drive_handover_items
                 WHERE migration_id = $1 AND item_kind = 'folder'`,
                [migration.id]
              );
              const existingFolderIds = new Set(
                existingFoldersRes.rows.map((r) => String(r.source_drive_id))
              );

              let queue =
                migration.pendingFolderQueue.length > 0
                  ? [...migration.pendingFolderQueue]
                  : existingFolderIds.size === 0
                    ? [migration.sourceRootFolderId]
                    : [];

              let cursor: string | null = migration.checkpointCursor;
              const knownQueued = new Set<string>([...existingFolderIds, ...queue]);

              if (migration.pendingFolderQueue.length === 0 && queue.length > 0) {
                await executor.query(
                  `UPDATE workspace_drive_handover_migrations
                   SET pending_folder_queue_json = $2::jsonb, updated_at = NOW()
                   WHERE id = $1`,
                  [migration.id, JSON.stringify(queue)]
                );
              }

              const seenFolderCursors = new Map<string, Set<string>>();

              while (queue.length > 0) {
                const currentFolderId = queue[0];
                const page = await input.adapter.listInventoryPage({
                  sourceRootFolderId: migration.sourceRootFolderId,
                  folderId: currentFolderId,
                  cursor,
                });

                const newlyDiscoveredSubfolders: string[] = [];
                await executor.transaction(async (tx) => {
                  for (const entry of page.items) {
                    const strategy: HandoverItemStrategy = entry.skipReason
                      ? 'skip'
                      : entry.ownershipTransferEligible
                        ? 'ownership_transfer'
                        : 'copy_stream';
                    const status: HandoverItemStatus = entry.skipReason ? 'skipped' : 'pending';
                    await tx.query(
                      `INSERT INTO workspace_drive_handover_items (
                         migration_id, source_drive_id, source_parent_id, source_name, item_kind,
                         mime_type, size_bytes, source_sha256, md5_checksum, is_shortcut,
                         shortcut_target_id, owned_by_me, can_copy, drive_owner_email,
                         transfer_strategy, status, skip_reason
                       ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
                       ON CONFLICT (migration_id, source_drive_id) DO NOTHING`,
                      [
                        migration.id,
                        entry.sourceDriveId,
                        entry.sourceParentId,
                        entry.sourceName ?? entry.sourceDriveId,
                        entry.itemKind,
                        entry.mimeType || 'application/octet-stream',
                        Math.max(0, Math.floor(entry.sizeBytes || 0)),
                        entry.sourceSha256 ?? null,
                        entry.md5Checksum ?? null,
                        Boolean(entry.isShortcut),
                        entry.shortcutTargetId ?? null,
                        Boolean(entry.ownedByMe),
                        entry.canCopy !== false,
                        entry.driveOwnerEmail ?? null,
                        strategy,
                        status,
                        entry.skipReason ?? null,
                      ]
                    );

                    if (
                      entry.itemKind === 'folder' &&
                      !entry.isShortcut &&
                      !entry.skipReason &&
                      entry.sourceDriveId !== currentFolderId &&
                      !knownQueued.has(entry.sourceDriveId)
                    ) {
                      knownQueued.add(entry.sourceDriveId);
                      newlyDiscoveredSubfolders.push(entry.sourceDriveId);
                    }
                  }

                  queue.push(...newlyDiscoveredSubfolders);

                  let nextCursor: string | null = page.nextCursor;
                  if (nextCursor) {
                    const seenSet = seenFolderCursors.get(currentFolderId) ?? new Set<string>();
                    if (seenSet.has(nextCursor)) {
                      nextCursor = null;
                    } else {
                      seenSet.add(nextCursor);
                      seenFolderCursors.set(currentFolderId, seenSet);
                    }
                  }

                  if (nextCursor) {
                    cursor = nextCursor;
                  } else {
                    queue.shift();
                    cursor = null;
                  }

                  await tx.query(
                    `UPDATE workspace_drive_handover_migrations
                     SET checkpoint_cursor = $2,
                         pending_folder_queue_json = $3::jsonb,
                         updated_at = NOW()
                     WHERE id = $1`,
                    [migration.id, cursor, JSON.stringify(queue)]
                  );
                });
              }

              // Fail cleanly if root folder itself was skipped as unreadable/missing
              const rootCheck = await executor.query<{ skip_reason: string | null }>(
                `SELECT skip_reason FROM workspace_drive_handover_items
                 WHERE migration_id = $1 AND source_drive_id = $2`,
                [migration.id, migration.sourceRootFolderId]
              );
              const rootSkip = rootCheck.rows[0]?.skip_reason;
              if (
                rootSkip === 'SOURCE_FOLDER_PERMISSION_DENIED' ||
                rootSkip === 'SOURCE_FOLDER_NOT_FOUND'
              ) {
                return markMigrationFailed(
                  migration.id,
                  rootSkip,
                  `Source root folder ${migration.sourceRootFolderId} could not be listed (${rootSkip}).`
                );
              }
            } else {
              // Legacy flat-cursor adapter compatibility path
              let cursor: string | null = migration.checkpointCursor;
              const seenCursors = new Set<string>();
              do {
                const page = await input.adapter.listInventoryPage({
                  sourceRootFolderId: migration.sourceRootFolderId,
                  cursor,
                });
                for (const entry of page.items) {
                  const strategy: HandoverItemStrategy = entry.skipReason
                    ? 'skip'
                    : entry.ownershipTransferEligible
                      ? 'ownership_transfer'
                      : 'copy_stream';
                  const status: HandoverItemStatus = entry.skipReason ? 'skipped' : 'pending';
                  await executor.query(
                    `INSERT INTO workspace_drive_handover_items (
                       migration_id, source_drive_id, source_parent_id, source_name, item_kind,
                       mime_type, size_bytes, source_sha256, md5_checksum, is_shortcut,
                       shortcut_target_id, owned_by_me, can_copy, drive_owner_email,
                       transfer_strategy, status, skip_reason
                     ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17)
                     ON CONFLICT (migration_id, source_drive_id) DO NOTHING`,
                    [
                      migration.id,
                      entry.sourceDriveId,
                      entry.sourceParentId,
                      entry.sourceName ?? entry.sourceDriveId,
                      entry.itemKind,
                      entry.mimeType || 'application/octet-stream',
                      Math.max(0, Math.floor(entry.sizeBytes || 0)),
                      entry.sourceSha256 ?? null,
                      entry.md5Checksum ?? null,
                      Boolean(entry.isShortcut),
                      entry.shortcutTargetId ?? null,
                      Boolean(entry.ownedByMe),
                      entry.canCopy !== false,
                      entry.driveOwnerEmail ?? null,
                      strategy,
                      status,
                      entry.skipReason ?? null,
                    ]
                  );
                }
                cursor = page.nextCursor;
                if (cursor) {
                  if (seenCursors.has(cursor)) break;
                  seenCursors.add(cursor);
                }
                await executor.query(
                  `UPDATE workspace_drive_handover_migrations SET checkpoint_cursor = $2, updated_at = NOW() WHERE id = $1`,
                  [migration.id, cursor]
                );
              } while (cursor);
            }
          } catch (err) {
            const rawStatus =
              typeof (err as { status?: unknown })?.status === 'number'
                ? Number((err as { status: number }).status)
                : 500;
            const classified = classifyDriveHandoverHttpError(rawStatus);
            const msg = err instanceof Error ? err.message : String(err);
            return markMigrationFailed(migration.id, classified.code, msg);
          }

          return refreshMigrationCounts(migration.id);
        },
        { leaseOwner: input.leaseOwner, leaseTtlMs: input.leaseTtlMs }
      );

      if (!lockOutcome.acquired) {
        throw new DriveHandoverError(
          409,
          'HANDOVER_EXECUTION_BUSY',
          'Another Drive handover inventory job is currently active for this migration.',
          true
        );
      }
      return lockOutcome.result!;
    },

    /**
     * Executes ownership transfer and streaming copy stages ONLY (without auto-completing verification).
     */
    async executeTransfers(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      adapter: DriveHandoverAdapter;
      concurrency?: number;
      requireOAuthBinding?: boolean;
      leaseOwner?: string;
      leaseTtlMs?: number;
    }): Promise<DriveHandoverMigration> {
      const lockOutcome = await withPhaseLease(
        input.migrationId,
        async () => {
          const { migration, items } = await this.getMigration(input);
          if (migration.status === 'completed' || migration.status === 'destination_activated') {
            throw new DriveHandoverError(
              409,
              'HANDOVER_ALREADY_COMPLETED',
              'Drive handover has already been cut over.'
            );
          }
          if (
            input.requireOAuthBinding &&
            migration.driveType !== 'shared_drive' &&
            (!migration.sourceTokenRef || !migration.destinationTokenRef)
          ) {
            throw new DriveHandoverError(
              401,
              'OAUTH_BINDING_REQUIRED',
              'Both source and destination Google Drive OAuth connections must be bound before transfer.'
            );
          }
          const updated = await executeTransfersUnlocked({
            migration,
            items,
            adapter: input.adapter,
            concurrency: input.concurrency,
          });
          if (updated.filesFailed > 0) {
            return markMigrationFailed(
              migration.id,
              'ITEM_TRANSFER_FAILED',
              `${updated.filesFailed} Drive item(s) failed during transfer; inspect errors and retry.`
            );
          }
          return updated;
        },
        { leaseOwner: input.leaseOwner, leaseTtlMs: input.leaseTtlMs }
      );

      if (!lockOutcome.acquired) {
        throw new DriveHandoverError(
          409,
          'HANDOVER_EXECUTION_BUSY',
          'Another Drive handover worker is currently executing transfers for this migration.',
          true
        );
      }
      return lockOutcome.result!;
    },

    /**
     * Verifies destination Drive existence, parent hierarchy, sizes, SHA-256 / MD5 checksums,
     * and Parquet/ZSTD readability before allowing cutover_ready.
     */
    async verifyTransfers(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      adapter: DriveHandoverAdapter;
      leaseOwner?: string;
      leaseTtlMs?: number;
    }): Promise<DriveHandoverMigration> {
      const lockOutcome = await withPhaseLease(
        input.migrationId,
        async () => {
          const { migration } = await this.getMigration(input);
          if (migration.status === 'completed' || migration.status === 'destination_activated') {
            throw new DriveHandoverError(
              409,
              'HANDOVER_ALREADY_COMPLETED',
              'Drive handover has already been cut over.'
            );
          }
          return verifyTransfersUnlocked({
            migration,
            adapter: input.adapter,
          });
        },
        { leaseOwner: input.leaseOwner, leaseTtlMs: input.leaseTtlMs }
      );

      if (!lockOutcome.acquired) {
        throw new DriveHandoverError(
          409,
          'HANDOVER_EXECUTION_BUSY',
          'Another Drive handover worker is currently verifying this migration.',
          true
        );
      }
      return lockOutcome.result!;
    },

    /**
     * Executes ownership transfers (only marked accepted when API confirms!) and
     * bounded-concurrency streaming copies, then verifies SHA-256 / Parquet integrity
     * BEFORE marking the migration cutover_ready.
     */
    async executeAndVerify(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      adapter: DriveHandoverAdapter;
      concurrency?: number;
      requireOAuthBinding?: boolean;
      leaseOwner?: string;
      leaseTtlMs?: number;
    }): Promise<DriveHandoverMigration> {
      const lockOutcome = await withPhaseLease(
        input.migrationId,
        async () => {
          const { migration, items } = await this.getMigration(input);
          if (migration.driveType === 'shared_drive') {
            if (input.requireOAuthBinding && !migration.destinationTokenRef) {
              throw new DriveHandoverError(
                401,
                'DESTINATION_OAUTH_REQUIRED',
                'Shared Drive destination Admin must authorize Google Drive OAuth when existing connection belongs to departing Admin.'
              );
            }
            return verifyTransfersUnlocked({ migration, adapter: input.adapter });
          }
          if (
            input.requireOAuthBinding &&
            (!migration.sourceTokenRef || !migration.destinationTokenRef)
          ) {
            throw new DriveHandoverError(
              401,
              'OAUTH_BINDING_REQUIRED',
              'Both source and destination Google Drive OAuth connections must be bound before transfer.'
            );
          }
          await executeTransfersUnlocked({
            migration,
            items,
            adapter: input.adapter,
            concurrency: input.concurrency,
          });
          return verifyTransfersUnlocked({ migration, adapter: input.adapter });
        },
        { leaseOwner: input.leaseOwner, leaseTtlMs: input.leaseTtlMs }
      );

      if (!lockOutcome.acquired) {
        throw new DriveHandoverError(
          409,
          'HANDOVER_EXECUTION_BUSY',
          'Another Drive handover worker is currently running for this migration.',
          true
        );
      }
      return lockOutcome.result!;
    },

    /**
     * Resumes an interrupted or failed_recoverable handover migration safely from its
     * persisted checkpoint / pending folder queue / resumable upload URIs.
     */
    async retryMigration(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      adapter: DriveHandoverAdapter;
      concurrency?: number;
      requireOAuthBinding?: boolean;
    }): Promise<DriveHandoverMigration> {
      const { migration } = await this.getMigration(input);
      if (migration.status === 'completed' || migration.status === 'destination_activated') {
        throw new DriveHandoverError(
          409,
          'HANDOVER_ALREADY_COMPLETED',
          'Cannot retry a handover migration that has already been completed.'
        );
      }
      if (migration.driveType === 'shared_drive') {
        return this.runInventory(input);
      }
      const needsInventory =
        migration.pendingFolderQueue.length > 0 ||
        Boolean(migration.checkpointCursor) ||
        (migration.totalDiscoveredFolders === 0 && migration.totalDiscoveredFiles === 0);

      if (needsInventory) {
        const afterInv = await this.runInventory(input);
        if (afterInv.status === 'failed_recoverable') {
          return afterInv;
        }
      }
      return this.executeAndVerify(input);
    },

    /**
     * Atomically activates destination Drive mapping inside a PostgreSQL advisory-locked
     * transaction ONLY after status === 'cutover_ready'. Remaps all Stage 2 canonical IDs
     * and checks seq_no delta watermark so concurrent CRM writes are never lost.
     */
    async cutoverAndActivate(input: {
      workspaceId: string;
      callerUid: string;
      migrationId: string;
      promotedTokenRef?: string | null;
      onActivateCanonicalIds?: (params: {
        idMap: Record<string, string>;
        destinationRootFolderId: string | null;
        deltaChangesDetected: boolean;
        tx: PostgresQueryable;
      }) => Promise<void>;
    }): Promise<{
      migration: DriveHandoverMigration;
      idMap: Record<string, string>;
      deltaChangesDetected: boolean;
    }> {
      await lifecycle.assertActiveMember(input.workspaceId, input.callerUid, { requireAdmin: true });

      const lockOutcome = await runAdvisoryLockTransaction(
        executor,
        `drive_cutover:${input.workspaceId}`,
        async (tx) => {
          const migRes = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_drive_handover_migrations
             WHERE id = $1 AND workspace_id = $2
             FOR UPDATE`,
            [input.migrationId, input.workspaceId]
          );
          if (!migRes.rows[0]) {
            throw new DriveHandoverError(
              404,
              'HANDOVER_NOT_FOUND',
              'Drive handover migration not found.'
            );
          }
          const migration = mapMigrationRow(migRes.rows[0]);
          if (migration.status !== 'cutover_ready') {
            throw new DriveHandoverError(
              409,
              'NOT_CUTOVER_READY',
              `Cannot cut over Drive connection from status "${migration.status}". Verification must succeed first.`
            );
          }

          const itemsRes = await tx.query<Record<string, unknown>>(
            `SELECT * FROM workspace_drive_handover_items WHERE migration_id = $1`,
            [migration.id]
          );
          const items = itemsRes.rows.map(mapItemRow);
          const unverified = items.find(
            (i) => i.status !== 'verified' && i.status !== 'skipped'
          );
          if (unverified) {
            throw new DriveHandoverError(
              409,
              'UNVERIFIED_ITEMS_REMAIN',
              `Item ${unverified.sourceDriveId} is in state "${unverified.status}". All non-skipped items must pass verification before cutover.`
            );
          }

          const destIdBySourceId = new Map<string, string>();
          for (const it of items) {
            if (it.destinationDriveId) {
              destIdBySourceId.set(it.sourceDriveId, it.destinationDriveId);
            }
          }
          for (const it of items) {
            if (it.status === 'skipped') continue;
            if (it.sourceParentId !== null && it.sourceDriveId !== migration.sourceRootFolderId) {
              const expectedParent = destIdBySourceId.get(it.sourceParentId);
              if (!expectedParent || it.destinationParentId !== expectedParent) {
                throw new DriveHandoverError(
                  409,
                  'HIERARCHY_VERIFICATION_FAILED',
                  `Destination parent hierarchy mismatch for item ${it.sourceDriveId} (expected ${expectedParent || 'missing'}, got ${it.destinationParentId || 'none'}). Cutover blocked.`
                );
              }
            }
          }

          if (migration.driveType === 'shared_drive') {
            const existingConnRes = await tx.query<Record<string, unknown>>(
              `SELECT * FROM workspace_drive_connections WHERE workspace_id = $1`,
              [input.workspaceId]
            );
            const existingConn = existingConnRes.rows[0];
            const belongsToDepartingAdmin =
              existingConn &&
              String(existingConn.connected_by_user_id) === migration.sourceOwnerUid;
            const hasDestinationToken = Boolean(
              input.promotedTokenRef || migration.destinationTokenRef
            );
            if (belongsToDepartingAdmin && !hasDestinationToken) {
              throw new DriveHandoverError(
                401,
                'DESTINATION_OAUTH_REQUIRED',
                'Shared Drive destination Admin must authorize Google Drive OAuth before cutover when current connection belongs to departing Admin.'
              );
            }
          }

          const currentSeq = await readSyncWatermarkSeq(input.workspaceId, tx);
          const deltaChangesDetected = currentSeq > migration.inventoryWatermarkSeq;
          const idMap: Record<string, string> = {};
          for (const item of items) {
            if (item.status === 'verified' && item.destinationDriveId) {
              idMap[item.sourceDriveId] = item.destinationDriveId;
            }
          }
          const destRootId =
            migration.destinationRootFolderId ??
            (migration.sourceRootFolderId ? idMap[migration.sourceRootFolderId] ?? null : null);

          await cutoverStage2DriveReferencesInTx(tx, {
            workspaceId: input.workspaceId,
            migration,
            idMap,
            destinationRootFolderId: destRootId,
            promotedTokenRef: input.promotedTokenRef,
          });

          if (input.onActivateCanonicalIds) {
            await input.onActivateCanonicalIds({
              idMap,
              destinationRootFolderId: destRootId,
              deltaChangesDetected,
              tx,
            });
          }

          const nextStatus: DriveHandoverStatus = deltaChangesDetected
            ? 'old_connection_retirement_pending'
            : 'completed';

          const updated = await tx.query<Record<string, unknown>>(
            `UPDATE workspace_drive_handover_migrations
             SET status = $2,
                 destination_root_folder_id = $3,
                 activated_at = NOW(),
                 completed_at = CASE WHEN $2 = 'completed' THEN NOW() ELSE NULL END,
                 last_error_code = NULL,
                 last_error_message = NULL,
                 updated_at = NOW()
             WHERE id = $1
             RETURNING *`,
            [migration.id, nextStatus, destRootId]
          );

          await recordOwnershipAuditEvent(tx, {
            workspaceId: input.workspaceId,
            actorUid: input.callerUid,
            previousAdminUid: migration.sourceOwnerUid,
            newAdminUid: migration.destinationOwnerUid,
            operation: 'drive_handover_cutover',
            result: 'succeeded',
            details: {
              migrationId: migration.id,
              driveType: migration.driveType,
              mappedItems: Object.keys(idMap).length,
              deltaChangesDetected,
              nextStatus,
            },
          });

          return {
            migration: mapMigrationRow(updated.rows[0]),
            idMap,
            deltaChangesDetected,
          };
        }
      );

      if (!lockOutcome.acquired) {
        throw new DriveHandoverError(
          409,
          'HANDOVER_EXECUTION_BUSY',
          'Another Drive cutover transaction is currently running for this workspace.',
          true
        );
      }

      return lockOutcome.result!;
    },
  };
}

export type DriveHandoverService = ReturnType<typeof createDriveHandoverService>;
