import crypto from 'node:crypto';
import {
  DRIVE_FOLDER_MIME,
  DriveFolderRepairError,
} from './driveFolderRegistry.ts';
import {
  DriveIdentityError,
  type DriveIdentityRegistry,
} from './driveIdentityRegistry.ts';
import {
  resolveDrivePersistenceIdleConfig,
  resolveStage2CacheEvictionEnabled,
} from './drivePersistenceConfig.ts';
import {
  type ParquetCodecName,
  type ParquetColumnSchema,
  type ParquetRow,
  readParquetTable,
  resolveDefaultParquetCodec,
  writeParquetTable,
} from './parquetCodec.ts';
import type { PostgresExecutor } from './postgresPool.ts';
import type { PostgresSyncHub, SyncConflictItem } from './postgresSyncHub.ts';
import { redactSecretsForLog } from './sanitization.ts';
import { Stage1RecoveryError } from './cloudArchiveEngine.ts';
import { Stage1TransportResolutionError } from './serverByosBroker.ts';
import {
  type PreviousSnapshotRef,
  type WorkspaceDriveCollectionSyncRecord,
  type WorkspaceDriveConnectionStatus,
  type WorkspaceMemberDriveFolderRecord,
  WorkspaceDriveRepository,
} from './workspaceDriveRepository.ts';
import type {
  InaccessibleDriveFileItem,
  RepairedDriveFolderItem,
} from './workspaceDriveProvisioner.ts';
import {
  classifyDriveHttpStatus,
  classifyDriveResourceType,
  type DriveHttpErrorKind,
  logDriveProtectionEvent,
} from './driveProtectionPolicy.ts';

export const STAGE2_SYNC_SCHEMA_VERSION = 1;
export const STAGE2_MAX_PREVIOUS_SNAPSHOTS = 10;
export const DEFAULT_STAGE2_SYNC_LEASE_MS = 3 * 60_000;
export const DEFAULT_STAGE2_MAX_RETRY_ATTEMPTS = 8;

const WORKSPACE_SINGLETON_MODULES = new Set([
  'workspace',
  'teamSettings',
  'customRoles',
]);

export const STAGE2_COLLECTION_FOLDER_MAP: Readonly<Record<string, string>> = Object.freeze({
  contacts: 'Contacts',
  deals: 'Deals',
  companies: 'Companies',
  activities: 'Activities',
  tasks: 'Tasks',
});

export interface CollectionSchemaSpec {
  collection: string;
  folderName: string;
  isOtherCollection: boolean;
  schemaVersion: number;
  columns: ParquetColumnSchema[];
}

const BASE_COLUMNS: ParquetColumnSchema[] = [
  { name: 'record_id', type: 'UTF8', nullable: false },
  { name: 'workspace_id', type: 'UTF8', nullable: false },
  { name: 'owner_uid', type: 'UTF8', nullable: true },
  { name: 'module', type: 'UTF8', nullable: false },
  { name: 'revision', type: 'INT64', nullable: false },
  { name: 'last_seq_no', type: 'INT64', nullable: false },
  { name: 'is_deleted', type: 'BOOLEAN', nullable: false },
  { name: 'created_at', type: 'UTF8', nullable: true },
  { name: 'updated_at', type: 'UTF8', nullable: false },
  { name: 'deleted_at', type: 'UTF8', nullable: true },
];

const MODULE_TYPED_COLUMNS: Readonly<Record<string, ParquetColumnSchema[]>> = {
  contacts: [
    { name: 'first_name', type: 'UTF8', nullable: true },
    { name: 'last_name', type: 'UTF8', nullable: true },
    { name: 'email', type: 'UTF8', nullable: true },
    { name: 'phone', type: 'UTF8', nullable: true },
    { name: 'company_id', type: 'UTF8', nullable: true },
    { name: 'lifecycle_stage', type: 'UTF8', nullable: true },
    { name: 'lead_status', type: 'UTF8', nullable: true },
    { name: 'lead_score', type: 'DOUBLE', nullable: true },
  ],
  deals: [
    { name: 'title', type: 'UTF8', nullable: true },
    { name: 'stage', type: 'UTF8', nullable: true },
    { name: 'status', type: 'UTF8', nullable: true },
    { name: 'amount', type: 'DOUBLE', nullable: true },
    { name: 'currency', type: 'UTF8', nullable: true },
    { name: 'company_id', type: 'UTF8', nullable: true },
    { name: 'contact_id', type: 'UTF8', nullable: true },
    { name: 'close_date', type: 'UTF8', nullable: true },
  ],
  companies: [
    { name: 'name', type: 'UTF8', nullable: true },
    { name: 'domain', type: 'UTF8', nullable: true },
    { name: 'industry', type: 'UTF8', nullable: true },
    { name: 'website', type: 'UTF8', nullable: true },
    { name: 'phone', type: 'UTF8', nullable: true },
    { name: 'city', type: 'UTF8', nullable: true },
  ],
  activities: [
    { name: 'type', type: 'UTF8', nullable: true },
    { name: 'subject', type: 'UTF8', nullable: true },
    { name: 'status', type: 'UTF8', nullable: true },
    { name: 'due_date', type: 'UTF8', nullable: true },
    { name: 'contact_id', type: 'UTF8', nullable: true },
    { name: 'deal_id', type: 'UTF8', nullable: true },
    { name: 'company_id', type: 'UTF8', nullable: true },
  ],
  tasks: [
    { name: 'title', type: 'UTF8', nullable: true },
    { name: 'status', type: 'UTF8', nullable: true },
    { name: 'priority', type: 'UTF8', nullable: true },
    { name: 'due_date', type: 'UTF8', nullable: true },
  ],
};

export function getCollectionSchemaSpec(moduleName: string): CollectionSchemaSpec {
  const clean = moduleName.trim();
  const knownFolder = STAGE2_COLLECTION_FOLDER_MAP[clean];
  const typedCols = MODULE_TYPED_COLUMNS[clean] ?? [];
  return {
    collection: clean,
    folderName: knownFolder || clean,
    isOtherCollection: !knownFolder,
    schemaVersion: STAGE2_SYNC_SCHEMA_VERSION,
    columns: [
      ...BASE_COLUMNS,
      ...typedCols,
      // Lossless JSON column ensures full fidelity for custom/nested fields on restore
      { name: 'data_json', type: 'UTF8', nullable: false },
    ],
  };
}

function asNullableString(val: unknown): string | null {
  if (val === null || val === undefined) return null;
  if (typeof val === 'string') return val;
  if (typeof val === 'number' || typeof val === 'boolean') return String(val);
  return null;
}

function asNullableDouble(val: unknown): number | null {
  if (val === null || val === undefined || val === '') return null;
  const n = Number(val);
  return Number.isFinite(n) ? n : null;
}

function recordToParquetRow(params: {
  workspaceId: string;
  module: string;
  recordId: string;
  ownerUid: string | null;
  currentRevision: number;
  lastSeqNo: number;
  isDeleted: boolean;
  deletedAt: string | null;
  updatedAt: string;
  data: Record<string, unknown>;
}): ParquetRow {
  const d = params.data || {};
  const row: ParquetRow = {
    record_id: params.recordId,
    workspace_id: params.workspaceId,
    owner_uid: params.ownerUid,
    module: params.module,
    revision: params.currentRevision,
    last_seq_no: params.lastSeqNo,
    is_deleted: params.isDeleted,
    created_at: asNullableString(d.createdAt),
    updated_at: params.updatedAt,
    deleted_at: params.deletedAt,
    data_json: JSON.stringify(d),
  };

  if (params.module === 'contacts') {
    row.first_name = asNullableString(d.firstName);
    row.last_name = asNullableString(d.lastName);
    row.email = asNullableString(d.email);
    row.phone = asNullableString(d.phone);
    row.company_id = asNullableString(d.companyId);
    row.lifecycle_stage = asNullableString(d.lifecycleStage);
    row.lead_status = asNullableString(d.leadStatus);
    row.lead_score = asNullableDouble(d.leadScore);
  } else if (params.module === 'deals') {
    row.title = asNullableString(d.title ?? d.name);
    row.stage = asNullableString(d.stage);
    row.status = asNullableString(d.status);
    row.amount = asNullableDouble(d.value ?? d.amount);
    row.currency = asNullableString(d.currency);
    row.company_id = asNullableString(d.companyId);
    row.contact_id = asNullableString(d.contactId);
    row.close_date = asNullableString(d.expectedCloseDate ?? d.closeDate);
  } else if (params.module === 'companies') {
    row.name = asNullableString(d.name);
    row.domain = asNullableString(d.domain);
    row.industry = asNullableString(d.industry);
    row.website = asNullableString(d.website);
    row.phone = asNullableString(d.phone);
    row.city = asNullableString(d.city);
  } else if (params.module === 'activities') {
    row.type = asNullableString(d.type);
    row.subject = asNullableString(d.subject ?? d.title);
    row.status = asNullableString(d.status);
    row.due_date = asNullableString(d.dueDate);
    row.contact_id = asNullableString(d.contactId);
    row.deal_id = asNullableString(d.dealId);
    row.company_id = asNullableString(d.companyId);
  } else if (params.module === 'tasks') {
    row.title = asNullableString(d.title ?? d.subject);
    row.status = asNullableString(d.status);
    row.priority = asNullableString(d.priority);
    row.due_date = asNullableString(d.dueDate);
  }

  return row;
}

export interface Stage2CollectionManifest {
  manifestVersion: 2;
  app: 'Veylo CRM';
  workspaceId: string;
  ownerUid: string;
  collection: string;
  schemaVersion: number;
  format: 'parquet';
  compressionCodec: ParquetCodecName;
  schemaFile: {
    driveFileId: string;
    filename: 'schema.json';
    sha256Checksum: string;
  };
  latestSnapshot: {
    version: number;
    filename: string;
    driveFileId: string;
    sha256Checksum: string;
    sizeBytes: number;
    recordCount: number;
    watermarkSeq: number;
    codec: ParquetCodecName;
    verifiedAt: string;
  };
  previousSnapshots: PreviousSnapshotRef[];
  journal: {
    filename: 'changes.jsonl';
    driveFileId: string;
    sha256Checksum: string;
    entryCount: number;
    lastSeqNo: number;
  };
  updatedAt: string;
  manifestChecksum: string;
}

export interface Stage2SchedulerTelemetry {
  schedulerActive: boolean;
  runningCycle: boolean;
  pollIntervalMs: number;
  idlePersistenceMs: number;
  pendingIdleTimersCount: number;
  lastCycleStartedAt: string | null;
  lastCycleSucceededAt: string | null;
  lastCycleFailedAt: string | null;
  lastCycleErrorCode: string | null;
  autoCacheEvictionEnabled: boolean;
  lastCacheReleaseFailedAt: string | null;
  lastCacheReleaseErrorCode: string | null;
}

export interface Stage2DriveSyncStatus {
  workspaceId: string;
  postgresStatus: 'available' | 'unavailable';
  driveConnectionStatus: WorkspaceDriveConnectionStatus | 'not_provisioned';
  driveSyncStatus: 'idle' | 'pending' | 'syncing' | 'synced' | 'failed' | 'needs_reconnect';
  driveReconnectRequired: boolean;
  lastAcceptedSeqNo: number;
  lastSyncedSeqNo: number;
  pendingOpsCount: number;
  failedOpsCount: number;
  syncedOpsCount: number;
  lastVerifiedDriveSaveAt: string | null;
  nextRetryAt: string | null;
  scheduledPersistenceAt?: string | null;
  inactivityIdleMinutes?: number;
  lastError: string | null;
  parquetCodec: ParquetCodecName;
  collections: WorkspaceDriveCollectionSyncRecord[];
  scheduler?: Stage2SchedulerTelemetry;
}

export interface Stage2DriveSyncResult {
  synced: boolean;
  workspaceId: string;
  syncedOpsCount: number;
  collectionsUpdated: string[];
  filesUploaded: Array<{ collection: string; path: string; driveFileId: string; sha256: string }>;
  failedCollections: Array<{ ownerUid: string; collection: string; error: string }>;
  lastSyncedSeqNo: number;
  verifiedAt: string | null;
  reconnectRequired?: boolean;
  errorCode?: string;
  errorMessage?: string;
  repairedFolders?: RepairedDriveFolderItem[];
  inaccessibleFiles?: InaccessibleDriveFileItem[];
}

export interface Stage2ReconcileDiff {
  workspaceId: string;
  applyMode: 'preview' | 'fill_missing';
  checkedAt: string;
  collectionsChecked: number;
  onlyInDrive: Array<{ module: string; recordId: string; ownerUid: string; driveRevision: number }>;
  onlyInPostgres: Array<{ module: string; recordId: string; ownerUid: string; pgRevision: number }>;
  newerInDrive: Array<{
    module: string;
    recordId: string;
    ownerUid: string;
    driveRevision: number;
    pgRevision: number;
  }>;
  newerInPostgres: Array<{
    module: string;
    recordId: string;
    ownerUid: string;
    driveRevision: number;
    pgRevision: number;
  }>;
  matchedCount: number;
  restoredCount: number;
  errors: Array<{ ownerUid: string; collection: string; error: string }>;
}

export interface Stage2DrivePullCollectionDiagnostics {
  filesDiscovered: string[];
  filesDownloaded: string[];
  filesDecoded: Array<{
    fileId: string;
    filename: string;
    source: 'latest' | 'previous' | 'folder_scan';
    rowsDecoded: number;
    addedToMerge: number;
    replacedNewer: number;
    keptExisting: number;
  }>;
  filesSkipped: Array<{
    fileId: string;
    filename: string;
    reason: string;
  }>;
  insertedCount: number;
  updatedCount: number;
  skipReasons: Record<string, number>;
  finalPgRecordCount: number;
}

export interface Stage2DrivePullCollectionReport {
  ownerUid: string;
  collection: string;
  source:
    | 'stage2_parquet_jsonl'
    | 'stage2_shared'
    | 'stage1_archive'
    | 'stage1_archive_collections'
    | 'stage1_partitioned';
  manifestFileId?: string | null;
  checkedCount: number;
  restoredCount: number;
  skippedIdenticalCount: number;
  preservedPostgresCount: number;
  conflictCount: number;
  tombstonesPreservedCount: number;
  diagnostics?: Stage2DrivePullCollectionDiagnostics;
  error?: string;
}

export interface Stage2DrivePullResult {
  pullId: string;
  workspaceId: string;
  actorUid: string;
  actorRole: 'company_admin' | 'company_staff';
  scope: 'workspace' | 'member_and_shared';
  applyMode: 'preview' | 'apply';
  checkedAt: string;
  upToDate: boolean;
  collectionsChecked: number;
  restoredCount: number;
  skippedIdenticalCount: number;
  preservedPostgresCount: number;
  conflictCount: number;
  tombstonesPreservedCount: number;
  stage1FallbackUsed: boolean;
  collections: Stage2DrivePullCollectionReport[];
  onlyInDrive: Array<{ module: string; recordId: string; ownerUid: string; driveRevision: number }>;
  onlyInPostgres: Array<{ module: string; recordId: string; ownerUid: string; pgRevision: number }>;
  newerInDrive: Array<{
    module: string;
    recordId: string;
    ownerUid: string;
    driveRevision: number;
    pgRevision: number;
  }>;
  newerInPostgres: Array<{
    module: string;
    recordId: string;
    ownerUid: string;
    driveRevision: number;
    pgRevision: number;
  }>;
  conflictsCreated: SyncConflictItem[];
  errors: Array<{ ownerUid: string; collection: string; error: string }>;
  missingFiles: string[];
  checksumFailures: Array<{
    path: string;
    expected?: string;
    actual?: string;
    reason: string;
  }>;
  folderIdentityErrors: string[];
  verifiedArchiveExists: boolean;
  stage1ArchiveId?: string | null;
  stage1CollectionFallbackUsed?: boolean;
  stage1ScheduledForStage2Count: number;
  stage1VerifiedFilesCount?: number;
  reconnectRequired?: boolean;
  errorCode?: string;
  errorMessage?: string;
}

export interface CacheReleaseResult {
  released: boolean;
  workspaceId: string;
  releasedOpsCount: number;
  releasedRecordsCount: number;
  verifiedCollectionsCount?: number;
  reason?: string;
  detail?: string;
  missingCollections?: string[];
  unverifiedCollections?: string[];
}

export interface WorkspaceHydrationResult {
  wasCacheReleased: boolean;
  hydrated: boolean;
  scope: 'none' | 'workspace' | 'member_and_shared';
  workspaceHydrationComplete: boolean;
  hydrationStatus: 'idle' | 'pending' | 'partial' | 'complete' | 'failed';
  restoredCount: number;
  pendingTasksCount: number;
  failedTasksCount: number;
  errorCode?: string;
  errorMessage?: string;
}

interface DriveApiNode {
  id: string;
  name?: string;
  mimeType?: string;
  trashed?: boolean;
  parents?: string[];
  appProperties?: Record<string, string>;
  size?: string;
}

class Stage2DriveAuthError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'Stage2DriveAuthError';
  }
}

export interface Stage2DriveSyncEngineOptions {
  executor: PostgresExecutor;
  repository: WorkspaceDriveRepository;
  syncHub: PostgresSyncHub;
  getAccessToken: (workspaceId: string) => Promise<{ accessToken: string; email: string | null }>;
  fetchImpl?: typeof fetch;
  nowMs?: () => number;
  codec?: ParquetCodecName;
  pollIntervalMs?: number;
  syncLeaseMs?: number;
  maxRetryAttempts?: number;
  /** Verified inactivity threshold before releasing temporary PG CRM cache rows (default: 4h / VEYLO_DRIVE_PERSISTENCE_IDLE_MINUTES). */
  idleCacheReleaseMs?: number;
  /** Feature flag for automatic background cache eviction after verified inactivity (default: false / VEYLO_STAGE2_CACHE_EVICTION_ENABLED). */
  autoCacheEvictionEnabled?: boolean;
  workerId?: string;
  withDistributedLock?: <T>(key: string, fn: () => Promise<T>) => Promise<T>;
  redisLock?: {
    withLock<T>(
      key: string,
      fn: () => Promise<T>,
      ttlMs?: number
    ): Promise<{
      acquired: boolean;
      result?: T;
      unavailable?: boolean;
      errorReason?: 'busy' | 'connection_failed' | 'timeout' | 'unavailable';
      errorMessage?: string;
    }>;
  };
  /** Optional Firestore-authoritative Drive identity registry (enforces mismatch checks & registers canonical driveFileIds). */
  identityRegistry?: DriveIdentityRegistry;
  /** Optional read-only Stage 1 verified archive loader for pre-Stage-2 historical recovery (Admin only). */
  loadStage1ArchiveSnapshot?: (workspaceId: string) => Promise<{
    source: 'stage1_archive' | 'stage1_archive_collections' | 'stage1_partitioned';
    manifestVersion: number;
    watermarkSeq: number;
    snapshot: object;
    customRoles?: Array<object>;
    tombstones?: Array<{
      module: string;
      recordId: string;
      deletedAt?: string;
      revision?: number;
      seqNo?: number;
    }>;
    archiveId?: string;
    manifestChecksum?: string;
    manifestSha256MatchedPg?: boolean | null;
    collectionFallbackUsed?: boolean;
    verifiedFilesCount?: number;
    layoutMode?: 'two_level' | 'legacy_three_level';
    identitySource?: 'firestore' | 'folder_registry' | 'postgres_connection';
  } | null>;
  /**
   * Maximum number of historical journal entries retained in changes.jsonl below the
   * SHA-256-verified Parquet snapshot watermark during compaction (default: 200).
   */
  journalCompactionTailSize?: number;
}

class Stage2CorruptJournalError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'Stage2CorruptJournalError';
  }
}

export class Stage2DriveHttpError extends Error {
  readonly status: number;
  readonly kind: DriveHttpErrorKind;

  constructor(status: number, kind: DriveHttpErrorKind, message: string) {
    super(message);
    this.name = 'Stage2DriveHttpError';
    this.status = status;
    this.kind = kind;
    Object.setPrototypeOf(this, new.target.prototype);
  }
}

function classifyStage2DriveError(err: unknown): {
  message: string;
  isAuth: boolean;
  isPermanent: boolean;
} {
  const message = redactSecretsForLog(err instanceof Error ? err.message : String(err));
  const isAuth =
    err instanceof Stage2DriveAuthError ||
    (err instanceof Stage2DriveHttpError && err.kind === 'auth_expired') ||
    /\b401\b|invalid_grant|revoked|token expired/i.test(message);
  if (isAuth) {
    return { message, isAuth: true, isPermanent: false };
  }
  if (err instanceof Stage2DriveHttpError && err.kind === 'rate_limited') {
    return { message, isAuth: false, isPermanent: false };
  }
  if (err instanceof Stage2DriveHttpError && err.kind === 'permission_denied') {
    return { message, isAuth: false, isPermanent: true };
  }
  const isPermanent =
    err instanceof DriveFolderRepairError ||
    err instanceof Stage2CorruptJournalError ||
    /DRIVE_FOLDER_REPAIR_REQUIRED|DUPLICATE_DRIVE_FOLDERS_DETECTED|appProperties check|corrupt|invalid jsonl/i.test(message) ||
    /\((400|403|404)\)/.test(message);
  return { message, isAuth: false, isPermanent };
}

function sha256Hex(buf: Uint8Array | Buffer | string): string {
  return crypto.createHash('sha256').update(buf).digest('hex');
}

function stableNormalizeValue(val: unknown): unknown {
  if (val === null || val === undefined) return val;
  if (Array.isArray(val)) return val.map(stableNormalizeValue);
  if (val instanceof Date) return val.toISOString();
  if (typeof val === 'object') {
    const out: Record<string, unknown> = {};
    for (const k of Object.keys(val as Record<string, unknown>).sort()) {
      const child = (val as Record<string, unknown>)[k];
      if (child !== undefined) {
        out[k] = stableNormalizeValue(child);
      }
    }
    return out;
  }
  return val;
}

function canonicalDataHash(data: Record<string, unknown>): string {
  return sha256Hex(JSON.stringify(stableNormalizeValue(data || {})));
}

function safeParseJsonObject(val: unknown): Record<string, unknown> {
  if (!val) return {};
  if (typeof val === 'object' && !Array.isArray(val)) {
    return val as Record<string, unknown>;
  }
  if (typeof val === 'string') {
    try {
      const parsed = JSON.parse(val);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return parsed as Record<string, unknown>;
      }
    } catch {
      return {};
    }
  }
  return {};
}

interface ReconstructedDriveRecord {
  recordId: string;
  ownerUid: string;
  revision: number;
  seqNo: number;
  isDeleted: boolean;
  deletedAt: string | null;
  updatedAt: string;
  data: Record<string, unknown>;
}

const STAGE1_ARRAY_MODULES = [
  'companies',
  'contacts',
  'deals',
  'activities',
  'campaigns',
  'quotes',
  'automations',
  'bookingLinks',
  'teamMembers',
  'outboundWebhooks',
  'auditLogs',
  'teamActivity',
  'teamNotifications',
  'crmHistory',
] as const;

const ADMIN_ONLY_PULL_MODULES = new Set([
  'customRoles',
  'auditLogs',
  'teamSettings',
  'outboundWebhooks',
]);

function escapeQueryVal(v: string): string {
  return String(v).replace(/\\/g, '\\\\').replace(/'/g, "\\'");
}

function computeRetryDelayMs(attempts: number): number {
  const exp = Math.min(15 * 60_000, 15_000 * Math.pow(2, Math.max(0, attempts - 1)));
  return Math.round(exp);
}

function parseJsonlEntries(raw: string, sourceLabel = 'changes.jsonl'): Array<Record<string, unknown>> {
  const out: Array<Record<string, unknown>> = [];
  const lines = raw.split('\n');
  for (let i = 0; i < lines.length; i++) {
    const trimmed = lines[i]!.trim();
    if (!trimmed) continue;
    try {
      const parsed = JSON.parse(trimmed);
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw new Stage2CorruptJournalError(
          `Corrupt JSONL entry in ${sourceLabel} at line ${i + 1}: expected JSON object.`
        );
      }
      out.push(parsed as Record<string, unknown>);
    } catch (err) {
      if (err instanceof Stage2CorruptJournalError) throw err;
      throw new Stage2CorruptJournalError(
        `Corrupt JSONL entry in ${sourceLabel} at line ${i + 1}: invalid JSON.`
      );
    }
  }
  return out;
}

export function createStage2DriveSyncEngine(options: Stage2DriveSyncEngineOptions) {
  const fetchImpl = options.fetchImpl ?? fetch;
  const nowMs = options.nowMs ?? (() => Date.now());
  const codec: ParquetCodecName = options.codec ?? resolveDefaultParquetCodec();
  const pollIntervalMs = Math.max(2_000, options.pollIntervalMs ?? 30_000);
  const syncLeaseMs = Math.max(5_000, options.syncLeaseMs ?? DEFAULT_STAGE2_SYNC_LEASE_MS);
  const maxRetryAttempts = Math.max(1, options.maxRetryAttempts ?? DEFAULT_STAGE2_MAX_RETRY_ATTEMPTS);
  const defaultIdleCacheReleaseMs = Math.max(
    1,
    options.idleCacheReleaseMs ?? resolveDrivePersistenceIdleConfig().idleMs
  );
  const autoCacheEvictionEnabled =
    options.autoCacheEvictionEnabled ?? resolveStage2CacheEvictionEnabled();
  const workerId =
    options.workerId ||
    `s2_${process.pid}_${crypto.randomBytes(6).toString('hex')}`;
  const localLocks = new Map<string, Promise<unknown>>();
  const idleTimers = new Map<string, ReturnType<typeof setTimeout>>();
  let pollerTimer: ReturnType<typeof setInterval> | null = null;
  let runningCycle = false;
  let lastCycleStartedAt: string | null = null;
  let lastCycleSucceededAt: string | null = null;
  let lastCycleFailedAt: string | null = null;
  let lastCycleErrorCode: string | null = null;
  let lastCacheReleaseFailedAt: string | null = null;
  let lastCacheReleaseErrorCode: string | null = null;

  const sanitizeCycleErrorCode = (raw: unknown): string => {
    const candidate = String(raw ?? '')
      .trim()
      .toUpperCase()
      .replace(/[^A-Z0-9_:-]/g, '_');
    if (candidate && /^[A-Z0-9_:-]{1,64}$/.test(candidate)) {
      return candidate;
    }
    return 'CYCLE_ERROR';
  };

  const withWorkspaceLock = async <T>(
    workspaceId: string,
    fn: () => Promise<T>
  ): Promise<{ acquired: boolean; result?: T; lockMode?: 'redis+pg' | 'pg_advisory' | 'custom' }> => {
    const redisKey = `veylo:stage2_sync:${workspaceId}`;
    const pgKey = `stage2_sync:${workspaceId}`;
    const execLocal = async (): Promise<T> => {
      const prior = localLocks.get(redisKey) ?? Promise.resolve();
      let release!: () => void;
      const gate = new Promise<void>((r) => {
        release = r;
      });
      const tail = prior.then(() => gate);
      localLocks.set(redisKey, tail);
      await prior.catch(() => undefined);
      try {
        return await fn();
      } finally {
        release();
        if (localLocks.get(redisKey) === tail) {
          localLocks.delete(redisKey);
        }
      }
    };

    const runWithPgAdvisory = async (): Promise<{ acquired: boolean; result?: T; lockMode: 'pg_advisory' }> => {
      const pgOutcome = await options.executor.withAdvisoryLock(pgKey, execLocal);
      return { acquired: pgOutcome.acquired, result: pgOutcome.result, lockMode: 'pg_advisory' };
    };

    if (options.redisLock) {
      let redisRes: {
        acquired: boolean;
        result?: { acquired: boolean; result?: T };
        unavailable?: boolean;
        errorReason?: 'busy' | 'connection_failed' | 'timeout' | 'unavailable';
        errorMessage?: string;
      };
      try {
        redisRes = await options.redisLock.withLock(
          redisKey,
          () => options.executor.withAdvisoryLock(pgKey, execLocal),
          120_000
        );
      } catch (err) {
        const safeMsg = redactSecretsForLog(err instanceof Error ? err.message : String(err));
        console.warn(`[stage2-sync] Redis lock error (${safeMsg}); falling back to PostgreSQL advisory lock.`);
        return runWithPgAdvisory();
      }

      if (!redisRes.acquired) {
        // Distinguish Redis outage/timeout/connection error from genuine lock contention
        if (redisRes.unavailable) {
          console.warn(
            `[stage2-sync] Redis lock unavailable (${redisRes.errorReason || 'unavailable'}); falling back to PostgreSQL advisory lock.`
          );
          return runWithPgAdvisory();
        }
        return { acquired: false };
      }

      if (!redisRes.result) {
        return { acquired: false };
      }
      return {
        acquired: redisRes.result.acquired,
        result: redisRes.result.result,
        lockMode: 'redis+pg',
      };
    }

    if (options.withDistributedLock) {
      const result = await options.withDistributedLock(redisKey, execLocal);
      return { acquired: true, result, lockMode: 'custom' };
    }

    // No Redis configured: use PostgreSQL advisory lock so multi-replica deployments stay safe
    return runWithPgAdvisory();
  };

  // ---------- Low-level canonical Google Drive helpers ----------

  const driveGetMeta = async (accessToken: string, fileId: string): Promise<DriveApiNode | null> => {
    const fields = encodeURIComponent('id,name,mimeType,trashed,parents,appProperties,size');
    const resp = await fetchImpl(
      `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(fileId)}?fields=${fields}`,
      { headers: { Authorization: `Bearer ${accessToken}` } }
    );
    if (resp.status === 404) return null;
    const statusKind = classifyDriveHttpStatus(resp.status);
    if (statusKind === 'auth_expired') {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (statusKind === 'permission_denied') {
      throw new Stage2DriveHttpError(
        resp.status,
        'permission_denied',
        `Google Drive permission denied during metadata lookup (${resp.status}).`
      );
    }
    if (statusKind === 'rate_limited') {
      throw new Stage2DriveHttpError(
        resp.status,
        'rate_limited',
        `Google Drive rate limit reached during metadata lookup (${resp.status}).`
      );
    }
    if (!resp.ok) {
      throw new Stage2DriveHttpError(
        resp.status,
        statusKind,
        `Google Drive metadata lookup failed (${resp.status}).`
      );
    }
    return (await resp.json()) as DriveApiNode;
  };

  const driveFindFolderByAppProps = async (params: {
    accessToken: string;
    parentId: string;
    appProps: Record<string, string>;
  }): Promise<DriveApiNode | null> => {
    const clauses = [
      `mimeType = '${DRIVE_FOLDER_MIME}'`,
      'trashed = false',
      `'${escapeQueryVal(params.parentId)}' in parents`,
    ];
    for (const [k, v] of Object.entries(params.appProps)) {
      clauses.push(
        `appProperties has { key='${escapeQueryVal(k)}' and value='${escapeQueryVal(v)}' }`
      );
    }
    const q = encodeURIComponent(clauses.join(' and '));
    const fields = encodeURIComponent('files(id,name,mimeType,trashed,parents,appProperties)');
    const resp = await fetchImpl(
      `https://www.googleapis.com/drive/v3/files?q=${q}&pageSize=10&fields=${fields}`,
      { headers: { Authorization: `Bearer ${params.accessToken}` } }
    );
    if (resp.status === 401) {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (!resp.ok) {
      throw new Error(`Google Drive folder recovery lookup failed (${resp.status}).`);
    }
    const data = (await resp.json().catch(() => ({}))) as { files?: DriveApiNode[] };
    const matches = (data.files || []).filter(
      (f) => f && f.id && f.mimeType === DRIVE_FOLDER_MIME && !f.trashed
    );
    if (matches.length === 0) return null;
    if (matches.length > 1) {
      throw new DriveFolderRepairError(
        'DUPLICATE_DRIVE_FOLDERS_DETECTED',
        'Multiple folders matched canonical collection metadata. Manual repair required.',
        { duplicateFolderIds: matches.map((m) => m.id) }
      );
    }
    return matches[0]!;
  };

  const driveCreateFolder = async (params: {
    accessToken: string;
    name: string;
    parentId: string;
    appProps: Record<string, string>;
  }): Promise<DriveApiNode> => {
    const fields = encodeURIComponent('id,name,mimeType,trashed,parents,appProperties');
    const resp = await fetchImpl(`https://www.googleapis.com/drive/v3/files?fields=${fields}`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${params.accessToken}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify({
        name: params.name,
        mimeType: DRIVE_FOLDER_MIME,
        parents: [params.parentId],
        appProperties: params.appProps,
      }),
    });
    if (resp.status === 401) {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (!resp.ok) {
      throw new Error(`Google Drive folder creation failed (${resp.status}).`);
    }
    const created = (await resp.json()) as DriveApiNode;
    if (!created?.id) {
      throw new Error('Google Drive did not return a canonical folder ID.');
    }
    return created;
  };

  const driveListFoldersByExactName = async (params: {
    accessToken: string;
    parentId: string;
    name: string;
  }): Promise<DriveApiNode[]> => {
    const clauses = [
      `mimeType = '${DRIVE_FOLDER_MIME}'`,
      `name = '${escapeQueryVal(params.name)}'`,
      'trashed = false',
      `'${escapeQueryVal(params.parentId)}' in parents`,
    ];
    const q = encodeURIComponent(clauses.join(' and '));
    const fields = encodeURIComponent('files(id,name,mimeType,trashed,parents,appProperties)');
    const resp = await fetchImpl(
      `https://www.googleapis.com/drive/v3/files?q=${q}&pageSize=20&fields=${fields}`,
      { headers: { Authorization: `Bearer ${params.accessToken}` } }
    );
    if (resp.status === 401) {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (!resp.ok) {
      throw new Error(`Google Drive duplicate folder check failed (${resp.status}).`);
    }
    const data = (await resp.json().catch(() => ({}))) as { files?: DriveApiNode[] };
    return (data.files || []).filter(
      (f) =>
        f &&
        f.id &&
        f.mimeType === DRIVE_FOLDER_MIME &&
        !f.trashed &&
        f.name === params.name &&
        (!Array.isArray(f.parents) || f.parents.length === 0 || f.parents.includes(params.parentId))
    );
  };

  const ensureCanonicalSubfolder = async (params: {
    accessToken: string;
    storedFolderId?: string | null;
    name: string;
    parentId: string;
    appProps: Record<string, string>;
    nodeLabel: string;
    allowMissingOrTrashedRepair?: boolean;
    parentWasReplaced?: boolean;
    checkDuplicateNameUnderParent?: boolean;
    allowMissingOptionalPropKeys?: string[];
  }): Promise<{
    id: string;
    repairedFromMissingOrTrashed: boolean;
    recovered: boolean;
    previousFolderId: string | null;
  }> => {
    let repairedFromMissingOrTrashed = false;
    let previousFolderId: string | null = null;
    const allowRepair = params.allowMissingOrTrashedRepair ?? true;
    const optionalKeys = new Set(params.allowMissingOptionalPropKeys || []);

    if (params.storedFolderId) {
      const existing = await driveGetMeta(params.accessToken, params.storedFolderId);
      let detachedByReplacedParent = false;
      if (existing && !existing.trashed && existing.mimeType === DRIVE_FOLDER_MIME) {
        if (!Array.isArray(existing.parents) || !existing.parents.includes(params.parentId)) {
          if (allowRepair && params.parentWasReplaced) {
            detachedByReplacedParent = true;
          } else {
            throw new DriveFolderRepairError(
              'DRIVE_FOLDER_REPAIR_REQUIRED',
              `Stored canonical folder for ${params.nodeLabel} is no longer inside its expected parent.`,
              { folderId: params.storedFolderId }
            );
          }
        }
      }
      if (!existing || existing.trashed || existing.mimeType !== DRIVE_FOLDER_MIME || detachedByReplacedParent) {
        if (!allowRepair) {
          throw new DriveFolderRepairError(
            'DRIVE_FOLDER_REPAIR_REQUIRED',
            `Stored canonical folder for ${params.nodeLabel} is missing, trashed, or invalid.`,
            { folderId: params.storedFolderId }
          );
        }
        repairedFromMissingOrTrashed = true;
        previousFolderId = params.storedFolderId;
      } else {
        const actualProps = existing.appProperties || {};
        for (const [k, v] of Object.entries(params.appProps)) {
          if (actualProps[k] === undefined && optionalKeys.has(k)) {
            continue;
          }
          if (
            k === 'veyloNodeKey' &&
            actualProps[k] &&
            (actualProps[k] === v || actualProps[k] === `${v}:root` || `${actualProps[k]}:root` === v)
          ) {
            continue;
          }
          if (actualProps[k] !== v) {
            throw new DriveFolderRepairError(
              'DRIVE_FOLDER_REPAIR_REQUIRED',
              `Stored canonical folder for ${params.nodeLabel} failed appProperties check (${k}).`,
              { folderId: params.storedFolderId }
            );
          }
        }
        return {
          id: existing.id,
          repairedFromMissingOrTrashed: false,
          recovered: false,
          previousFolderId: null,
        };
      }
    }

    const recovered = await driveFindFolderByAppProps({
      accessToken: params.accessToken,
      parentId: params.parentId,
      appProps: params.appProps,
    });
    if (recovered) {
      return {
        id: recovered.id,
        repairedFromMissingOrTrashed,
        recovered: true,
        previousFolderId,
      };
    }

    if (params.checkDuplicateNameUnderParent) {
      const rawCandidates = await driveListFoldersByExactName({
        accessToken: params.accessToken,
        parentId: params.parentId,
        name: params.name,
      });
      const candidates = rawCandidates.filter((c) => {
        const ap = c.appProperties;
        if (
          ap?.veyloWorkspaceId &&
          params.appProps.veyloWorkspaceId &&
          ap.veyloWorkspaceId !== params.appProps.veyloWorkspaceId
        ) {
          return false;
        }
        if (
          ap?.veyloUserId &&
          params.appProps.veyloUserId &&
          ap.veyloUserId !== params.appProps.veyloUserId
        ) {
          return false;
        }
        return true;
      });
      if (candidates.length > 1) {
        throw new DriveFolderRepairError(
          'DUPLICATE_DRIVE_FOLDERS_DETECTED',
          `Multiple existing "${params.name}" folders were found under ${params.nodeLabel}. Manual repair required.`,
          { duplicateFolderIds: candidates.map((c) => c.id) }
        );
      }
      if (candidates.length === 1) {
        const match = candidates[0]!;
        const actualProps = match.appProperties || {};
        if (
          actualProps.veyloWorkspaceId &&
          params.appProps.veyloWorkspaceId &&
          actualProps.veyloWorkspaceId !== params.appProps.veyloWorkspaceId
        ) {
          throw new DriveFolderRepairError(
            'DRIVE_FOLDER_REPAIR_REQUIRED',
            `Existing "${params.name}" folder (${match.id}) belongs to a different workspace.`,
            { folderId: match.id }
          );
        }
        if (
          actualProps.veyloUserId &&
          params.appProps.veyloUserId &&
          actualProps.veyloUserId !== params.appProps.veyloUserId
        ) {
          throw new DriveFolderRepairError(
            'DRIVE_FOLDER_REPAIR_REQUIRED',
            `Existing "${params.name}" folder (${match.id}) belongs to a different user.`,
            { folderId: match.id }
          );
        }
      }
    }

    const created = await driveCreateFolder({
      accessToken: params.accessToken,
      name: params.name,
      parentId: params.parentId,
      appProps: params.appProps,
    });
    if (repairedFromMissingOrTrashed) {
      const readBack = await driveGetMeta(params.accessToken, created.id);
      if (
        !readBack ||
        readBack.trashed ||
        readBack.mimeType !== DRIVE_FOLDER_MIME ||
        (Array.isArray(readBack.parents) &&
          readBack.parents.length > 0 &&
          !readBack.parents.includes(params.parentId))
      ) {
        throw new Error(`Post-creation Google Drive verification failed for ${params.nodeLabel}.`);
      }
    }
    return {
      id: created.id,
      repairedFromMissingOrTrashed,
      recovered: false,
      previousFolderId,
    };
  };

  const driveFindFileByAppProps = async (params: {
    accessToken: string;
    parentId: string;
    appProps: Record<string, string>;
  }): Promise<DriveApiNode | null> => {
    const clauses = [
      `mimeType != '${DRIVE_FOLDER_MIME}'`,
      'trashed = false',
      `'${escapeQueryVal(params.parentId)}' in parents`,
    ];
    for (const [k, v] of Object.entries(params.appProps)) {
      clauses.push(
        `appProperties has { key='${escapeQueryVal(k)}' and value='${escapeQueryVal(v)}' }`
      );
    }
    const q = encodeURIComponent(clauses.join(' and '));
    const fields = encodeURIComponent('files(id,name,mimeType,trashed,parents,appProperties,size)');
    const resp = await fetchImpl(
      `https://www.googleapis.com/drive/v3/files?q=${q}&pageSize=5&fields=${fields}`,
      { headers: { Authorization: `Bearer ${params.accessToken}` } }
    );
    if (resp.status === 401) {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (!resp.ok) {
      throw new Error(`Google Drive file recovery lookup failed (${resp.status}).`);
    }
    const data = (await resp.json().catch(() => ({}))) as { files?: DriveApiNode[] };
    const matches = (data.files || []).filter((f) => f && f.id && !f.trashed);
    return matches[0] ?? null;
  };

  const driveListParquetFilesInFolder = async (params: {
    accessToken: string;
    parentId: string;
    workspaceId: string;
    ownerUid: string;
    isShared: boolean;
  }): Promise<{ files: DriveApiNode[]; error?: string }> => {
    const clauses = [
      `mimeType != '${DRIVE_FOLDER_MIME}'`,
      'trashed = false',
      `'${escapeQueryVal(params.parentId)}' in parents`,
      `appProperties has { key='veyloWorkspaceId' and value='${escapeQueryVal(params.workspaceId)}' }`,
    ];
    if (!params.isShared) {
      clauses.push(
        `appProperties has { key='veyloOwnerUid' and value='${escapeQueryVal(params.ownerUid)}' }`
      );
    }
    const q = encodeURIComponent(clauses.join(' and '));
    const fields = encodeURIComponent(
      'nextPageToken,files(id,name,mimeType,trashed,parents,appProperties,size)'
    );
    const collected: DriveApiNode[] = [];
    const seenIds = new Set<string>();
    let pageToken: string | undefined;
    for (let page = 0; page < 20; page += 1) {
      const tokenParam = pageToken ? `&pageToken=${encodeURIComponent(pageToken)}` : '';
      const resp = await fetchImpl(
        `https://www.googleapis.com/drive/v3/files?q=${q}&pageSize=100&fields=${fields}${tokenParam}`,
        { headers: { Authorization: `Bearer ${params.accessToken}` } }
      );
      if (resp.status === 401) {
        throw new Stage2DriveAuthError(
          'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
        );
      }
      if (!resp.ok) {
        return {
          files: collected,
          error: `Google Drive snapshot listing failed (${resp.status}).`,
        };
      }
      const data = (await resp.json().catch(() => ({}))) as {
        files?: DriveApiNode[];
        nextPageToken?: string;
      };
      for (const f of data.files || []) {
        if (!f || !f.id || f.trashed || seenIds.has(f.id)) continue;
        if (f.mimeType === DRIVE_FOLDER_MIME) continue;
        const name = String(f.name || '');
        if (!name.toLowerCase().endsWith('.parquet')) continue;
        if (Array.isArray(f.parents) && f.parents.length > 0 && !f.parents.includes(params.parentId)) {
          continue;
        }
        // Strict ownership verification for unlisted folder scan files (never weaken!)
        if (f.appProperties?.veyloWorkspaceId !== params.workspaceId) continue;
        if (!params.isShared && f.appProperties?.veyloOwnerUid !== params.ownerUid) continue;
        seenIds.add(f.id);
        collected.push(f);
      }
      if (!data.nextPageToken) break;
      pageToken = data.nextPageToken;
    }
    return { files: collected };
  };

  const driveUploadFile = async (params: {
    accessToken: string;
    existingFileId?: string | null;
    parentId: string;
    filename: string;
    contentType: string;
    bytes: Buffer;
    appProps: Record<string, string>;
  }): Promise<string> => {
    let targetId = params.existingFileId ?? null;
    if (targetId) {
      const meta = await driveGetMeta(params.accessToken, targetId);
      if (!meta || meta.trashed) {
        targetId = null;
      } else {
        if (
          Array.isArray(meta.parents) &&
          meta.parents.length > 0 &&
          !meta.parents.includes(params.parentId)
        ) {
          throw new DriveFolderRepairError(
            'DRIVE_FOLDER_REPAIR_REQUIRED',
            `Canonical Drive file "${params.filename}" (${targetId}) is no longer located inside its expected parent folder (${params.parentId}). Refusing to overwrite a misplaced file.`
          );
        }
        const expectedWs = params.appProps.veyloWorkspaceId;
        if (
          expectedWs &&
          meta.appProperties?.veyloWorkspaceId &&
          meta.appProperties.veyloWorkspaceId !== expectedWs
        ) {
          throw new DriveFolderRepairError(
            'DRIVE_FOLDER_REPAIR_REQUIRED',
            `Canonical Drive file "${params.filename}" (${targetId}) belongs to a different workspace (${meta.appProperties.veyloWorkspaceId}).`
          );
        }
        const expectedOwner = params.appProps.veyloOwnerUid;
        if (
          expectedOwner &&
          meta.appProperties?.veyloOwnerUid &&
          meta.appProperties.veyloOwnerUid !== expectedOwner
        ) {
          throw new DriveFolderRepairError(
            'DRIVE_FOLDER_REPAIR_REQUIRED',
            `Canonical Drive file "${params.filename}" (${targetId}) belongs to a different owner (${meta.appProperties.veyloOwnerUid}).`
          );
        }
      }
    }
    if (!targetId) {
      const recovered = await driveFindFileByAppProps({
        accessToken: params.accessToken,
        parentId: params.parentId,
        appProps: params.appProps,
      });
      if (recovered?.id) {
        targetId = recovered.id;
      }
    }

    if (targetId) {
      const resp = await fetchImpl(
        `https://www.googleapis.com/upload/drive/v3/files/${encodeURIComponent(targetId)}?uploadType=media&fields=id`,
        {
          method: 'PATCH',
          headers: {
            Authorization: `Bearer ${params.accessToken}`,
            'Content-Type': params.contentType,
          },
          body: new Uint8Array(params.bytes),
        }
      );
      if (resp.status === 401) {
        throw new Stage2DriveAuthError(
          'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
        );
      }
      if (!resp.ok) {
        throw new Error(`Google Drive update failed for ${params.filename} (${resp.status}).`);
      }
      const data = (await resp.json().catch(() => ({}))) as { id?: string };
      return data.id || targetId;
    }

    const boundary = `veylo_s2_${crypto.randomBytes(10).toString('hex')}`;
    const metadata = JSON.stringify({
      name: params.filename,
      parents: [params.parentId],
      mimeType: params.contentType,
      appProperties: params.appProps,
    });
    const body = Buffer.concat([
      Buffer.from(
        `--${boundary}\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n${metadata}\r\n` +
          `--${boundary}\r\nContent-Type: ${params.contentType}\r\n\r\n`,
        'utf8'
      ),
      params.bytes,
      Buffer.from(`\r\n--${boundary}--`, 'utf8'),
    ]);
    const resp = await fetchImpl(
      'https://www.googleapis.com/upload/drive/v3/files?uploadType=multipart&fields=id',
      {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${params.accessToken}`,
          'Content-Type': `multipart/related; boundary=${boundary}`,
        },
        body: new Uint8Array(body),
      }
    );
    if (resp.status === 401) {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (!resp.ok) {
      throw new Error(`Google Drive upload failed for ${params.filename} (${resp.status}).`);
    }
    const created = (await resp.json()) as { id?: string };
    if (!created?.id) {
      throw new Error(`Google Drive did not return a file ID for ${params.filename}.`);
    }
    return created.id;
  };

  const driveDownloadBytes = async (accessToken: string, fileId: string): Promise<Buffer | null> => {
    const resp = await fetchImpl(
      `https://www.googleapis.com/drive/v3/files/${encodeURIComponent(fileId)}?alt=media`,
      { headers: { Authorization: `Bearer ${accessToken}` } }
    );
    if (resp.status === 404) return null;
    if (resp.status === 401) {
      throw new Stage2DriveAuthError(
        'Google Drive authorization expired or was revoked. Please reconnect Google Drive.'
      );
    }
    if (!resp.ok) {
      throw new Error(`Google Drive read-back failed (${resp.status}).`);
    }
    return Buffer.from(await resp.arrayBuffer());
  };

  // ---------- Collection sync implementation ----------

  const claimOperationsForSync = async (params: {
    workspaceId: string;
    opIds: string[];
    force?: boolean;
  }): Promise<string[]> => {
    if (params.opIds.length === 0) return [];
    const nowEpoch = nowMs();
    const nowIso = new Date(nowEpoch).toISOString();
    const leaseExpiresIso = new Date(nowEpoch + syncLeaseMs).toISOString();
    const res = await options.executor.query<{ operation_id: string }>(
      params.force
        ? `UPDATE sync_operations
           SET drive_sync_status = 'syncing',
               drive_sync_started_at = $3::timestamptz,
               drive_sync_lease_expires_at = $4::timestamptz,
               drive_sync_lease_owner = $5
           WHERE workspace_id = $1
             AND operation_id = ANY($2::text[])
             AND COALESCE(drive_sync_status, 'pending') <> 'synced'
             AND (
               COALESCE(drive_sync_status, 'pending') IN ('pending', 'failed')
               OR drive_sync_lease_expires_at IS NULL
               OR drive_sync_lease_expires_at <= $3::timestamptz
               OR drive_sync_lease_owner = $5
             )
           RETURNING operation_id`
        : `UPDATE sync_operations
           SET drive_sync_status = 'syncing',
               drive_sync_started_at = $3::timestamptz,
               drive_sync_lease_expires_at = $4::timestamptz,
               drive_sync_lease_owner = $5
           WHERE workspace_id = $1
             AND operation_id = ANY($2::text[])
             AND (
               COALESCE(drive_sync_status, 'pending') IN ('pending', 'failed')
               OR (
                 drive_sync_status = 'syncing'
                 AND (drive_sync_lease_expires_at IS NULL OR drive_sync_lease_expires_at <= $3::timestamptz)
               )
             )
           RETURNING operation_id`,
      [params.workspaceId, params.opIds, nowIso, leaseExpiresIso, workerId]
    );
    return res.rows.map((r) => String(r.operation_id));
  };

  const markOperationsStatus = async (params: {
    workspaceId: string;
    opIds: string[];
    status: 'pending' | 'syncing' | 'synced' | 'failed';
    errorMessage?: string | null;
    nextRetryAt?: Date | null;
    forcePermanentAttemptCap?: boolean;
  }) => {
    if (params.opIds.length === 0) return;
    const nowIso = new Date(nowMs()).toISOString();
    if (params.status === 'synced') {
      await options.executor.query(
        `UPDATE sync_operations
         SET drive_sync_status = 'synced',
             drive_verified_at = $3::timestamptz,
             drive_last_error = NULL,
             drive_next_retry_at = NULL,
             drive_sync_started_at = NULL,
             drive_sync_lease_expires_at = NULL,
             drive_sync_lease_owner = NULL
         WHERE workspace_id = $1
           AND operation_id = ANY($2::text[])
           AND (drive_sync_lease_owner = $4 OR drive_sync_lease_owner IS NULL)`,
        [params.workspaceId, params.opIds, nowIso, workerId]
      );
    } else if (params.status === 'failed') {
      await options.executor.query(
        `UPDATE sync_operations
         SET drive_sync_status = 'failed',
             drive_sync_attempts = CASE
               WHEN $5::boolean THEN GREATEST(drive_sync_attempts + 1, $6::integer)
               ELSE drive_sync_attempts + 1
             END,
             drive_last_error = $3,
             drive_next_retry_at = $4::timestamptz,
             drive_sync_started_at = NULL,
             drive_sync_lease_expires_at = NULL,
             drive_sync_lease_owner = NULL
         WHERE workspace_id = $1
           AND operation_id = ANY($2::text[])
           AND (drive_sync_lease_owner = $7 OR drive_sync_lease_owner IS NULL)`,
        [
          params.workspaceId,
          params.opIds,
          (params.errorMessage || 'Drive sync failed.').slice(0, 500),
          params.nextRetryAt ? params.nextRetryAt.toISOString() : null,
          Boolean(params.forcePermanentAttemptCap),
          maxRetryAttempts,
          workerId,
        ]
      );
    } else {
      await options.executor.query(
        `UPDATE sync_operations
         SET drive_sync_status = $3,
             drive_last_error = $4,
             drive_next_retry_at = $5::timestamptz,
             drive_sync_started_at = NULL,
             drive_sync_lease_expires_at = NULL,
             drive_sync_lease_owner = NULL
         WHERE workspace_id = $1 AND operation_id = ANY($2::text[])`,
        [
          params.workspaceId,
          params.opIds,
          params.status,
          params.errorMessage ? params.errorMessage.slice(0, 500) : null,
          params.nextRetryAt ? params.nextRetryAt.toISOString() : null,
        ]
      );
    }
  };

  const getStatusInternal = async (
    workspaceId: string,
    opts?: { scopeToOwnerUid?: string }
  ): Promise<Stage2DriveSyncStatus> => {
    const scopeUid = opts?.scopeToOwnerUid?.trim() || null;
    const [conn, wsStateRes, opsCountsRes, collections, nextRetryRes] = await Promise.all([
      options.repository.getConnection(workspaceId),
      options.executor.query<Record<string, unknown>>(
        `SELECT last_accepted_seq_no, last_accepted_change_at, drive_sync_status, drive_last_synced_seq,
                drive_next_retry_at, drive_last_error, last_verified_at
         FROM sync_workspace_state
         WHERE workspace_id = $1`,
        [workspaceId]
      ),
      scopeUid
        ? options.executor.query<{ status: string; cnt: string | number }>(
            `SELECT COALESCE(o.drive_sync_status, 'pending') AS status, COUNT(*) AS cnt
             FROM sync_operations o
             LEFT JOIN sync_records r
               ON r.workspace_id = o.workspace_id
              AND r.module = o.module
              AND r.record_id = o.record_id
             WHERE o.workspace_id = $1
               AND COALESCE(NULLIF(r.owner_uid, ''), o.actor_uid) = $2
             GROUP BY COALESCE(o.drive_sync_status, 'pending')`,
            [workspaceId, scopeUid]
          )
        : options.executor.query<{ status: string; cnt: string | number }>(
            `SELECT COALESCE(drive_sync_status, 'pending') AS status, COUNT(*) AS cnt
             FROM sync_operations
             WHERE workspace_id = $1
             GROUP BY COALESCE(drive_sync_status, 'pending')`,
            [workspaceId]
          ),
      scopeUid
        ? options.repository.listCollectionSyncsForWorkspace(workspaceId, scopeUid)
        : options.repository.listCollectionSyncsForWorkspace(workspaceId),
      scopeUid
        ? options.executor.query<{ min_retry: string | Date | null }>(
            `SELECT MIN(o.drive_next_retry_at) AS min_retry
             FROM sync_operations o
             LEFT JOIN sync_records r
               ON r.workspace_id = o.workspace_id
              AND r.module = o.module
              AND r.record_id = o.record_id
             WHERE o.workspace_id = $1
               AND COALESCE(NULLIF(r.owner_uid, ''), o.actor_uid) = $2
               AND o.drive_sync_status = 'failed'
               AND o.drive_sync_attempts < $3
               AND o.drive_next_retry_at IS NOT NULL`,
            [workspaceId, scopeUid, maxRetryAttempts]
          )
        : options.executor.query<{ min_retry: string | Date | null }>(
            `SELECT MIN(drive_next_retry_at) AS min_retry
             FROM sync_operations
             WHERE workspace_id = $1
               AND drive_sync_status = 'failed'
               AND drive_sync_attempts < $2
               AND drive_next_retry_at IS NOT NULL`,
            [workspaceId, maxRetryAttempts]
          ),
    ]);

    const counts = { pending: 0, syncing: 0, synced: 0, failed: 0 };
    for (const row of opsCountsRes.rows) {
      const k = String(row.status);
      const n = Number(row.cnt || 0);
      if (k === 'synced') counts.synced += n;
      else if (k === 'failed') counts.failed += n;
      else if (k === 'syncing') counts.syncing += n;
      else counts.pending += n;
    }

    const wsRow = wsStateRes.rows[0];
    const lastAcceptedSeqNo = scopeUid
      ? collections.reduce((m, c) => Math.max(m, c.lastSyncedSeq), 0)
      : Number(wsRow?.last_accepted_seq_no ?? 0);
    const lastSyncedSeqNo = scopeUid
      ? collections.reduce((m, c) => Math.max(m, c.lastSyncedSeq), 0)
      : Number(wsRow?.drive_last_synced_seq ?? 0);
    const connStatus: Stage2DriveSyncStatus['driveConnectionStatus'] =
      conn?.connectionStatus ?? 'not_provisioned';
    const reconnectRequired = connStatus === 'needs_reconnect';

    let driveSyncStatus: Stage2DriveSyncStatus['driveSyncStatus'] = 'idle';
    if (reconnectRequired) {
      driveSyncStatus = 'needs_reconnect';
    } else if (counts.syncing > 0) {
      driveSyncStatus = 'syncing';
    } else if (counts.failed > 0) {
      driveSyncStatus = 'failed';
    } else if (counts.pending > 0 || (!scopeUid && lastAcceptedSeqNo > lastSyncedSeqNo)) {
      driveSyncStatus = 'pending';
    } else if (lastSyncedSeqNo > 0 || collections.some((c) => c.syncStatus === 'synced')) {
      driveSyncStatus = 'synced';
    }

    const latestVerified =
      collections
        .map((c) => c.lastVerifiedAt)
        .filter((v): v is string => Boolean(v))
        .sort()
        .pop() ??
      (!scopeUid && wsRow?.last_verified_at
        ? new Date(String(wsRow.last_verified_at)).toISOString()
        : null);

    const minRetryRaw = nextRetryRes.rows[0]?.min_retry;
    const derivedNextRetry = minRetryRaw
      ? minRetryRaw instanceof Date
        ? minRetryRaw.toISOString()
        : new Date(String(minRetryRaw)).toISOString()
      : !scopeUid && wsRow?.drive_next_retry_at
        ? new Date(String(wsRow.drive_next_retry_at)).toISOString()
        : null;

    const scopedLastError = scopeUid
      ? collections.find((c) => c.lastError)?.lastError ?? (reconnectRequired ? conn?.lastError ?? null : null)
      : (wsRow?.drive_last_error as string | null) ?? conn?.lastError ?? null;

    const lastAcceptedChangeMs = wsRow?.last_accepted_change_at
      ? new Date(String(wsRow.last_accepted_change_at)).getTime()
      : NaN;
    const scheduledPersistenceAt =
      (counts.pending > 0 || (!scopeUid && lastAcceptedSeqNo > lastSyncedSeqNo)) &&
      Number.isFinite(lastAcceptedChangeMs)
        ? new Date(lastAcceptedChangeMs + defaultIdleCacheReleaseMs).toISOString()
        : null;

    return {
      workspaceId,
      postgresStatus: 'available',
      driveConnectionStatus: connStatus,
      driveSyncStatus,
      driveReconnectRequired: reconnectRequired,
      lastAcceptedSeqNo,
      lastSyncedSeqNo,
      pendingOpsCount: counts.pending + counts.syncing,
      failedOpsCount: counts.failed,
      syncedOpsCount: counts.synced,
      lastVerifiedDriveSaveAt: latestVerified,
      nextRetryAt: derivedNextRetry,
      scheduledPersistenceAt,
      inactivityIdleMinutes: Math.max(1, Math.round(defaultIdleCacheReleaseMs / 60_000)),
      lastError: scopedLastError,
      parquetCodec: codec,
      collections,
    };
  };

  return {
    getParquetCodec(): ParquetCodecName {
      return codec;
    },

    async getDriveSyncStatus(
      workspaceId: string,
      opts?: { scopeToOwnerUid?: string }
    ): Promise<Stage2DriveSyncStatus> {
      return getStatusInternal(workspaceId, opts);
    },

    async listWorkspacesWithPendingDriveSync(
      limit = 25,
      idleMs = defaultIdleCacheReleaseMs
    ): Promise<string[]> {
      const currentMs = nowMs();
      const nowIso = new Date(currentMs).toISOString();
      const idleCutoffIso = new Date(currentMs - Math.max(1, idleMs)).toISOString();
      const res = await options.executor.query<{ workspace_id: string }>(
        `SELECT DISTINCT o.workspace_id
         FROM sync_operations o
         INNER JOIN workspace_drive_connections c ON c.workspace_id = o.workspace_id
         LEFT JOIN sync_workspace_state s ON s.workspace_id = o.workspace_id
         WHERE c.connection_status IN ('ready', 'connected')
           AND (
             (
               COALESCE(o.drive_sync_status, 'pending') = 'pending'
               AND COALESCE(s.last_accepted_change_at, o.server_received_at) <= $4::timestamptz
             )
             OR (
               o.drive_sync_status = 'failed'
               AND o.drive_sync_attempts < $3::integer
               AND (o.drive_next_retry_at IS NULL OR o.drive_next_retry_at <= $1::timestamptz)
             )
             OR (
               o.drive_sync_status = 'syncing'
               AND (o.drive_sync_lease_expires_at IS NULL OR o.drive_sync_lease_expires_at <= $1::timestamptz)
             )
           )
         ORDER BY o.workspace_id ASC
         LIMIT $2`,
        [nowIso, Math.max(1, Math.min(100, limit)), maxRetryAttempts, idleCutoffIso]
      );
      return res.rows.map((r) => String(r.workspace_id));
    },

    async syncWorkspaceNow(params: {
      workspaceId: string;
      force?: boolean;
      restrictToOwnerUid?: string;
    }): Promise<Stage2DriveSyncResult> {
      const { workspaceId } = params;
      const lockOutcome = await withWorkspaceLock(workspaceId, async () => {
        const conn = await options.repository.getConnection(workspaceId);
        if (!conn || (conn.connectionStatus !== 'ready' && conn.connectionStatus !== 'connected')) {
          return {
            synced: false,
            workspaceId,
            syncedOpsCount: 0,
            collectionsUpdated: [],
            filesUploaded: [],
            failedCollections: [],
            lastSyncedSeqNo: 0,
            verifiedAt: null,
            reconnectRequired: conn?.connectionStatus === 'needs_reconnect',
            errorCode: conn?.connectionStatus === 'needs_reconnect'
              ? 'DRIVE_RECONNECT_REQUIRED'
              : 'DRIVE_CONNECTION_NOT_READY',
            errorMessage:
              conn?.connectionStatus === 'needs_reconnect'
                ? 'Google Drive authorization expired or was revoked. Reconnect Google Drive to resume sync.'
                : 'Google Drive is not connected or provisioned yet. Changes remain safely saved in PostgreSQL.',
          };
        }

        if (options.identityRegistry) {
          try {
            const sharedFolders = await options.repository.getSharedFolders(workspaceId);
            await options.identityRegistry.assertPostgresMatchesFirestore({
              workspaceId,
              pgRootFolderId: conn.rootFolderId,
              pgWorkspaceFolderId: conn.workspaceRootFolderId,
              pgMembersFolderId: conn.membersFolderId,
              pgSharedFolderId: sharedFolders?.sharedRootFolderId ?? null,
            });
          } catch (idErr) {
            const msg = idErr instanceof Error ? idErr.message : String(idErr);
            const code = idErr instanceof DriveIdentityError ? idErr.code : 'DRIVE_IDENTITY_MISMATCH';
            return {
              synced: false,
              workspaceId,
              syncedOpsCount: 0,
              collectionsUpdated: [],
              filesUploaded: [],
              failedCollections: [],
              lastSyncedSeqNo: 0,
              verifiedAt: null,
              errorCode: code,
              errorMessage: msg,
            };
          }
        }

        let accessToken: string;
        try {
          const tok = await options.getAccessToken(workspaceId);
          accessToken = tok.accessToken;
        } catch (tokErr) {
          const msg = tokErr instanceof Error ? tokErr.message : String(tokErr);
          const isAuth = /401|expired|revoked|invalid_grant|reconnect/i.test(msg);
          if (isAuth) {
            await options.repository
              .markConnectionStatus(workspaceId, 'needs_reconnect', { lastError: msg.slice(0, 500) })
              .catch(() => undefined);
            await options.executor
              .query(
                `UPDATE sync_workspace_state
                 SET drive_sync_status = 'needs_reconnect',
                     archival_status = 'auth_expired',
                     drive_last_error = $2,
                     updated_at = NOW()
                 WHERE workspace_id = $1`,
                [workspaceId, msg.slice(0, 500)]
              )
              .catch(() => undefined);
          }
          return {
            synced: false,
            workspaceId,
            syncedOpsCount: 0,
            collectionsUpdated: [],
            filesUploaded: [],
            failedCollections: [],
            lastSyncedSeqNo: 0,
            verifiedAt: null,
            reconnectRequired: isAuth,
            errorCode: isAuth ? 'DRIVE_RECONNECT_REQUIRED' : 'DRIVE_TOKEN_UNAVAILABLE',
            errorMessage: msg,
          };
        }

        const nowIso = new Date(nowMs()).toISOString();
        const opFilter = params.force
          ? `COALESCE(drive_sync_status, 'pending') IN ('pending', 'failed', 'syncing')
             AND (
               COALESCE(drive_sync_status, 'pending') <> 'syncing'
               OR drive_sync_lease_expires_at IS NULL
               OR drive_sync_lease_expires_at <= $2::timestamptz
               OR drive_sync_lease_owner = $3
             )`
          : `(
               COALESCE(drive_sync_status, 'pending') = 'pending'
               OR (
                 drive_sync_status = 'failed'
                 AND drive_sync_attempts < $3::integer
                 AND (drive_next_retry_at IS NULL OR drive_next_retry_at <= $2::timestamptz)
               )
               OR (
                 drive_sync_status = 'syncing'
                 AND (drive_sync_lease_expires_at IS NULL OR drive_sync_lease_expires_at <= $2::timestamptz)
               )
             )`;
        const opArgs: unknown[] = params.force
          ? [workspaceId, nowIso, workerId]
          : [workspaceId, nowIso, maxRetryAttempts];
        const pendingRes = await options.executor.query<Record<string, unknown>>(
          `SELECT * FROM sync_operations
           WHERE workspace_id = $1 AND ${opFilter}
           ORDER BY seq_no ASC
           LIMIT 500`,
          opArgs
        );

        const memberFolders = await options.repository.listMemberFolders(workspaceId, {
          includeRevoked: false,
        });
        const memberByUid = new Map(memberFolders.map((m) => [m.userId, m]));
        const fallbackAdminMember =
          (conn.connectedByUserId ? memberByUid.get(conn.connectedByUserId) : undefined) ??
          memberFolders.find((m) => m.memberRole === 'company_admin' && m.crmFolderId) ??
          null;

        const repairedFolders: RepairedDriveFolderItem[] = [];
        const inaccessibleFiles: InaccessibleDriveFileItem[] = [];
        const recordedInaccessibleIds = new Set<string>();
        const pushInaccessibleFile = (item: InaccessibleDriveFileItem) => {
          if (recordedInaccessibleIds.has(item.driveFileId)) return;
          recordedInaccessibleIds.add(item.driveFileId);
          inaccessibleFiles.push(item);
        };
        const repairedMemberUids = new Set<string>();
        const replacedFolderIds = new Set<string>();
        const repairedCrmByOwner = new Map<string, boolean>();
        const repairedCollectionMap = new Map<
          string,
          { colFolderId: string; snapshotsFolderId: string; journalFolderId: string; repairedAny: boolean }
        >();
        const collectionPrecheckFailures = new Map<
          string,
          { ownerUid: string; collection: string; error: string }
        >();

        const handleWorkspaceLevelFailure = async (err: unknown): Promise<Stage2DriveSyncResult> => {
          const classified = classifyStage2DriveError(err);
          const safeMsg = classified.message;
          const code = classified.isAuth
            ? 'DRIVE_RECONNECT_REQUIRED'
            : err instanceof DriveFolderRepairError || err instanceof DriveIdentityError
              ? err.code
              : 'DRIVE_FOLDER_REPAIR_REQUIRED';
          if (classified.isAuth) {
            await options.repository
              .markConnectionStatus(workspaceId, 'needs_reconnect', { lastError: safeMsg.slice(0, 500) })
              .catch(() => undefined);
          }
          await options.executor
            .query(
              `UPDATE sync_workspace_state
               SET drive_sync_status = $2,
                   archival_status = $3,
                   drive_last_error = $4,
                   updated_at = NOW()
               WHERE workspace_id = $1`,
              [
                workspaceId,
                classified.isAuth ? 'needs_reconnect' : 'failed',
                classified.isAuth ? 'auth_expired' : 'error',
                safeMsg.slice(0, 500),
              ]
            )
            .catch(() => undefined);
          return {
            synced: false,
            workspaceId,
            syncedOpsCount: 0,
            collectionsUpdated: [],
            filesUploaded: [],
            failedCollections: [],
            lastSyncedSeqNo: 0,
            verifiedAt: null,
            reconnectRequired: classified.isAuth,
            errorCode: code,
            errorMessage: safeMsg,
            repairedFolders,
            inaccessibleFiles,
          };
        };

        // 0a. Fail-closed workspace root verification (never silently create a second Veylo CRM root!),
        // with automatic child recovery when only workspaceRootFolderId or membersFolderId is 404/trashed.
        let activeConn = conn;
        try {
          if (!activeConn.rootFolderId) {
            logDriveProtectionEvent('[stage2-drive-folder-missing]', {
              workspaceId,
              resourceType: 'canonical_folder',
              operation: 'syncWorkspaceNow.verifyRoot',
              result: 'missing',
              reason: 'root_folder_id_unbound',
              recoveryStatus: 'manual_repair_required',
            });
            throw new DriveFolderRepairError(
              'DRIVE_FOLDER_REPAIR_REQUIRED',
              'Workspace Veylo CRM root folder ID is not bound in PostgreSQL.'
            );
          }
          const rootMeta = await driveGetMeta(accessToken, activeConn.rootFolderId);
          if (!rootMeta || rootMeta.trashed || rootMeta.mimeType !== DRIVE_FOLDER_MIME) {
            logDriveProtectionEvent('[stage2-drive-folder-missing]', {
              workspaceId,
              resourceType: 'canonical_folder',
              resourceId: activeConn.rootFolderId,
              operation: 'syncWorkspaceNow.verifyRoot',
              result: !rootMeta ? 'missing_404' : 'trashed_or_invalid',
              reason: 'canonical_root_missing_or_trashed',
              recoveryStatus: 'manual_repair_required',
            });
            throw new DriveFolderRepairError(
              'DRIVE_FOLDER_REPAIR_REQUIRED',
              `Workspace canonical root folder (${activeConn.rootFolderId}) is missing, trashed, or no longer a folder.`,
              { folderId: activeConn.rootFolderId }
            );
          }
          const isFlatRootLayout = !activeConn.workspaceRootFolderId || activeConn.workspaceRootFolderId === activeConn.rootFolderId;
          if (
            isFlatRootLayout &&
            rootMeta.appProperties?.veyloWorkspaceId &&
            rootMeta.appProperties.veyloWorkspaceId !== workspaceId
          ) {
            throw new DriveFolderRepairError(
              'DRIVE_FOLDER_REPAIR_REQUIRED',
              `Workspace canonical root folder (${activeConn.rootFolderId}) belongs to a different workspace (${rootMeta.appProperties.veyloWorkspaceId}).`,
              { folderId: activeConn.rootFolderId }
            );
          }
          let workspaceContainerReplaced = false;
          let nextWorkspaceRootFolderId = activeConn.workspaceRootFolderId;
          let nextMembersFolderId = activeConn.membersFolderId;
          let connChanged = false;

          if (activeConn.workspaceRootFolderId && activeConn.workspaceRootFolderId !== activeConn.rootFolderId) {
            const wsMeta = await driveGetMeta(accessToken, activeConn.workspaceRootFolderId);
            const wsInvalid =
              !wsMeta ||
              wsMeta.trashed ||
              wsMeta.mimeType !== DRIVE_FOLDER_MIME ||
              (Array.isArray(wsMeta.parents) &&
                wsMeta.parents.length > 0 &&
                !wsMeta.parents.includes(activeConn.rootFolderId));
            if (wsInvalid) {
              logDriveProtectionEvent('[stage2-drive-folder-missing]', {
                workspaceId,
                resourceType: 'workspace_folder',
                resourceId: activeConn.workspaceRootFolderId,
                operation: 'syncWorkspaceNow.verifyWorkspaceContainer',
                result: !wsMeta ? 'missing_404' : wsMeta.trashed ? 'trashed' : 'parent_mismatch',
                reason: 'workspace_container_missing_or_trashed',
                recoveryStatus: 'repairing',
              });
              const repairedWs = await ensureCanonicalSubfolder({
                accessToken,
                storedFolderId: activeConn.workspaceRootFolderId,
                name: `Workspace_${workspaceId}`,
                parentId: activeConn.rootFolderId,
                appProps: {
                  veyloWorkspaceId: workspaceId,
                  veyloNodeKey: `workspace:${workspaceId}:root`,
                },
                nodeLabel: `workspace:${workspaceId}:root`,
                allowMissingOrTrashedRepair: true,
                checkDuplicateNameUnderParent: true,
              });
              nextWorkspaceRootFolderId = repairedWs.id;
              workspaceContainerReplaced = repairedWs.repairedFromMissingOrTrashed;
              connChanged = connChanged || repairedWs.id !== activeConn.workspaceRootFolderId;
              if (repairedWs.repairedFromMissingOrTrashed) {
                if (repairedWs.previousFolderId) replacedFolderIds.add(repairedWs.previousFolderId);
                repairedFolders.push({
                  scope: 'workspace_root',
                  folderName: `Workspace_${workspaceId}`,
                  previousFolderId: repairedWs.previousFolderId,
                  newFolderId: repairedWs.id,
                  parentFolderId: activeConn.rootFolderId,
                  action: repairedWs.recovered ? 'recovered_by_app_properties' : 'recreated',
                });
                logDriveProtectionEvent('[stage2-drive-folder-repaired]', {
                  workspaceId,
                  resourceType: 'workspace_folder',
                  previousFolderId: repairedWs.previousFolderId,
                  newFolderId: repairedWs.id,
                  operation: 'syncWorkspaceNow.repairWorkspaceContainer',
                  result: repairedWs.recovered ? 'recovered_by_app_properties' : 'recreated',
                  reason: 'canonical_workspace_container_restored',
                  recoveryStatus: 'repaired',
                });
              }
            }
          }

          if (nextMembersFolderId && nextMembersFolderId !== activeConn.rootFolderId) {
            const expectedMembersParent = nextWorkspaceRootFolderId || activeConn.rootFolderId;
            const memMeta = await driveGetMeta(accessToken, nextMembersFolderId);
            const memInvalid =
              !memMeta ||
              memMeta.trashed ||
              memMeta.mimeType !== DRIVE_FOLDER_MIME ||
              (Array.isArray(memMeta.parents) &&
                memMeta.parents.length > 0 &&
                !memMeta.parents.includes(expectedMembersParent));
            if (memInvalid || workspaceContainerReplaced) {
              logDriveProtectionEvent('[stage2-drive-folder-missing]', {
                workspaceId,
                resourceType: 'member_folder',
                resourceId: nextMembersFolderId,
                operation: 'syncWorkspaceNow.verifyMembersContainer',
                result: !memMeta ? 'missing_404' : memMeta.trashed ? 'trashed' : 'parent_replaced',
                reason: 'members_container_missing_or_trashed',
                recoveryStatus: 'repairing',
              });
              const repairedMem = await ensureCanonicalSubfolder({
                accessToken,
                storedFolderId: nextMembersFolderId,
                name: 'Members',
                parentId: expectedMembersParent,
                appProps: {
                  veyloWorkspaceId: workspaceId,
                  veyloNodeKey: `workspace:${workspaceId}:members`,
                },
                nodeLabel: `workspace:${workspaceId}:members`,
                allowMissingOrTrashedRepair: true,
                parentWasReplaced: workspaceContainerReplaced,
                checkDuplicateNameUnderParent: true,
              });
              connChanged = connChanged || repairedMem.id !== nextMembersFolderId;
              nextMembersFolderId = repairedMem.id;
              if (repairedMem.repairedFromMissingOrTrashed) {
                if (repairedMem.previousFolderId) replacedFolderIds.add(repairedMem.previousFolderId);
                repairedFolders.push({
                  scope: 'members',
                  folderName: 'Members',
                  previousFolderId: repairedMem.previousFolderId,
                  newFolderId: repairedMem.id,
                  parentFolderId: expectedMembersParent,
                  action: repairedMem.recovered ? 'recovered_by_app_properties' : 'recreated',
                });
                logDriveProtectionEvent('[stage2-drive-folder-repaired]', {
                  workspaceId,
                  resourceType: 'member_folder',
                  previousFolderId: repairedMem.previousFolderId,
                  newFolderId: repairedMem.id,
                  operation: 'syncWorkspaceNow.repairMembersContainer',
                  result: repairedMem.recovered ? 'recovered_by_app_properties' : 'recreated',
                  reason: 'canonical_members_container_restored',
                  recoveryStatus: 'repaired',
                });
              }
            }
          }

          if (connChanged) {
            activeConn = await options.repository.upsertConnection({
              workspaceId,
              rootFolderId: activeConn.rootFolderId,
              workspaceRootFolderId: nextWorkspaceRootFolderId,
              membersFolderId: nextMembersFolderId,
              connectionStatus: activeConn.connectionStatus,
              googleAccountId: activeConn.googleAccountId,
              encryptedRefreshTokenReference: activeConn.encryptedRefreshTokenReference,
              connectedByUserId: activeConn.connectedByUserId,
              lastError: activeConn.lastError,
              connectedAt: activeConn.connectedAt,
              verifiedAt: new Date(nowMs()),
            });
            if (options.identityRegistry) {
              await options.identityRegistry.recordWorkspaceDriveIdentity({
                workspaceId,
                rootFolderId: activeConn.rootFolderId!,
                workspaceFolderId: activeConn.workspaceRootFolderId || activeConn.rootFolderId!,
                membersFolderId: activeConn.membersFolderId || activeConn.rootFolderId!,
                allowReplace: true,
              });
            }
          }
        } catch (rootErr) {
          if (
            rootErr instanceof DriveFolderRepairError ||
            rootErr instanceof DriveIdentityError ||
            rootErr instanceof Stage2DriveAuthError ||
            (rootErr instanceof Stage2DriveHttpError &&
              (rootErr.kind === 'permission_denied' || rootErr.kind === 'auth_expired')) ||
            (rootErr && typeof rootErr === 'object' && 'status' in rootErr && [401, 403, 404, 409, 422].includes(Number((rootErr as any).status)))
          ) {
            return handleWorkspaceLevelFailure(rootErr);
          }
          // Transient network/rate-limit error (e.g. 429/503): fall through to let collection loop record retryable failure
        }

        const safeFolderSeg = (v: string) =>
          String(v || '')
            .trim()
            .replace(/[^a-zA-Z0-9._-]/g, '_')
            .slice(0, 128);

        const ensureMemberRootAndCrmPath = async (
          member: WorkspaceMemberDriveFolderRecord
        ): Promise<{ member: WorkspaceMemberDriveFolderRecord; crmReplaced: boolean }> => {
          if (repairedMemberUids.has(member.userId)) {
            return {
              member: memberByUid.get(member.userId) ?? member,
              crmReplaced: Boolean(repairedCrmByOwner.get(member.userId)),
            };
          }

          if (options.identityRegistry) {
            await options.identityRegistry.assertPostgresMatchesFirestore({
              workspaceId,
              firebaseUid: member.userId,
              pgUserDriveFolderId: member.memberRootFolderId,
            });
          }

          const expectedMemberParent = activeConn.membersFolderId || activeConn.rootFolderId!;
          const rolePrefix = member.memberRole === 'company_admin' ? 'Admin' : 'Staff';
          const memberDisplayName = `${rolePrefix}_${safeFolderSeg(member.userId)}`;

          const memberRootRes = await ensureCanonicalSubfolder({
            accessToken,
            storedFolderId: member.memberRootFolderId,
            name: memberDisplayName,
            parentId: expectedMemberParent,
            appProps: {
              veyloWorkspaceId: workspaceId,
              veyloUserId: member.userId,
              veyloNodeKey: `member:${member.userId}`,
            },
            nodeLabel: `member:${member.userId}`,
            allowMissingOrTrashedRepair: true,
            checkDuplicateNameUnderParent: true,
          });
          if (memberRootRes.repairedFromMissingOrTrashed) {
            if (memberRootRes.previousFolderId) {
              replacedFolderIds.add(memberRootRes.previousFolderId);
            }
            repairedFolders.push({
              scope: 'member',
              userId: member.userId,
              folderName: memberDisplayName,
              previousFolderId: memberRootRes.previousFolderId,
              newFolderId: memberRootRes.id,
              parentFolderId: expectedMemberParent,
              action: memberRootRes.recovered ? 'recovered_by_app_properties' : 'recreated',
            });
            logDriveProtectionEvent('[stage2-drive-folder-missing]', {
              workspaceId,
              resourceType: 'member_folder',
              resourceId: memberRootRes.previousFolderId,
              operation: 'ensureMemberRootAndCrmPath',
              result: 'missing_or_trashed',
              reason: 'member_root_folder_missing_or_trashed',
              recoveryStatus: 'repairing',
            });
            logDriveProtectionEvent('[stage2-drive-folder-repaired]', {
              workspaceId,
              resourceType: 'member_folder',
              previousFolderId: memberRootRes.previousFolderId,
              newFolderId: memberRootRes.id,
              operation: 'ensureMemberRootAndCrmPath',
              result: memberRootRes.recovered ? 'recovered_by_app_properties' : 'recreated',
              reason: 'member_root_folder_restored',
              recoveryStatus: 'repaired',
            });
          }

          const crmRes = await ensureCanonicalSubfolder({
            accessToken,
            storedFolderId: member.crmFolderId,
            name: 'CRM',
            parentId: memberRootRes.id,
            appProps: {
              veyloWorkspaceId: workspaceId,
              veyloUserId: member.userId,
              veyloNodeKey: `member:${member.userId}:crm`,
            },
            nodeLabel: `${member.userId}/CRM`,
            allowMissingOrTrashedRepair: true,
            parentWasReplaced: memberRootRes.repairedFromMissingOrTrashed,
            checkDuplicateNameUnderParent: true,
          });
          if (crmRes.repairedFromMissingOrTrashed) {
            if (crmRes.previousFolderId) {
              replacedFolderIds.add(crmRes.previousFolderId);
            }
            repairedFolders.push({
              scope: 'member_subfolder',
              userId: member.userId,
              folderName: 'CRM',
              previousFolderId: crmRes.previousFolderId,
              newFolderId: crmRes.id,
              parentFolderId: memberRootRes.id,
              action: crmRes.recovered ? 'recovered_by_app_properties' : 'recreated',
            });
          }

          let updatedMember = member;
          if (memberRootRes.id !== member.memberRootFolderId || crmRes.id !== member.crmFolderId) {
            updatedMember = await options.repository.upsertMemberFolder({
              workspaceId,
              userId: member.userId,
              membershipId: member.membershipId,
              memberRole: member.memberRole,
              memberRootFolderId: memberRootRes.id,
              crmFolderId: crmRes.id,
              importsFolderId: member.importsFolderId,
              attachmentsFolderId: member.attachmentsFolderId,
              exportsFolderId: member.exportsFolderId,
              documentsFolderId: member.documentsFolderId,
              otherCollectionsFolderId: member.otherCollectionsFolderId,
              provisionStatus: member.provisionStatus,
              accessStatus: member.accessStatus,
              lastError: member.lastError,
              verifiedAt: new Date(nowMs()),
            });
            memberByUid.set(member.userId, updatedMember);

            if (options.identityRegistry && memberRootRes.repairedFromMissingOrTrashed) {
              await options.identityRegistry.recordUserDriveIdentity({
                firebaseUid: member.userId,
                workspaceId,
                driveFolderId: updatedMember.memberRootFolderId!,
                role: member.memberRole === 'company_admin' ? 'admin' : 'staff',
                allowReplace: true,
              });
            }
          }

          repairedMemberUids.add(member.userId);
          repairedCrmByOwner.set(member.userId, crmRes.repairedFromMissingOrTrashed);
          return {
            member: updatedMember,
            crmReplaced: crmRes.repairedFromMissingOrTrashed,
          };
        };

        const ensureCollectionHierarchy = async (paramsCol: {
          member: WorkspaceMemberDriveFolderRecord;
          module: string;
          existingCol: WorkspaceDriveCollectionSyncRecord | null;
        }): Promise<{
          colFolderId: string;
          snapshotsFolderId: string;
          journalFolderId: string;
          repairedAny: boolean;
        }> => {
          const cacheKey = `${paramsCol.member.userId}::${paramsCol.module}`;
          const cached = repairedCollectionMap.get(cacheKey);
          if (cached) return cached;

          const { member: verifiedMember, crmReplaced } = await ensureMemberRootAndCrmPath(paramsCol.member);
          const spec = getCollectionSchemaSpec(paramsCol.module);

          let collectionParentId = verifiedMember.crmFolderId!;
          let colParentReplaced = crmReplaced;
          if (spec.isOtherCollection) {
            const otherRes = await ensureCanonicalSubfolder({
              accessToken,
              storedFolderId: verifiedMember.otherCollectionsFolderId,
              name: 'OtherCollections',
              parentId: verifiedMember.crmFolderId!,
              appProps: {
                veyloWorkspaceId: workspaceId,
                veyloUserId: verifiedMember.userId,
                veyloNodeKey: `member:${verifiedMember.userId}:crm:OtherCollections`,
              },
              nodeLabel: `${verifiedMember.userId}/CRM/OtherCollections`,
              allowMissingOrTrashedRepair: true,
              parentWasReplaced: crmReplaced,
              checkDuplicateNameUnderParent: true,
            });
            if (otherRes.repairedFromMissingOrTrashed) {
              if (otherRes.previousFolderId) {
                replacedFolderIds.add(otherRes.previousFolderId);
              }
              repairedFolders.push({
                scope: 'collection',
                userId: verifiedMember.userId,
                folderName: 'OtherCollections',
                previousFolderId: otherRes.previousFolderId,
                newFolderId: otherRes.id,
                parentFolderId: verifiedMember.crmFolderId!,
                action: otherRes.recovered ? 'recovered_by_app_properties' : 'recreated',
              });
            }
            if (otherRes.id !== verifiedMember.otherCollectionsFolderId) {
              await options.repository.setMemberOtherCollectionsFolderId(
                workspaceId,
                verifiedMember.userId,
                otherRes.id
              );
              verifiedMember.otherCollectionsFolderId = otherRes.id;
            }
            collectionParentId = otherRes.id;
            colParentReplaced = colParentReplaced || otherRes.repairedFromMissingOrTrashed;
          }

          const colRes = await ensureCanonicalSubfolder({
            accessToken,
            storedFolderId: paramsCol.existingCol?.collectionFolderId,
            name: spec.folderName,
            parentId: collectionParentId,
            appProps: {
              veyloWorkspaceId: workspaceId,
              veyloUserId: verifiedMember.userId,
              veyloNodeKey: `member:${verifiedMember.userId}:crm:${paramsCol.module}`,
            },
            nodeLabel: `${verifiedMember.userId}/CRM/${spec.folderName}`,
            allowMissingOrTrashedRepair: true,
            parentWasReplaced: colParentReplaced,
            checkDuplicateNameUnderParent: true,
          });
          if (colRes.repairedFromMissingOrTrashed) {
            if (colRes.previousFolderId) {
              replacedFolderIds.add(colRes.previousFolderId);
            }
            repairedFolders.push({
              scope: 'collection',
              userId: verifiedMember.userId,
              collection: paramsCol.module,
              folderName: spec.folderName,
              previousFolderId: colRes.previousFolderId,
              newFolderId: colRes.id,
              parentFolderId: collectionParentId,
              action: colRes.recovered ? 'recovered_by_app_properties' : 'recreated',
            });
          }

          const snapRes = await ensureCanonicalSubfolder({
            accessToken,
            storedFolderId: paramsCol.existingCol?.snapshotsFolderId,
            name: 'snapshots',
            parentId: colRes.id,
            appProps: {
              veyloWorkspaceId: workspaceId,
              veyloUserId: verifiedMember.userId,
              veyloNodeKey: `member:${verifiedMember.userId}:crm:${paramsCol.module}:snapshots`,
            },
            nodeLabel: `${verifiedMember.userId}/CRM/${spec.folderName}/snapshots`,
            allowMissingOrTrashedRepair: true,
            parentWasReplaced: colRes.repairedFromMissingOrTrashed,
            checkDuplicateNameUnderParent: true,
          });
          if (snapRes.repairedFromMissingOrTrashed) {
            if (snapRes.previousFolderId) {
              replacedFolderIds.add(snapRes.previousFolderId);
            }
            repairedFolders.push({
              scope: 'collection_subfolder',
              userId: verifiedMember.userId,
              collection: paramsCol.module,
              folderName: `${spec.folderName}/snapshots`,
              previousFolderId: snapRes.previousFolderId,
              newFolderId: snapRes.id,
              parentFolderId: colRes.id,
              action: snapRes.recovered ? 'recovered_by_app_properties' : 'recreated',
            });
          }

          const journalRes = await ensureCanonicalSubfolder({
            accessToken,
            storedFolderId: paramsCol.existingCol?.journalFolderId,
            name: 'journal',
            parentId: colRes.id,
            appProps: {
              veyloWorkspaceId: workspaceId,
              veyloUserId: verifiedMember.userId,
              veyloNodeKey: `member:${verifiedMember.userId}:crm:${paramsCol.module}:journal`,
            },
            nodeLabel: `${verifiedMember.userId}/CRM/${spec.folderName}/journal`,
            allowMissingOrTrashedRepair: true,
            parentWasReplaced: colRes.repairedFromMissingOrTrashed,
            checkDuplicateNameUnderParent: true,
          });
          if (journalRes.repairedFromMissingOrTrashed) {
            if (journalRes.previousFolderId) {
              replacedFolderIds.add(journalRes.previousFolderId);
            }
            repairedFolders.push({
              scope: 'collection_subfolder',
              userId: verifiedMember.userId,
              collection: paramsCol.module,
              folderName: `${spec.folderName}/journal`,
              previousFolderId: journalRes.previousFolderId,
              newFolderId: journalRes.id,
              parentFolderId: colRes.id,
              action: journalRes.recovered ? 'recovered_by_app_properties' : 'recreated',
            });
          }

          if (
            paramsCol.existingCol &&
            (colRes.id !== paramsCol.existingCol.collectionFolderId ||
              snapRes.id !== paramsCol.existingCol.snapshotsFolderId ||
              journalRes.id !== paramsCol.existingCol.journalFolderId)
          ) {
            await options.repository.updateCollectionSyncFolderIds({
              workspaceId,
              ownerUid: verifiedMember.userId,
              collectionName: paramsCol.module,
              collectionFolderId: colRes.id,
              snapshotsFolderId: snapRes.id,
              journalFolderId: journalRes.id,
            });
          }

          const out = {
            colFolderId: colRes.id,
            snapshotsFolderId: snapRes.id,
            journalFolderId: journalRes.id,
            repairedAny:
              colRes.repairedFromMissingOrTrashed ||
              snapRes.repairedFromMissingOrTrashed ||
              journalRes.repairedFromMissingOrTrashed ||
              crmReplaced,
          };
          repairedCollectionMap.set(cacheKey, out);
          return out;
        };

        // Collect baseline groups during manual force sync (when pending ops = 0 OR existing synced collections need folder/file verification)
        const baselineGroups = new Map<
          string,
          { ownerUid: string; module: string; baselineWatermarkSeq: number }
        >();
        if (params.force) {
          // In force sync, ensure active member root & CRM folders are verified/repaired even if workspace currently has zero sync_records
          for (const m of memberFolders) {
            if (m.accessStatus !== 'active' || m.provisionStatus !== 'completed') continue;
            if (params.restrictToOwnerUid && m.userId !== params.restrictToOwnerUid) continue;
            try {
              await ensureMemberRootAndCrmPath(m);
            } catch (memErr) {
              if (memErr instanceof Stage2DriveAuthError || memErr instanceof DriveIdentityError) {
                return handleWorkspaceLevelFailure(memErr);
              }
            }
          }

          const [recAggRes, allColSyncs] = await Promise.all([
            options.executor.query<{
              owner_uid: string | null;
              module: string;
              max_seq: string | number | null;
            }>(
              `SELECT owner_uid, module, MAX(last_seq_no) AS max_seq
               FROM sync_records
               WHERE workspace_id = $1
               GROUP BY owner_uid, module`,
              [workspaceId]
            ),
            options.repository.listCollectionSyncsForWorkspace(workspaceId, params.restrictToOwnerUid),
          ]);

          const colSyncByKey = new Map<string, WorkspaceDriveCollectionSyncRecord>();
          for (const cs of allColSyncs) {
            colSyncByKey.set(`${cs.ownerUid}::${cs.collectionName}`, cs);
          }
          const recAggByKey = new Map<string, { ownerUid: string; module: string; maxSeq: number }>();
          for (const row of recAggRes.rows) {
            const mod = String(row.module || 'other');
            const rawOwner = row.owner_uid ? String(row.owner_uid).trim() : '';
            const resolvedOwnerUid =
              rawOwner || (WORKSPACE_SINGLETON_MODULES.has(mod) ? fallbackAdminMember?.userId || '' : '');
            if (!resolvedOwnerUid) continue;
            if (params.restrictToOwnerUid && resolvedOwnerUid !== params.restrictToOwnerUid) continue;
            recAggByKey.set(`${resolvedOwnerUid}::${mod}`, {
              ownerUid: resolvedOwnerUid,
              module: mod,
              maxSeq: Number(row.max_seq || 0),
            });
          }

          // Union of sync_records collections + already-tracked collection_sync rows (so empty/all-deleted collections also verify/repair!)
          const allCandidateKeys = new Set<string>([
            ...recAggByKey.keys(),
            ...colSyncByKey.keys(),
          ]);

          // Pre-identify modules with pending ops so we don't duplicate baseline work when pending ops already exist
          const pendingKeySet = new Set<string>();
          for (const pr of pendingRes.rows) {
            const mod = String(pr.module || 'other');
            const actUid = String(pr.actor_uid || '').trim();
            if (actUid) pendingKeySet.add(`${actUid}::${mod}`);
          }

          for (const candKey of allCandidateKeys) {
            const recInfo = recAggByKey.get(candKey);
            const existingCol = colSyncByKey.get(candKey) ?? null;
            const resolvedOwnerUid = recInfo?.ownerUid ?? existingCol!.ownerUid;
            const mod = recInfo?.module ?? existingCol!.collectionName;
            const targetMember = memberByUid.get(resolvedOwnerUid);
            if (!targetMember?.crmFolderId) continue;
            const maxSeq = recInfo?.maxSeq ?? existingCol?.lastSyncedSeq ?? 0;

            let needsBaseline =
              !existingCol ||
              existingCol.syncStatus !== 'synced' ||
              !existingCol.manifestFileId ||
              !existingCol.schemaFileId ||
              !existingCol.latestSnapshotFileId ||
              !existingCol.journalFileId ||
              maxSeq > existingCol.lastSyncedSeq;

            if (existingCol) {
              try {
                const ensuredCol = await ensureCollectionHierarchy({
                  member: targetMember,
                  module: mod,
                  existingCol,
                });
                if (ensuredCol.repairedAny) {
                  needsBaseline = true;
                }
                const fileChecks: Array<{
                  fileId: string | null;
                  filename: string;
                  expectedParentId: string;
                }> = [
                  { fileId: existingCol.manifestFileId, filename: 'manifest.json', expectedParentId: ensuredCol.colFolderId },
                  { fileId: existingCol.schemaFileId, filename: 'schema.json', expectedParentId: ensuredCol.colFolderId },
                  {
                    fileId: existingCol.latestSnapshotFileId,
                    filename: existingCol.latestSnapshotFilename || `${mod}.parquet`,
                    expectedParentId: ensuredCol.snapshotsFolderId,
                  },
                  { fileId: existingCol.journalFileId, filename: 'changes.jsonl', expectedParentId: ensuredCol.journalFolderId },
                ];
                for (const fc of fileChecks) {
                  if (!fc.fileId) {
                    needsBaseline = true;
                    continue;
                  }
                  const meta = await driveGetMeta(accessToken, fc.fileId);
                  if (
                    !meta ||
                    meta.trashed ||
                    (Array.isArray(meta.parents) &&
                      meta.parents.length > 0 &&
                      !meta.parents.includes(fc.expectedParentId))
                  ) {
                    needsBaseline = true;
                    logDriveProtectionEvent('[stage2-drive-file-missing]', {
                      workspaceId,
                      resourceType: classifyDriveResourceType({ filename: fc.filename }),
                      resourceId: fc.fileId,
                      operation: 'syncWorkspaceNow.verifyFiles',
                      result: !meta ? 'missing_404' : meta.trashed ? 'trashed' : 'parent_replaced',
                      reason: `${mod}/${fc.filename} missing or inaccessible`,
                      recoveryStatus: 'scheduled_rebuild_from_pg',
                    });
                    logDriveProtectionEvent('[stage2-drive-recovery]', {
                      workspaceId,
                      resourceType: classifyDriveResourceType({ filename: fc.filename }),
                      resourceId: fc.fileId,
                      operation: 'syncWorkspaceNow.scheduleBaselineRebuild',
                      result: 'triggered',
                      reason: `Rebuilding ${mod}/${fc.filename} from verified PostgreSQL records`,
                      recoveryStatus: 'rebuilding',
                    });
                    pushInaccessibleFile({
                      driveFileId: fc.fileId,
                      filename: fc.filename,
                      collection: mod,
                      subfolderKind: 'crm',
                      ownerUid: resolvedOwnerUid,
                      reason: !meta
                        ? 'Google Drive file not found (404)'
                        : meta.trashed
                          ? 'Google Drive file is trashed'
                          : 'Previous parent folder was deleted/replaced',
                    });
                  }
                }
              } catch (colCheckErr) {
                if (colCheckErr instanceof Stage2DriveAuthError) {
                  return handleWorkspaceLevelFailure(colCheckErr);
                }
                if (colCheckErr instanceof DriveIdentityError) {
                  return handleWorkspaceLevelFailure(colCheckErr);
                }
                const classified = classifyStage2DriveError(colCheckErr);
                collectionPrecheckFailures.set(candKey, {
                  ownerUid: resolvedOwnerUid,
                  collection: mod,
                  error: classified.message,
                });
                needsBaseline = false;
              }
            }

            if (needsBaseline && (pendingRes.rows.length === 0 || !pendingKeySet.has(candKey))) {
              baselineGroups.set(candKey, {
                ownerUid: resolvedOwnerUid,
                module: mod,
                baselineWatermarkSeq: maxSeq,
              });
            }
          }
        }

        // If no pending ops AND no unverified/repaired baseline collections, return current honest status
        if (pendingRes.rows.length === 0 && baselineGroups.size === 0) {
          const st = await getStatusInternal(workspaceId);
          const preFailures = Array.from(collectionPrecheckFailures.values());
          return {
            synced: preFailures.length === 0 && st.failedOpsCount === 0 && st.pendingOpsCount === 0,
            workspaceId,
            syncedOpsCount: 0,
            collectionsUpdated: [],
            filesUploaded: [],
            failedCollections: preFailures,
            lastSyncedSeqNo: st.lastSyncedSeqNo,
            verifiedAt: st.lastVerifiedDriveSaveAt,
            repairedFolders,
            inaccessibleFiles,
            ...(preFailures[0] ? { errorMessage: preFailures[0].error } : {}),
          };
        }

        // Load canonical server-side ownership from sync_records (NEVER trust payload ownerId/ownerUid)
        const canonicalOwnerRes = await options.executor.query<{
          module: string;
          record_id: string;
          owner_uid: string | null;
        }>(
          `SELECT module, record_id, owner_uid FROM sync_records
           WHERE workspace_id = $1`,
          [workspaceId]
        );
        const canonicalOwnerMap = new Map<string, string>();
        for (const rec of canonicalOwnerRes.rows) {
          const uid = rec.owner_uid ? String(rec.owner_uid).trim() : '';
          if (uid) {
            canonicalOwnerMap.set(`${String(rec.module)}::${String(rec.record_id)}`, uid);
          }
        }

        // Group pending operations by (canonical ownerUid, module)
        interface PendingOpRow {
          operationId: string;
          seqNo: number;
          actorUid: string;
          module: string;
          recordId: string;
          opType: string;
          baseRevision: number;
          resultingRevision: number;
          payload: Record<string, unknown>;
          changedFields: string[];
          clientCreatedAt: string;
          serverReceivedAt: string;
          schemaVersion: number;
        }
        const groups = new Map<
          string,
          { ownerUid: string; module: string; ops: PendingOpRow[]; baselineWatermarkSeq?: number }
        >();
        for (const [k, bg] of baselineGroups.entries()) {
          groups.set(k, {
            ownerUid: bg.ownerUid,
            module: bg.module,
            ops: [],
            baselineWatermarkSeq: bg.baselineWatermarkSeq,
          });
        }
        const unprovisionedByOwner = new Map<string, { ownerUid: string; module: string; opIds: string[] }>();

        for (const r of pendingRes.rows) {
          let payloadObj: Record<string, unknown> = {};
          if (r.payload_json && typeof r.payload_json === 'object') {
            payloadObj = r.payload_json as Record<string, unknown>;
          } else if (typeof r.payload_json === 'string') {
            try {
              payloadObj = JSON.parse(r.payload_json) as Record<string, unknown>;
            } catch {
              payloadObj = {};
            }
          }
          const actorUid = String(r.actor_uid || '').trim();
          const mod = String(r.module || 'other');
          const recId = String(r.record_id);
          const canonicalOwner = canonicalOwnerMap.get(`${mod}::${recId}`) || '';

          // Strict trusted ownership: canonical sync_records.owner_uid -> authenticated actor_uid.
          // Workspace singleton configs with no owner go to Admin; Staff/unprovisioned records NEVER fall back to Admin.
          const resolvedOwnerUid =
            canonicalOwner ||
            actorUid ||
            (WORKSPACE_SINGLETON_MODULES.has(mod) ? fallbackAdminMember?.userId || '' : '');

          if (!resolvedOwnerUid) {
            continue;
          }
          if (params.restrictToOwnerUid && resolvedOwnerUid !== params.restrictToOwnerUid) {
            continue;
          }

          const targetMember = memberByUid.get(resolvedOwnerUid);
          if (!targetMember?.crmFolderId) {
            // NEVER silently route an unprovisioned member's records into Admin's private folder!
            const uKey = `${resolvedOwnerUid}::${mod}`;
            let uEntry = unprovisionedByOwner.get(uKey);
            if (!uEntry) {
              uEntry = { ownerUid: resolvedOwnerUid, module: mod, opIds: [] };
              unprovisionedByOwner.set(uKey, uEntry);
            }
            uEntry.opIds.push(String(r.operation_id));
            continue;
          }

          const key = `${targetMember.userId}::${mod}`;
          let g = groups.get(key);
          if (!g) {
            g = { ownerUid: targetMember.userId, module: mod, ops: [] };
            groups.set(key, g);
          }
          let changedFields: string[] = [];
          if (Array.isArray(r.changed_fields_json)) {
            changedFields = r.changed_fields_json.map(String);
          } else if (typeof r.changed_fields_json === 'string') {
            try {
              const parsed = JSON.parse(r.changed_fields_json);
              if (Array.isArray(parsed)) changedFields = parsed.map(String);
            } catch {
              changedFields = [];
            }
          }
          g.ops.push({
            operationId: String(r.operation_id),
            seqNo: Number(r.seq_no),
            actorUid,
            module: mod,
            recordId: recId,
            opType: String(r.op_type),
            baseRevision: Number(r.base_revision || 0),
            resultingRevision: Number(r.resulting_revision || 1),
            payload: payloadObj,
            changedFields,
            clientCreatedAt:
              r.client_created_at instanceof Date
                ? r.client_created_at.toISOString()
                : String(r.client_created_at || nowIso),
            serverReceivedAt:
              r.server_received_at instanceof Date
                ? r.server_received_at.toISOString()
                : String(r.server_received_at || nowIso),
            schemaVersion: Number(r.schema_version || 2),
          });
        }

        const failedCollections: Stage2DriveSyncResult['failedCollections'] = [];
        for (const u of unprovisionedByOwner.values()) {
          const msg = `Member folder for ${u.ownerUid} is not provisioned yet. Changes remain safely saved in PostgreSQL and will NOT be routed into another member's folder.`;
          await markOperationsStatus({
            workspaceId,
            opIds: u.opIds,
            status: 'pending',
            errorMessage: msg,
            nextRetryAt: new Date(nowMs() + 5 * 60_000),
          }).catch(() => undefined);
          failedCollections.push({
            ownerUid: u.ownerUid,
            collection: u.module,
            error: msg,
          });
        }

        if (groups.size === 0) {
          const st = await getStatusInternal(workspaceId);
          if (unprovisionedByOwner.size === 0) {
            return {
              synced: true,
              workspaceId,
              syncedOpsCount: 0,
              collectionsUpdated: [],
              filesUploaded: [],
              failedCollections: [],
              lastSyncedSeqNo: st.lastSyncedSeqNo,
              verifiedAt: st.lastVerifiedDriveSaveAt,
            };
          }
          return {
            synced: false,
            workspaceId,
            syncedOpsCount: 0,
            collectionsUpdated: [],
            filesUploaded: [],
            failedCollections,
            lastSyncedSeqNo: st.lastSyncedSeqNo,
            verifiedAt: st.lastVerifiedDriveSaveAt,
            errorCode: 'MEMBER_FOLDER_NOT_PROVISIONED',
            errorMessage:
              failedCollections[0]?.error ||
              'No authorized member CRM folder is ready for the pending operations.',
          };
        }

        await options.executor.query(
          `UPDATE sync_workspace_state
           SET drive_sync_status = 'syncing',
               updated_at = NOW()
           WHERE workspace_id = $1`,
          [workspaceId]
        );

        let syncedOpsCount = 0;
        const collectionsUpdated: string[] = [];
        const filesUploaded: Stage2DriveSyncResult['filesUploaded'] = [];
        let reconnectRequired = false;
        let topLevelErrorCode: string | undefined;

        for (const group of groups.values()) {
          const member = memberByUid.get(group.ownerUid)!;
          const spec = getCollectionSchemaSpec(group.module);
          const isBaselineGroup = group.ops.length === 0 && group.baselineWatermarkSeq !== undefined;
          let claimedOps: PendingOpRow[] = [];
          let opIds: string[] = [];
          let groupWatermarkSeq = group.baselineWatermarkSeq ?? 0;

          if (!isBaselineGroup) {
            const candidateOpIds = group.ops.map((o) => o.operationId);

            // Atomically claim lease so two concurrent workers cannot process the same operation
            const claimedOpIds = await claimOperationsForSync({
              workspaceId,
              opIds: candidateOpIds,
              force: params.force,
            });
            if (claimedOpIds.length === 0) {
              continue;
            }
            const claimedSet = new Set(claimedOpIds);
            claimedOps = group.ops.filter((o) => claimedSet.has(o.operationId));
            opIds = claimedOps.map((o) => o.operationId);
            groupWatermarkSeq = claimedOps.reduce((m, o) => Math.max(m, o.seqNo), 0);
          }

          const existingCol = await options.repository.getCollectionSync(
            workspaceId,
            group.ownerUid,
            group.module
          );

          // Only skip ops when every single op is VERIFIED present in Drive's journal (never blind seq skip)
          if (
            !isBaselineGroup &&
            existingCol &&
            groupWatermarkSeq <= existingCol.lastSyncedSeq &&
            existingCol.journalFileId
          ) {
            try {
              const priorJournalBuf = await driveDownloadBytes(accessToken, existingCol.journalFileId);
              if (priorJournalBuf) {
                const priorEntries = parseJsonlEntries(priorJournalBuf.toString('utf8'), `${spec.folderName}/journal/changes.jsonl`);
                const journalOpIds = new Set(
                  priorEntries
                    .map((e) => (typeof e.operationId === 'string' ? e.operationId : ''))
                    .filter(Boolean)
                );
                if (opIds.every((id) => journalOpIds.has(id))) {
                  await markOperationsStatus({ workspaceId, opIds, status: 'synced' });
                  syncedOpsCount += opIds.length;
                  continue;
                }
              }
            } catch {
              // Fall through to full verified sync if journal check cannot prove presence
            }
          }

          try {
            // 0 & 1. Verify/repair canonical member -> CRM -> (OtherCollections) -> Collection -> snapshots & journal
            const ensured = await ensureCollectionHierarchy({
              member,
              module: group.module,
              existingCol,
            });
            const colFolderId = ensured.colFolderId;
            const snapshotsFolderId = ensured.snapshotsFolderId;
            const journalFolderId = ensured.journalFolderId;
            // Refresh member reference in case memberRoot / crm / otherCollections IDs were updated
            const refreshedMember = memberByUid.get(group.ownerUid) ?? member;
            const memberRootFolderIdForReg = refreshedMember.memberRootFolderId;

            // 2. Read current PostgreSQL records strictly owned by this member (no cross-member sweep)
            const isAdminSingletonOwner =
              WORKSPACE_SINGLETON_MODULES.has(group.module) &&
              Boolean(fallbackAdminMember && group.ownerUid === fallbackAdminMember.userId);
            const recRes = await options.executor.query<Record<string, unknown>>(
              isAdminSingletonOwner
                ? `SELECT * FROM sync_records
                   WHERE workspace_id = $1 AND module = $2
                     AND (owner_uid = $3 OR owner_uid IS NULL OR owner_uid = '')
                   ORDER BY last_seq_no ASC`
                : `SELECT * FROM sync_records
                   WHERE workspace_id = $1 AND module = $2
                     AND owner_uid = $3
                   ORDER BY last_seq_no ASC`,
              [workspaceId, group.module, group.ownerUid]
            );
            const activeOwnedRows = recRes.rows;

            const parquetRows: ParquetRow[] = activeOwnedRows.map((r) => {
              let dataObj: Record<string, unknown> = {};
              if (r.data_json && typeof r.data_json === 'object') {
                dataObj = r.data_json as Record<string, unknown>;
              } else if (typeof r.data_json === 'string') {
                try {
                  dataObj = JSON.parse(r.data_json) as Record<string, unknown>;
                } catch {
                  dataObj = {};
                }
              }
              return recordToParquetRow({
                workspaceId,
                module: group.module,
                recordId: String(r.record_id),
                ownerUid: r.owner_uid ? String(r.owner_uid) : null,
                currentRevision: Number(r.current_revision || 1),
                lastSeqNo: Number(r.last_seq_no || 0),
                isDeleted: Boolean(r.is_deleted),
                deletedAt: r.deleted_at instanceof Date
                  ? r.deleted_at.toISOString()
                  : r.deleted_at ? String(r.deleted_at) : null,
                updatedAt: r.updated_at instanceof Date
                  ? r.updated_at.toISOString()
                  : String(r.updated_at || nowIso),
                data: dataObj,
              });
            });

            const resolveExistingTargetFileId = async (
              storedFileId: string | null | undefined,
              filename: string,
              expectedParentId: string
            ): Promise<string | null> => {
              if (!storedFileId) return null;
              const meta = await driveGetMeta(accessToken, storedFileId);
              if (!meta || meta.trashed) {
                pushInaccessibleFile({
                  driveFileId: storedFileId,
                  filename,
                  collection: group.module,
                  subfolderKind: 'crm',
                  ownerUid: group.ownerUid,
                  reason: !meta ? 'Google Drive file not found (404)' : 'Google Drive file is trashed',
                });
                return null;
              }
              if (
                Array.isArray(meta.parents) &&
                meta.parents.length > 0 &&
                !meta.parents.includes(expectedParentId)
              ) {
                if (ensured.repairedAny || meta.parents.some((p) => replacedFolderIds.has(p))) {
                  pushInaccessibleFile({
                    driveFileId: storedFileId,
                    filename,
                    collection: group.module,
                    subfolderKind: 'crm',
                    ownerUid: group.ownerUid,
                    reason: 'Previous parent folder was deleted/replaced',
                  });
                  return null;
                }
              }
              return storedFileId;
            };

            const usableSchemaFileId = await resolveExistingTargetFileId(
              existingCol?.schemaFileId,
              'schema.json',
              colFolderId
            );

            // 3. Build & upload schema.json
            const schemaObj = {
              schemaVersion: spec.schemaVersion,
              collection: group.module,
              format: 'parquet',
              compressionCodec: codec,
              columns: spec.columns,
              updatedAt: nowIso,
            };
            const schemaBytes = Buffer.from(JSON.stringify(schemaObj, null, 2), 'utf8');
            const schemaSha = sha256Hex(schemaBytes);
            const schemaFileId = await driveUploadFile({
              accessToken,
              existingFileId: usableSchemaFileId,
              parentId: colFolderId,
              filename: 'schema.json',
              contentType: 'application/json',
              bytes: schemaBytes,
              appProps: {
                veyloWorkspaceId: workspaceId,
                veyloOwnerUid: group.ownerUid,
                veyloArtifact: `schema:${group.module}`,
              },
            });
            // Strict read-back SHA-256 verification for schema.json
            const readBackSchema = await driveDownloadBytes(accessToken, schemaFileId);
            if (!readBackSchema) {
              throw new Error(`Read-back verification failed: missing schema.json for ${group.module}.`);
            }
            if (sha256Hex(readBackSchema) !== schemaSha) {
              throw new Error(`Read-back SHA-256 mismatch for schema.json (${group.module}).`);
            }
            await options.repository.registerDriveFile({
              workspaceId,
              ownerUid: group.ownerUid,
              memberFolderId: memberRootFolderIdForReg,
              parentFolderId: colFolderId,
              subfolderKind: 'crm',
              driveFileId: schemaFileId,
              originalFilename: 'schema.json',
              contentType: 'application/json',
              sizeBytes: schemaBytes.byteLength,
              sha256Checksum: schemaSha,
              revision: spec.schemaVersion,
              sourceCategory: `crm_schema_${group.module}`,
              isShared: false,
            });
            filesUploaded.push({
              collection: group.module,
              path: `${spec.folderName}/schema.json`,
              driveFileId: schemaFileId,
              sha256: schemaSha,
            });

            // 4. Build, upload & READ-BACK VERIFY new versioned Parquet snapshot (never clobbers prior snapshot!)
            const nextVersion = (existingCol?.latestSnapshotVersion ?? 0) + 1;
            const partName = `${group.module}_part_${String(nextVersion).padStart(4, '0')}.parquet`;
            const pq = writeParquetTable({
              schema: spec.columns,
              rows: parquetRows,
              codec,
              keyValueMetadata: {
                veylo_workspace_id: workspaceId,
                veylo_owner_uid: group.ownerUid,
                veylo_collection: group.module,
                veylo_schema_version: String(spec.schemaVersion),
                veylo_snapshot_version: String(nextVersion),
                veylo_watermark_seq: String(groupWatermarkSeq),
              },
            });
            const snapshotFileId = await driveUploadFile({
              accessToken,
              existingFileId: null, // ALWAYS create new immutable versioned file before updating manifest!
              parentId: snapshotsFolderId,
              filename: partName,
              contentType: 'application/vnd.apache.parquet',
              bytes: pq.bytes,
              appProps: {
                veyloWorkspaceId: workspaceId,
                veyloOwnerUid: group.ownerUid,
                veyloArtifact: `snapshot:${group.module}:v${nextVersion}`,
              },
            });

            // Strict read-back integrity verification (SHA-256 + full Parquet decode + row count)
            const readBackParquet = await driveDownloadBytes(accessToken, snapshotFileId);
            if (!readBackParquet) {
              throw new Error(`Read-back verification failed: missing Parquet snapshot ${partName}.`);
            }
            const readBackSha = sha256Hex(readBackParquet);
            if (readBackSha !== pq.sha256) {
              throw new Error(`Read-back SHA-256 mismatch for Parquet snapshot ${partName}.`);
            }
            const decodedVerify = readParquetTable(readBackParquet);
            if (decodedVerify.rows.length !== parquetRows.length) {
              throw new Error(
                `Read-back Parquet row count mismatch for ${partName} (expected ${parquetRows.length}, got ${decodedVerify.rows.length}).`
              );
            }

            await options.repository.registerDriveFile({
              workspaceId,
              ownerUid: group.ownerUid,
              memberFolderId: memberRootFolderIdForReg,
              parentFolderId: snapshotsFolderId,
              subfolderKind: 'crm',
              driveFileId: snapshotFileId,
              originalFilename: partName,
              contentType: 'application/vnd.apache.parquet',
              sizeBytes: pq.sizeBytes,
              sha256Checksum: pq.sha256,
              revision: nextVersion,
              sourceCategory: `crm_parquet_${group.module}`,
              isShared: false,
            });
            filesUploaded.push({
              collection: group.module,
              path: `${spec.folderName}/snapshots/${partName}`,
              driveFileId: snapshotFileId,
              sha256: pq.sha256,
            });

            // 5. Merge & upload idempotent JSONL change journal (deduplicated by operationId; falls back to PG history when prior Drive journal is inaccessible)
            const usableJournalFileId = await resolveExistingTargetFileId(
              existingCol?.journalFileId,
              'changes.jsonl',
              journalFolderId
            );
            let existingEntries: Array<Record<string, unknown>> = [];
            if (usableJournalFileId) {
              const priorJournalBuf = await driveDownloadBytes(accessToken, usableJournalFileId);
              if (priorJournalBuf) {
                existingEntries = parseJsonlEntries(
                  priorJournalBuf.toString('utf8'),
                  `${spec.folderName}/journal/changes.jsonl`
                );
              }
            }
            if (!usableJournalFileId && existingEntries.length === 0) {
              const histOpsRes = await options.executor.query<Record<string, unknown>>(
                isAdminSingletonOwner
                  ? `SELECT o.*
                     FROM sync_operations o
                     LEFT JOIN sync_records r
                       ON r.workspace_id = o.workspace_id
                      AND r.module = o.module
                      AND r.record_id = o.record_id
                     WHERE o.workspace_id = $1
                       AND o.module = $2
                       AND (COALESCE(NULLIF(r.owner_uid, ''), o.actor_uid) = $3 OR COALESCE(NULLIF(r.owner_uid, ''), o.actor_uid, '') = '')
                     ORDER BY o.seq_no ASC`
                  : `SELECT o.*
                     FROM sync_operations o
                     LEFT JOIN sync_records r
                       ON r.workspace_id = o.workspace_id
                      AND r.module = o.module
                      AND r.record_id = o.record_id
                     WHERE o.workspace_id = $1
                       AND o.module = $2
                       AND COALESCE(NULLIF(r.owner_uid, ''), o.actor_uid) = $3
                     ORDER BY o.seq_no ASC`,
                [workspaceId, group.module, group.ownerUid]
              );
              for (const hr of histOpsRes.rows) {
                const parsedPayload = safeParseJsonObject(hr.payload_json);
                const parsedChanged = Array.isArray(hr.changed_fields_json)
                  ? hr.changed_fields_json.map(String)
                  : typeof hr.changed_fields_json === 'string'
                    ? (() => {
                        try {
                          const p = JSON.parse(hr.changed_fields_json);
                          return Array.isArray(p) ? p.map(String) : [];
                        } catch {
                          return [];
                        }
                      })()
                    : [];
                existingEntries.push({
                  operationId: String(hr.operation_id),
                  seqNo: Number(hr.seq_no),
                  opType: String(hr.op_type),
                  recordId: String(hr.record_id),
                  baseRevision: Number(hr.base_revision || 0),
                  resultingRevision: Number(hr.resulting_revision || 1),
                  actorUid: String(hr.actor_uid || group.ownerUid),
                  changedFields: parsedChanged,
                  timestamp:
                    hr.server_received_at instanceof Date
                      ? hr.server_received_at.toISOString()
                      : String(hr.server_received_at || nowIso),
                  schemaVersion: Number(hr.schema_version || 2),
                  payload: parsedPayload,
                });
              }
            }
            const byOpId = new Map<string, Record<string, unknown>>();
            for (const e of existingEntries) {
              const id = typeof e.operationId === 'string' ? e.operationId : '';
              if (id) byOpId.set(id, e);
            }
            for (const op of claimedOps) {
              byOpId.set(op.operationId, {
                operationId: op.operationId,
                seqNo: op.seqNo,
                opType: op.opType,
                recordId: op.recordId,
                baseRevision: op.baseRevision,
                resultingRevision: op.resultingRevision,
                actorUid: op.actorUid,
                changedFields: op.changedFields,
                timestamp: op.serverReceivedAt,
                schemaVersion: op.schemaVersion,
                payload: op.payload,
              });
            }
            const allMergedEntries = Array.from(byOpId.values()).sort(
              (a, b) => Number(a.seqNo || 0) - Number(b.seqNo || 0)
            );
            // Safe journal compaction: runs STRICTLY AFTER the new Parquet snapshot (`partName`)
            // was uploaded, SHA-256 verified, and row-count decoded via readParquetTable above.
            // Always retain:
            //   1) Any entry newer than the verified watermark (`seqNo > compactionWatermarkSeq`),
            //   2) Every operation claimed in this sync cycle (`claimedOpIdSet`), and
            //   3) A bounded safety tail (`compactionTailSize`, default 200) of historical entries.
            const compactionTailSize =
              typeof options.journalCompactionTailSize === 'number' &&
              Number.isFinite(options.journalCompactionTailSize) &&
              options.journalCompactionTailSize >= 0
                ? Math.floor(options.journalCompactionTailSize)
                : 200;
            const compactionWatermarkSeq = Math.max(
              groupWatermarkSeq,
              existingCol?.lastSyncedSeq ?? 0
            );
            const claimedOpIdSet = new Set(claimedOps.map((o) => o.operationId));
            let mergedEntries = allMergedEntries;
            if (allMergedEntries.length > compactionTailSize && compactionWatermarkSeq > 0) {
              const mustKeepIds = new Set<string>();
              const olderEntries: Array<Record<string, unknown>> = [];
              for (const entry of allMergedEntries) {
                const opId = typeof entry.operationId === 'string' ? entry.operationId : '';
                const entrySeq = Number(entry.seqNo || 0);
                if (
                  entrySeq > compactionWatermarkSeq ||
                  (opId && claimedOpIdSet.has(opId))
                ) {
                  if (opId) mustKeepIds.add(opId);
                } else {
                  olderEntries.push(entry);
                }
              }
              const tailToKeep =
                compactionTailSize > 0
                  ? olderEntries.slice(Math.max(0, olderEntries.length - compactionTailSize))
                  : [];
              for (const entry of tailToKeep) {
                const opId = typeof entry.operationId === 'string' ? entry.operationId : '';
                if (opId) mustKeepIds.add(opId);
              }
              mergedEntries = allMergedEntries.filter((entry) => {
                const opId = typeof entry.operationId === 'string' ? entry.operationId : '';
                return opId ? mustKeepIds.has(opId) : false;
              });
            }
            const journalText = mergedEntries.map((e) => JSON.stringify(e)).join('\n');
            const journalBytes = Buffer.from(journalText ? `${journalText}\n` : '', 'utf8');
            const journalSha = sha256Hex(journalBytes);
            const journalFileId = await driveUploadFile({
              accessToken,
              existingFileId: usableJournalFileId,
              parentId: journalFolderId,
              filename: 'changes.jsonl',
              contentType: 'application/x-ndjson',
              bytes: journalBytes,
              appProps: {
                veyloWorkspaceId: workspaceId,
                veyloOwnerUid: group.ownerUid,
                veyloArtifact: `journal:${group.module}`,
              },
            });
            // Strict read-back SHA-256 verification for changes.jsonl
            const readBackJournal = await driveDownloadBytes(accessToken, journalFileId);
            if (!readBackJournal) {
              throw new Error(`Read-back verification failed: missing changes.jsonl for ${group.module}.`);
            }
            if (sha256Hex(readBackJournal) !== journalSha) {
              throw new Error(`Read-back SHA-256 mismatch for changes.jsonl (${group.module}).`);
            }
            await options.repository.registerDriveFile({
              workspaceId,
              ownerUid: group.ownerUid,
              memberFolderId: memberRootFolderIdForReg,
              parentFolderId: journalFolderId,
              subfolderKind: 'crm',
              driveFileId: journalFileId,
              originalFilename: 'changes.jsonl',
              contentType: 'application/x-ndjson',
              sizeBytes: journalBytes.byteLength,
              sha256Checksum: journalSha,
              revision: nextVersion,
              sourceCategory: `crm_journal_${group.module}`,
              isShared: false,
            });
            filesUploaded.push({
              collection: group.module,
              path: `${spec.folderName}/journal/changes.jsonl`,
              driveFileId: journalFileId,
              sha256: journalSha,
            });

            // 6. Build, upload & READ-BACK VERIFY collection manifest.json ONLY AFTER snapshot + journal succeed
            const previousSnapshots: PreviousSnapshotRef[] = [
              ...(existingCol?.latestSnapshotFileId &&
              existingCol.latestSnapshotFilename &&
              existingCol.latestSnapshotSha256
                ? [
                    {
                      version: existingCol.latestSnapshotVersion,
                      filename: existingCol.latestSnapshotFilename,
                      driveFileId: existingCol.latestSnapshotFileId,
                      sha256Checksum: existingCol.latestSnapshotSha256,
                      watermarkSeq: existingCol.lastSyncedSeq,
                      recordCount: existingCol.latestRecordCount,
                      verifiedAt: existingCol.lastVerifiedAt || nowIso,
                    },
                  ]
                : []),
              ...(existingCol?.previousSnapshots || []),
            ].slice(0, STAGE2_MAX_PREVIOUS_SNAPSHOTS);

            const verifiedAt = new Date(nowMs()).toISOString();
            const manifestBody = {
              manifestVersion: 2 as const,
              app: 'Veylo CRM' as const,
              workspaceId,
              ownerUid: group.ownerUid,
              collection: group.module,
              schemaVersion: spec.schemaVersion,
              format: 'parquet' as const,
              compressionCodec: codec,
              schemaFile: {
                driveFileId: schemaFileId,
                filename: 'schema.json' as const,
                sha256Checksum: schemaSha,
              },
              latestSnapshot: {
                version: nextVersion,
                filename: partName,
                driveFileId: snapshotFileId,
                sha256Checksum: pq.sha256,
                sizeBytes: pq.sizeBytes,
                recordCount: parquetRows.length,
                watermarkSeq: groupWatermarkSeq,
                codec,
                verifiedAt,
              },
              previousSnapshots,
              journal: {
                filename: 'changes.jsonl' as const,
                driveFileId: journalFileId,
                sha256Checksum: journalSha,
                entryCount: mergedEntries.length,
                lastSeqNo: groupWatermarkSeq,
              },
              updatedAt: verifiedAt,
            };
            const manifestChecksum = sha256Hex(JSON.stringify(manifestBody));
            const fullManifest: Stage2CollectionManifest = {
              ...manifestBody,
              manifestChecksum,
            };
            const usableManifestFileId = await resolveExistingTargetFileId(
              existingCol?.manifestFileId,
              'manifest.json',
              colFolderId
            );
            const manifestBytes = Buffer.from(JSON.stringify(fullManifest, null, 2), 'utf8');
            const manifestFileId = await driveUploadFile({
              accessToken,
              existingFileId: usableManifestFileId,
              parentId: colFolderId,
              filename: 'manifest.json',
              contentType: 'application/json',
              bytes: manifestBytes,
              appProps: {
                veyloWorkspaceId: workspaceId,
                veyloOwnerUid: group.ownerUid,
                veyloArtifact: `manifest:${group.module}`,
              },
            });

            const readBackManifestBuf = await driveDownloadBytes(accessToken, manifestFileId);
            if (!readBackManifestBuf) {
              throw new Error(`Read-back verification failed: missing manifest.json for ${group.module}.`);
            }
            const parsedManifest = JSON.parse(readBackManifestBuf.toString('utf8')) as Stage2CollectionManifest;
            if (parsedManifest.manifestChecksum !== manifestChecksum) {
              throw new Error(`Read-back manifest checksum mismatch for ${group.module}.`);
            }

            await options.repository.registerDriveFile({
              workspaceId,
              ownerUid: group.ownerUid,
              memberFolderId: memberRootFolderIdForReg,
              parentFolderId: colFolderId,
              subfolderKind: 'crm',
              driveFileId: manifestFileId,
              originalFilename: 'manifest.json',
              contentType: 'application/json',
              sizeBytes: manifestBytes.byteLength,
              sha256Checksum: sha256Hex(manifestBytes),
              revision: nextVersion,
              sourceCategory: `crm_manifest_${group.module}`,
              isShared: false,
            });
            filesUploaded.push({
              collection: group.module,
              path: `${spec.folderName}/manifest.json`,
              driveFileId: manifestFileId,
              sha256: sha256Hex(manifestBytes),
            });

            if (options.identityRegistry) {
              // Register all four SHA-256-verified artifacts strictly by actual Google Drive fileId
              // BEFORE marking sync_operations as synced in PostgreSQL.
              await Promise.all([
                options.identityRegistry.registerCanonicalDriveFile({
                  driveFileId: schemaFileId,
                  workspaceId,
                  ownerUid: group.ownerUid,
                  parentFolderId: colFolderId,
                  subfolderKind: 'crm',
                  sourceCategory: `crm_schema_${group.module}`,
                  collection: group.module,
                  contentType: 'application/json',
                  sizeBytes: schemaBytes.byteLength,
                  sha256Checksum: schemaSha,
                  version: spec.schemaVersion,
                  revision: spec.schemaVersion,
                  originalFilename: 'schema.json',
                  isShared: false,
                  syncStatus: 'synced',
                  status: 'active',
                  appProperties: {
                    veyloWorkspaceId: workspaceId,
                    veyloOwnerUid: group.ownerUid,
                    veyloArtifact: `schema:${group.module}`,
                  },
                }),
                options.identityRegistry.registerCanonicalDriveFile({
                  driveFileId: snapshotFileId,
                  workspaceId,
                  ownerUid: group.ownerUid,
                  parentFolderId: snapshotsFolderId,
                  subfolderKind: 'crm',
                  sourceCategory: `crm_parquet_${group.module}`,
                  collection: group.module,
                  contentType: 'application/vnd.apache.parquet',
                  sizeBytes: pq.sizeBytes,
                  sha256Checksum: pq.sha256,
                  version: nextVersion,
                  revision: nextVersion,
                  originalFilename: partName,
                  isShared: false,
                  syncStatus: 'synced',
                  status: 'active',
                  appProperties: {
                    veyloWorkspaceId: workspaceId,
                    veyloOwnerUid: group.ownerUid,
                    veyloArtifact: `snapshot:${group.module}:v${nextVersion}`,
                  },
                }),
                options.identityRegistry.registerCanonicalDriveFile({
                  driveFileId: journalFileId,
                  workspaceId,
                  ownerUid: group.ownerUid,
                  parentFolderId: journalFolderId,
                  subfolderKind: 'crm',
                  sourceCategory: `crm_journal_${group.module}`,
                  collection: group.module,
                  contentType: 'application/x-ndjson',
                  sizeBytes: journalBytes.byteLength,
                  sha256Checksum: journalSha,
                  version: nextVersion,
                  revision: nextVersion,
                  originalFilename: 'changes.jsonl',
                  isShared: false,
                  syncStatus: 'synced',
                  status: 'active',
                  appProperties: {
                    veyloWorkspaceId: workspaceId,
                    veyloOwnerUid: group.ownerUid,
                    veyloArtifact: `journal:${group.module}`,
                  },
                }),
                options.identityRegistry.registerCanonicalDriveFile({
                  driveFileId: manifestFileId,
                  workspaceId,
                  ownerUid: group.ownerUid,
                  parentFolderId: colFolderId,
                  subfolderKind: 'crm',
                  sourceCategory: `crm_manifest_${group.module}`,
                  collection: group.module,
                  contentType: 'application/json',
                  sizeBytes: manifestBytes.byteLength,
                  sha256Checksum: sha256Hex(manifestBytes),
                  version: nextVersion,
                  revision: nextVersion,
                  originalFilename: 'manifest.json',
                  isShared: false,
                  syncStatus: 'synced',
                  status: 'active',
                  appProperties: {
                    veyloWorkspaceId: workspaceId,
                    veyloOwnerUid: group.ownerUid,
                    veyloArtifact: `manifest:${group.module}`,
                  },
                }),
              ]);
            }

            // 7. Commit canonical metadata + mark exact operations as synced (PostgreSQL records preserved!)
            await options.repository.upsertCollectionSync({
              workspaceId,
              ownerUid: group.ownerUid,
              collectionName: group.module,
              collectionFolderId: colFolderId,
              snapshotsFolderId,
              journalFolderId,
              manifestFileId,
              schemaFileId,
              latestSnapshotFileId: snapshotFileId,
              latestSnapshotFilename: partName,
              latestSnapshotVersion: nextVersion,
              latestSnapshotSha256: pq.sha256,
              latestSnapshotCodec: codec,
              latestRecordCount: parquetRows.length,
              previousSnapshots,
              journalFileId,
              lastSyncedSeq: groupWatermarkSeq,
              schemaVersion: spec.schemaVersion,
              syncStatus: 'synced',
              attemptCount: 0,
              nextRetryAt: null,
              lastError: null,
              lastVerifiedAt: verifiedAt,
            });

            await markOperationsStatus({
              workspaceId,
              opIds,
              status: 'synced',
            });

            syncedOpsCount += opIds.length;
            collectionsUpdated.push(`${group.ownerUid}:${group.module}`);
          } catch (err) {
            const classified = classifyStage2DriveError(err);
            const safeMsg = classified.message;
            const nextAttempts = classified.isPermanent
              ? Math.max((existingCol?.attemptCount ?? 0) + 1, maxRetryAttempts)
              : (existingCol?.attemptCount ?? 0) + 1;
            const exhausted = classified.isPermanent || nextAttempts >= maxRetryAttempts;
            const retryAt =
              classified.isAuth || exhausted
                ? null
                : new Date(nowMs() + computeRetryDelayMs(nextAttempts));

            await markOperationsStatus({
              workspaceId,
              opIds,
              status: 'failed',
              errorMessage: safeMsg,
              nextRetryAt: retryAt,
              forcePermanentAttemptCap: classified.isPermanent,
            }).catch(() => undefined);

            await options.repository
              .upsertCollectionSync({
                workspaceId,
                ownerUid: group.ownerUid,
                collectionName: group.module,
                syncStatus: 'failed',
                attemptCount: nextAttempts,
                nextRetryAt: retryAt,
                lastError: safeMsg.slice(0, 500),
              })
              .catch(() => undefined);

            failedCollections.push({
              ownerUid: group.ownerUid,
              collection: group.module,
              error: safeMsg,
            });

            if (err instanceof DriveFolderRepairError && err.code) {
              topLevelErrorCode = err.code;
            } else if (err instanceof DriveIdentityError && err.code) {
              topLevelErrorCode = err.code;
            }

            if (classified.isAuth) {
              reconnectRequired = true;
              await options.repository
                .markConnectionStatus(workspaceId, 'needs_reconnect', { lastError: safeMsg.slice(0, 500) })
                .catch(() => undefined);
              break;
            }
          }
        }

        // 8. Compute CONTIGUOUS watermark & next retry ETA, then update sync_workspace_state
        //    (without deleting any PostgreSQL CRM data!)
        const [remainingRes, watermarkRes, nextRetryRes] = await Promise.all([
          options.executor.query<{ cnt: string | number }>(
            `SELECT COUNT(*) AS cnt FROM sync_operations
             WHERE workspace_id = $1 AND COALESCE(drive_sync_status, 'pending') IN ('pending', 'failed', 'syncing')`,
            [workspaceId]
          ),
          options.executor.query<{
            min_unsynced_seq: string | number | null;
            max_synced_seq: string | number | null;
          }>(
            `SELECT
               MIN(CASE WHEN COALESCE(drive_sync_status, 'pending') <> 'synced' THEN seq_no END) AS min_unsynced_seq,
               MAX(CASE WHEN drive_sync_status = 'synced' THEN seq_no END) AS max_synced_seq
             FROM sync_operations
             WHERE workspace_id = $1`,
            [workspaceId]
          ),
          options.executor.query<{ min_retry: string | Date | null }>(
            `SELECT MIN(drive_next_retry_at) AS min_retry
             FROM sync_operations
             WHERE workspace_id = $1
               AND drive_sync_status = 'failed'
               AND drive_sync_attempts < $2::integer
               AND drive_next_retry_at IS NOT NULL`,
            [workspaceId, maxRetryAttempts]
          ),
        ]);

        const remainingCount = Number(remainingRes.rows[0]?.cnt ?? 0);
        const minUnsyncedRaw = watermarkRes.rows[0]?.min_unsynced_seq;
        const maxSyncedRaw = watermarkRes.rows[0]?.max_synced_seq;
        const minUnsyncedSeq =
          minUnsyncedRaw !== null && minUnsyncedRaw !== undefined ? Number(minUnsyncedRaw) : null;
        const maxSyncedInDb =
          maxSyncedRaw !== null && maxSyncedRaw !== undefined ? Number(maxSyncedRaw) : 0;

        // Strictly contiguous watermark: NEVER advance past the lowest unsynced/failed sequence number!
        const contiguousWatermark =
          minUnsyncedSeq !== null ? Math.max(0, minUnsyncedSeq - 1) : maxSyncedInDb;

        const minRetryRaw = nextRetryRes.rows[0]?.min_retry;
        const nextRetryIso = minRetryRaw
          ? minRetryRaw instanceof Date
            ? minRetryRaw.toISOString()
            : new Date(String(minRetryRaw)).toISOString()
          : null;

        // Merge any precheck collection failures that weren't already retried inside the group loop
        for (const [ck, preFail] of collectionPrecheckFailures.entries()) {
          if (!groups.has(ck)) {
            failedCollections.push(preFail);
          }
        }

        const verifiedWorkDone = syncedOpsCount > 0 || collectionsUpdated.length > 0;
        const verifiedAt = failedCollections.length === 0 && verifiedWorkDone
          ? new Date(nowMs()).toISOString()
          : null;

        const nextWsStatus = reconnectRequired
          ? 'needs_reconnect'
          : failedCollections.length > 0
            ? 'failed'
            : remainingCount > 0
              ? 'pending'
              : 'synced';
        const firstErr = failedCollections[0]?.error ?? null;
        const clearStage1Timers = remainingCount === 0 && failedCollections.length === 0;

        const wsUpdateRes = await options.executor.query<{
          drive_last_synced_seq: string | number;
        }>(
          `UPDATE sync_workspace_state
           SET drive_sync_status = $2,
               drive_last_synced_seq = GREATEST(drive_last_synced_seq, $3),
               drive_sync_attempts = CASE WHEN $2 = 'synced' THEN 0 ELSE drive_sync_attempts + 1 END,
               drive_next_retry_at = $6::timestamptz,
               drive_last_error = $4,
               last_verified_seq_watermark = GREATEST(last_verified_seq_watermark, $3),
               last_verified_drive_provider = CASE WHEN $3 > 0 THEN 'google-drive' ELSE last_verified_drive_provider END,
               last_verified_at = COALESCE($5::timestamptz, last_verified_at),
               archive_due_at = CASE WHEN $7::boolean THEN NULL ELSE archive_due_at END,
               dirty_since_at = CASE WHEN $7::boolean THEN NULL ELSE dirty_since_at END,
               archival_status = CASE
                 WHEN $2 = 'needs_reconnect' THEN 'auth_expired'
                 WHEN $2 = 'failed' THEN 'error'
                 ELSE 'idle'
               END,
               updated_at = NOW()
           WHERE workspace_id = $1
           RETURNING drive_last_synced_seq`,
          [workspaceId, nextWsStatus, contiguousWatermark, firstErr, verifiedAt, nextRetryIso, clearStage1Timers]
        );
        const effectiveWatermark = Number(
          wsUpdateRes.rows[0]?.drive_last_synced_seq ?? contiguousWatermark
        );

        return {
          synced: failedCollections.length === 0 && (verifiedWorkDone || repairedFolders.length > 0),
          workspaceId,
          syncedOpsCount,
          collectionsUpdated,
          filesUploaded,
          failedCollections,
          lastSyncedSeqNo: effectiveWatermark,
          verifiedAt,
          repairedFolders,
          inaccessibleFiles,
          ...(reconnectRequired
            ? { reconnectRequired: true, errorCode: 'DRIVE_RECONNECT_REQUIRED' }
            : topLevelErrorCode
              ? { errorCode: topLevelErrorCode }
              : {}),
          ...(firstErr ? { errorMessage: firstErr } : {}),
        };
      });
      if (!lockOutcome.acquired || !lockOutcome.result) {
        return {
          synced: false,
          workspaceId,
          syncedOpsCount: 0,
          collectionsUpdated: [],
          filesUploaded: [],
          failedCollections: [],
          lastSyncedSeqNo: 0,
          verifiedAt: null,
          errorCode: 'SYNC_IN_PROGRESS',
          errorMessage: 'Another Google Drive sync is already running for this workspace.',
        };
      }
      return lockOutcome.result;
    },

    async pullFromGoogleDrive(params: {
      workspaceId: string;
      actorUid: string;
      actorRole?: string;
      isMaster?: boolean;
      applyMode?: 'preview' | 'apply' | 'fill_missing';
      includeLegacyStage1?: boolean;
    }): Promise<Stage2DrivePullResult> {
      const workspaceId = params.workspaceId;
      const isAdmin =
        Boolean(params.isMaster) ||
        params.actorRole === 'master_admin' ||
        params.actorRole === 'company_admin';
      const normalizedActorRole: 'company_admin' | 'company_staff' = isAdmin
        ? 'company_admin'
        : 'company_staff';
      const applyMode: 'preview' | 'apply' =
        params.applyMode === 'preview' ? 'preview' : 'apply';
      const checkedAt = new Date(nowMs()).toISOString();
      const pullId = `dpull_${workspaceId}_${crypto.randomBytes(6).toString('hex')}`;

      const emptyResult = (extra?: {
        reconnectRequired?: boolean;
        errorCode?: string;
        errorMessage?: string;
      }): Stage2DrivePullResult => ({
        pullId,
        workspaceId,
        actorUid: params.actorUid,
        actorRole: normalizedActorRole,
        scope: isAdmin ? 'workspace' : 'member_and_shared',
        applyMode,
        checkedAt,
        upToDate: !extra?.errorCode,
        collectionsChecked: 0,
        restoredCount: 0,
        skippedIdenticalCount: 0,
        preservedPostgresCount: 0,
        conflictCount: 0,
        tombstonesPreservedCount: 0,
        stage1FallbackUsed: false,
        collections: [],
        onlyInDrive: [],
        onlyInPostgres: [],
        newerInDrive: [],
        newerInPostgres: [],
        conflictsCreated: [],
        errors: extra?.errorMessage
          ? [{ ownerUid: params.actorUid, collection: '_workspace', error: extra.errorMessage }]
          : [],
        missingFiles: [],
        checksumFailures: [],
        folderIdentityErrors: [],
        verifiedArchiveExists: false,
        stage1ArchiveId: null,
        stage1CollectionFallbackUsed: false,
        stage1ScheduledForStage2Count: 0,
        stage1VerifiedFilesCount: 0,
        ...(extra?.reconnectRequired ? { reconnectRequired: true } : {}),
        ...(extra?.errorCode ? { errorCode: extra.errorCode } : {}),
        ...(extra?.errorMessage ? { errorMessage: extra.errorMessage } : {}),
      });

      const lockOutcome = await withWorkspaceLock(workspaceId, async () => {
        const result = emptyResult();
        result.upToDate = false;

        let auditStarted = false;
        if (applyMode === 'apply') {
          await options.syncHub
            .recordDrivePullAuditStart({
              pullId,
              workspaceId,
              actorUid: params.actorUid,
              actorRole: normalizedActorRole,
              applyMode,
            })
            .then(() => {
              auditStarted = true;
            })
            .catch(() => undefined);
        }

        const finalizeAudit = async (
          status: 'completed' | 'completed_with_errors' | 'failed',
          errorMsg?: string | null
        ) => {
          if (!auditStarted) return;
          await options.syncHub
            .completeDrivePullAudit({
              pullId,
              status,
              collectionsChecked: result.collectionsChecked,
              restoredCount: result.restoredCount,
              skippedIdenticalCount: result.skippedIdenticalCount,
              preservedPgCount: result.preservedPostgresCount,
              conflictCount: result.conflictCount,
              tombstonesPreservedCount: result.tombstonesPreservedCount,
              errorCount: result.errors.length,
              stage1FallbackUsed: result.stage1FallbackUsed,
              details: {
                scope: result.scope,
                collections: result.collections,
                onlyInDriveCount: result.onlyInDrive.length,
                onlyInPostgresCount: result.onlyInPostgres.length,
                newerInDriveCount: result.newerInDrive.length,
                newerInPostgresCount: result.newerInPostgres.length,
                missingFiles: result.missingFiles,
                checksumFailures: result.checksumFailures,
                folderIdentityErrors: result.folderIdentityErrors,
                verifiedArchiveExists: result.verifiedArchiveExists,
                stage1ArchiveId: result.stage1ArchiveId ?? null,
                stage1CollectionFallbackUsed: Boolean(result.stage1CollectionFallbackUsed),
                stage1ScheduledForStage2Count: result.stage1ScheduledForStage2Count,
                stage1VerifiedFilesCount: result.stage1VerifiedFilesCount ?? 0,
              },
              errorMessage: errorMsg ?? null,
            })
            .catch(() => undefined);
        };

        const conn = await options.repository.getConnection(workspaceId);
        const verifiedArchive = isAdmin
          ? ((await options.syncHub.getLatestVerifiedArchiveSummary?.(workspaceId).catch(() => null)) ??
            null)
          : null;
        result.verifiedArchiveExists = Boolean(verifiedArchive && verifiedArchive.recordCount > 0);
        const canTryLegacyWithoutStage2 =
          isAdmin &&
          params.includeLegacyStage1 !== false &&
          Boolean(options.loadStage1ArchiveSnapshot);

        if (
          (!conn || (conn.connectionStatus !== 'ready' && conn.connectionStatus !== 'connected')) &&
          !canTryLegacyWithoutStage2
        ) {
          const isReconnect = conn?.connectionStatus === 'needs_reconnect';
          const msg = isReconnect
            ? 'Google Drive authorization expired or was revoked. Reconnect Google Drive before pulling.'
            : 'Google Drive is not connected or provisioned yet for this workspace.';
          result.reconnectRequired = isReconnect;
          result.errorCode = isReconnect ? 'DRIVE_RECONNECT_REQUIRED' : 'DRIVE_CONNECTION_NOT_READY';
          result.errorMessage = msg;
          result.errors.push({ ownerUid: params.actorUid, collection: '_workspace', error: msg });
          await finalizeAudit('failed', msg);
          return result;
        }

        if (options.identityRegistry && conn) {
          try {
            const sharedFolders = await options.repository.getSharedFolders(workspaceId).catch(() => null);
            await options.identityRegistry.assertPostgresMatchesFirestore({
              workspaceId,
              pgRootFolderId: conn.rootFolderId,
              pgWorkspaceFolderId: conn.workspaceRootFolderId,
              pgMembersFolderId: conn.membersFolderId,
              pgSharedFolderId: sharedFolders?.sharedRootFolderId ?? undefined,
              firebaseUid: isAdmin ? undefined : params.actorUid,
              pgUserDriveFolderId: isAdmin
                ? undefined
                : (await options.repository.getMemberFolder(workspaceId, params.actorUid))?.memberRootFolderId ??
                  null,
            });
          } catch (idErr) {
            const msg = idErr instanceof Error ? idErr.message : String(idErr);
            const code = idErr instanceof DriveIdentityError ? idErr.code : 'DRIVE_IDENTITY_MISMATCH';
            result.errorCode = code;
            result.errorMessage = msg;
            result.errors.push({ ownerUid: params.actorUid, collection: '_workspace', error: msg });
            await finalizeAudit('failed', msg);
            return result;
          }
        }

        let accessToken: string | null = null;
        try {
          const tok = await options.getAccessToken(workspaceId);
          accessToken = tok.accessToken;
        } catch (tokErr) {
          const msg = tokErr instanceof Error ? tokErr.message : String(tokErr);
          const isAuth = /401|expired|revoked|invalid_grant|reconnect/i.test(msg);
          if (isAuth) {
            await options.repository
              .markConnectionStatus(workspaceId, 'needs_reconnect', { lastError: msg.slice(0, 500) })
              .catch(() => undefined);
          }
          result.reconnectRequired = isAuth;
          result.errorCode = isAuth ? 'DRIVE_RECONNECT_REQUIRED' : 'DRIVE_TOKEN_UNAVAILABLE';
          result.errorMessage = msg;
          result.errors.push({ ownerUid: params.actorUid, collection: '_workspace', error: msg });
          await finalizeAudit('failed', msg);
          return result;
        }

        const verifyDriveFileAndDownload = async (p: {
          fileId: string;
          ownerUid: string;
          expectedParentFolderId?: string | null;
          expectedSha256?: string | null;
          isShared?: boolean;
          label: string;
        }): Promise<Buffer> => {
          if (options.identityRegistry) {
            const canonical = await options.identityRegistry.getCanonicalFile(p.fileId);
            if (canonical) {
              if (canonical.workspaceId !== workspaceId) {
                throw new Error(
                  `${p.label} belongs to a different workspace (${canonical.workspaceId}).`
                );
              }
              if (canonical.status === 'deleted') {
                throw new Error(`${p.label} is marked deleted in canonical Firestore registry.`);
              }
              if (!p.isShared && !canonical.isShared && canonical.ownerUid !== p.ownerUid) {
                throw new Error(
                  `${p.label} owner mismatch in Firestore registry (expected ${p.ownerUid}).`
                );
              }
              if (
                p.expectedParentFolderId &&
                canonical.parentFolderId &&
                canonical.parentFolderId !== p.expectedParentFolderId
              ) {
                throw new Error(
                  `${p.label} parent folder mismatch in Firestore registry.`
                );
              }
              if (
                p.expectedSha256 &&
                canonical.sha256Checksum &&
                canonical.sha256Checksum !== p.expectedSha256
              ) {
                throw new Error(`${p.label} checksum differs from canonical Firestore metadata.`);
              }
            }
          }

          const meta = await driveGetMeta(accessToken!, p.fileId);
          if (!meta || meta.trashed) {
            throw new Error(`${p.label} is missing or trashed on Google Drive.`);
          }
          if (
            p.expectedParentFolderId &&
            Array.isArray(meta.parents) &&
            meta.parents.length > 0 &&
            !meta.parents.includes(p.expectedParentFolderId)
          ) {
            throw new Error(`${p.label} is not located inside its authorized parent folder.`);
          }
          if (meta.appProperties?.veyloWorkspaceId && meta.appProperties.veyloWorkspaceId !== workspaceId) {
            throw new Error(`${p.label} Drive metadata workspace mismatch.`);
          }
          if (!p.isShared && meta.appProperties?.veyloOwnerUid && meta.appProperties.veyloOwnerUid !== p.ownerUid) {
            throw new Error(`${p.label} Drive metadata owner mismatch.`);
          }

          const buf = await driveDownloadBytes(accessToken!, p.fileId);
          if (!buf) {
            throw new Error(`${p.label} content could not be downloaded from Google Drive.`);
          }
          if (p.expectedSha256 && sha256Hex(buf) !== p.expectedSha256) {
            throw new Error(`${p.label} SHA-256 verification failed.`);
          }
          return buf;
        };

        type CachedPgRecord = {
          revision: number;
          ownerUid: string;
          data: Record<string, unknown>;
          isDeleted: boolean;
          deletedAt: string | null;
          lastOpId: string;
          hash: string;
        };
        const pgModuleCache = new Map<string, Map<string, CachedPgRecord>>();
        const reportedOnlyInPgKeys = new Set<string>();
        const [unsyncedRecordKeys, openConflictRecordKeys] = await Promise.all([
          options.syncHub.listUnsyncedRecordKeys(workspaceId),
          options.syncHub.listOpenConflictKeys(workspaceId),
        ]);

        const getPgModuleMap = async (
          collectionName: string,
          fallbackOwnerUid: string
        ): Promise<Map<string, CachedPgRecord>> => {
          const cached = pgModuleCache.get(collectionName);
          if (cached) return cached;
          const pgRes = await options.executor.query<Record<string, unknown>>(
            `SELECT record_id, current_revision, owner_uid, data_json, is_deleted, deleted_at, last_operation_id
             FROM sync_records
             WHERE workspace_id = $1 AND module = $2`,
            [workspaceId, collectionName]
          );
          const pgMap = new Map<string, CachedPgRecord>();
          for (const r of pgRes.rows) {
            const data = safeParseJsonObject(r.data_json);
            const recOwner = r.owner_uid ? String(r.owner_uid) : fallbackOwnerUid;
            pgMap.set(String(r.record_id), {
              revision: Number(r.current_revision || 1),
              ownerUid: recOwner,
              data,
              isDeleted: Boolean(r.is_deleted),
              deletedAt: r.deleted_at instanceof Date
                ? r.deleted_at.toISOString()
                : r.deleted_at ? String(r.deleted_at) : null,
              lastOpId: String(r.last_operation_id || 'pg'),
              hash: canonicalDataHash(data),
            });
          }
          pgModuleCache.set(collectionName, pgMap);
          return pgMap;
        };

        const reconcileRecordMap = async (p: {
          collectionName: string;
          fallbackOwnerUid: string;
          driveRecords: Map<string, ReconstructedDriveRecord>;
          isSingletonCollection?: boolean;
          includeAllOwnersInPgOnly?: boolean;
          sourceKind: Stage2DrivePullCollectionReport['source'];
          manifestFileId?: string | null;
        }): Promise<Stage2DrivePullCollectionReport> => {
          const report: Stage2DrivePullCollectionReport = {
            ownerUid: p.fallbackOwnerUid,
            collection: p.collectionName,
            source: p.sourceKind,
            manifestFileId: p.manifestFileId ?? null,
            checkedCount: p.driveRecords.size,
            restoredCount: 0,
            skippedIdenticalCount: 0,
            preservedPostgresCount: 0,
            conflictCount: 0,
            tombstonesPreservedCount: 0,
          };

          const diagnostics: Stage2DrivePullCollectionDiagnostics = {
            filesDiscovered: [],
            filesDownloaded: [],
            filesDecoded: [],
            filesSkipped: [],
            insertedCount: 0,
            updatedCount: 0,
            skipReasons: {},
            finalPgRecordCount: 0,
          };
          const bumpSkip = (reason: string) => {
            diagnostics.skipReasons[reason] = (diagnostics.skipReasons[reason] || 0) + 1;
          };

          const pgMap = await getPgModuleMap(p.collectionName, p.fallbackOwnerUid);

          const seenIds = new Set<string>();
          for (const driveRec of p.driveRecords.values()) {
            const recId = driveRec.recordId;
            if (!recId) continue;
            seenIds.add(recId);
            const recKey = `${p.collectionName}::${recId}`;
            const pg = pgMap.get(recId);

            const isStage1Source = p.sourceKind.startsWith('stage1_');
            const restoreDriveSyncStatus: 'pending' | 'synced' = isStage1Source ? 'pending' : 'synced';

            if (!pg) {
              if (driveRec.isDeleted) {
                // Deleted tombstone preservation: record tombstone in PostgreSQL as is_deleted=true, NEVER resurrect active!
                if (applyMode === 'apply') {
                  await options.syncHub.restoreMissingRecordFromDrive({
                    workspaceId,
                    module: p.collectionName,
                    recordId: recId,
                    ownerUid: driveRec.ownerUid,
                    revision: driveRec.revision,
                    data: driveRec.data,
                    actorUid: params.actorUid,
                    actorName: isStage1Source ? 'Stage 1 Archive Recovery' : 'Google Drive Pull',
                    updatedAtIso: driveRec.updatedAt,
                    isDeleted: true,
                    deletedAtIso: driveRec.deletedAt || driveRec.updatedAt,
                    driveSyncStatus: restoreDriveSyncStatus,
                  });
                  pgMap.set(recId, {
                    revision: driveRec.revision,
                    ownerUid: driveRec.ownerUid,
                    data: driveRec.data,
                    isDeleted: true,
                    deletedAt: driveRec.deletedAt || driveRec.updatedAt,
                    lastOpId: `drive_restore_${recId}`,
                    hash: canonicalDataHash(driveRec.data),
                  });
                }
                bumpSkip('tombstone_preserved');
                report.tombstonesPreservedCount += 1;
                result.tombstonesPreservedCount += 1;
                continue;
              }

              result.onlyInDrive.push({
                module: p.collectionName,
                recordId: recId,
                ownerUid: driveRec.ownerUid,
                driveRevision: driveRec.revision,
              });
              if (applyMode === 'apply') {
                const restoreRes = await options.syncHub.restoreMissingRecordFromDrive({
                  workspaceId,
                  module: p.collectionName,
                  recordId: recId,
                  ownerUid: driveRec.ownerUid,
                  revision: driveRec.revision,
                  data: driveRec.data,
                  actorUid: params.actorUid,
                  actorName: isStage1Source ? 'Stage 1 Archive Recovery' : 'Google Drive Pull',
                  updatedAtIso: driveRec.updatedAt,
                  isDeleted: false,
                  deletedAtIso: null,
                  driveSyncStatus: restoreDriveSyncStatus,
                });
                if (restoreRes.restored) {
                  diagnostics.insertedCount += 1;
                  report.restoredCount += 1;
                  result.restoredCount += 1;
                  pgMap.set(recId, {
                    revision: driveRec.revision,
                    ownerUid: driveRec.ownerUid,
                    data: driveRec.data,
                    isDeleted: false,
                    deletedAt: null,
                    lastOpId: `drive_restore_${recId}`,
                    hash: canonicalDataHash(driveRec.data),
                  });
                  if (isStage1Source) {
                    result.stage1ScheduledForStage2Count += 1;
                  }
                } else {
                  bumpSkip('already_exists');
                  report.skippedIdenticalCount += 1;
                  result.skippedIdenticalCount += 1;
                }
              }
              continue;
            }

            // Record exists in PostgreSQL
            const driveHash = canonicalDataHash(driveRec.data);
            const hasLocalUnsynced = unsyncedRecordKeys.has(recKey);
            const hasOpenConflict = openConflictRecordKeys.has(recKey);

            // Protect PostgreSQL soft-deleted tombstones from accidental resurrection
            if (pg.isDeleted) {
              if (driveRec.isDeleted) {
                bumpSkip('tombstone_preserved');
                report.tombstonesPreservedCount += 1;
                result.tombstonesPreservedCount += 1;
                report.skippedIdenticalCount += 1;
                result.skippedIdenticalCount += 1;
              } else if (driveRec.revision > pg.revision) {
                result.newerInDrive.push({
                  module: p.collectionName,
                  recordId: recId,
                  ownerUid: pg.ownerUid,
                  driveRevision: driveRec.revision,
                  pgRevision: pg.revision,
                });
                bumpSkip('conflict_created');
                report.conflictCount += 1;
                result.conflictCount += 1;
                report.tombstonesPreservedCount += 1;
                result.tombstonesPreservedCount += 1;
                if (applyMode === 'apply') {
                  const confRes = await options.syncHub.recordDrivePullConflict({
                    workspaceId,
                    module: p.collectionName,
                    recordId: recId,
                    driveRevision: driveRec.revision,
                    driveData: driveRec.data,
                    driveOwnerUid: driveRec.ownerUid,
                    pgData: pg.data,
                    pgOpId: pg.lastOpId,
                    pgOwnerUid: pg.ownerUid,
                    isDeleteConflict: true,
                  });
                  openConflictRecordKeys.add(recKey);
                  result.conflictsCreated.push(confRes.conflict);
                }
              } else {
                bumpSkip('tombstone_preserved');
                report.tombstonesPreservedCount += 1;
                result.tombstonesPreservedCount += 1;
                report.preservedPostgresCount += 1;
                result.preservedPostgresCount += 1;
                if (pg.revision > driveRec.revision) {
                  result.newerInPostgres.push({
                    module: p.collectionName,
                    recordId: recId,
                    ownerUid: pg.ownerUid,
                    driveRevision: driveRec.revision,
                    pgRevision: pg.revision,
                  });
                }
              }
              continue;
            }

            if (!pg.isDeleted && driveRec.isDeleted) {
              // Drive has a deletion tombstone while PG still has an active record
              if (driveRec.revision > pg.revision) {
                result.newerInDrive.push({
                  module: p.collectionName,
                  recordId: recId,
                  ownerUid: pg.ownerUid,
                  driveRevision: driveRec.revision,
                  pgRevision: pg.revision,
                });
                if (!hasLocalUnsynced && !hasOpenConflict && applyMode === 'apply') {
                  // Clean stale PG record: Drive cleanly deleted it at a strictly higher revision with zero unsynced PG ops
                  const ffRes = await options.syncHub.fastForwardRecordFromDrive({
                    workspaceId,
                    module: p.collectionName,
                    recordId: recId,
                    ownerUid: driveRec.ownerUid,
                    revision: driveRec.revision,
                    data: driveRec.data,
                    actorUid: params.actorUid,
                    actorName: isStage1Source ? 'Stage 1 Archive Recovery' : 'Google Drive Reconciliation',
                    updatedAtIso: driveRec.updatedAt,
                    isDeleted: true,
                    deletedAtIso: driveRec.deletedAt || driveRec.updatedAt,
                    driveSyncStatus: restoreDriveSyncStatus,
                  });
                  if (ffRes.updated) {
                    diagnostics.updatedCount += 1;
                    report.restoredCount += 1;
                    result.restoredCount += 1;
                    report.tombstonesPreservedCount += 1;
                    result.tombstonesPreservedCount += 1;
                    pgMap.set(recId, {
                      revision: driveRec.revision,
                      ownerUid: driveRec.ownerUid,
                      data: driveRec.data,
                      isDeleted: true,
                      deletedAt: driveRec.deletedAt || driveRec.updatedAt,
                      lastOpId: `drive_ff_${recId}`,
                      hash: driveHash,
                    });
                    continue;
                  }
                }
                bumpSkip('conflict_created');
                report.conflictCount += 1;
                result.conflictCount += 1;
                if (applyMode === 'apply') {
                  const confRes = await options.syncHub.recordDrivePullConflict({
                    workspaceId,
                    module: p.collectionName,
                    recordId: recId,
                    driveRevision: driveRec.revision,
                    driveData: { ...driveRec.data, deletedAt: driveRec.deletedAt || driveRec.updatedAt },
                    driveOwnerUid: driveRec.ownerUid,
                    pgData: pg.data,
                    pgOpId: pg.lastOpId,
                    pgOwnerUid: pg.ownerUid,
                    isDeleteConflict: true,
                  });
                  openConflictRecordKeys.add(recKey);
                  result.conflictsCreated.push(confRes.conflict);
                }
              } else {
                bumpSkip('pg_newer');
                report.preservedPostgresCount += 1;
                result.preservedPostgresCount += 1;
                result.newerInPostgres.push({
                  module: p.collectionName,
                  recordId: recId,
                  ownerUid: pg.ownerUid,
                  driveRevision: driveRec.revision,
                  pgRevision: pg.revision,
                });
              }
              continue;
            }

            // Both active
            if (pg.revision > driveRec.revision) {
              bumpSkip('pg_newer');
              result.newerInPostgres.push({
                module: p.collectionName,
                recordId: recId,
                ownerUid: pg.ownerUid,
                driveRevision: driveRec.revision,
                pgRevision: pg.revision,
              });
              report.preservedPostgresCount += 1;
              result.preservedPostgresCount += 1;
            } else if (driveRec.revision === pg.revision && driveHash === pg.hash) {
              bumpSkip('identical');
              report.skippedIdenticalCount += 1;
              result.skippedIdenticalCount += 1;
            } else if (
              driveRec.revision > pg.revision &&
              !hasLocalUnsynced &&
              !hasOpenConflict
            ) {
              // Drive has a strictly higher revision while PG has zero unsynced edits and no open conflict -> safe fast-forward
              result.newerInDrive.push({
                module: p.collectionName,
                recordId: recId,
                ownerUid: pg.ownerUid,
                driveRevision: driveRec.revision,
                pgRevision: pg.revision,
              });
              if (applyMode === 'apply') {
                const ffRes = await options.syncHub.fastForwardRecordFromDrive({
                  workspaceId,
                  module: p.collectionName,
                  recordId: recId,
                  ownerUid: driveRec.ownerUid,
                  revision: driveRec.revision,
                  data: driveRec.data,
                  actorUid: params.actorUid,
                  actorName: isStage1Source ? 'Stage 1 Archive Recovery' : 'Google Drive Reconciliation',
                  updatedAtIso: driveRec.updatedAt,
                  isDeleted: false,
                  deletedAtIso: null,
                  driveSyncStatus: restoreDriveSyncStatus,
                });
                if (ffRes.updated) {
                  diagnostics.updatedCount += 1;
                  report.restoredCount += 1;
                  result.restoredCount += 1;
                  pgMap.set(recId, {
                    revision: driveRec.revision,
                    ownerUid: driveRec.ownerUid,
                    data: driveRec.data,
                    isDeleted: false,
                    deletedAt: null,
                    lastOpId: `drive_ff_${recId}`,
                    hash: driveHash,
                  });
                  if (isStage1Source) {
                    result.stage1ScheduledForStage2Count += 1;
                  }
                } else {
                  bumpSkip('conflict_created');
                  report.conflictCount += 1;
                  result.conflictCount += 1;
                  const confRes = await options.syncHub.recordDrivePullConflict({
                    workspaceId,
                    module: p.collectionName,
                    recordId: recId,
                    driveRevision: driveRec.revision,
                    driveData: driveRec.data,
                    driveOwnerUid: driveRec.ownerUid,
                    pgData: pg.data,
                    pgOpId: pg.lastOpId,
                    pgOwnerUid: pg.ownerUid,
                    isDeleteConflict: false,
                  });
                  openConflictRecordKeys.add(recKey);
                  result.conflictsCreated.push(confRes.conflict);
                }
              }
            } else {
              // Drive has newer revision WITH local unsynced PG ops/conflict OR equal revision with diverging payload -> preserve PG & flag conflict!
              result.newerInDrive.push({
                module: p.collectionName,
                recordId: recId,
                ownerUid: pg.ownerUid,
                driveRevision: driveRec.revision,
                pgRevision: pg.revision,
              });
              bumpSkip('conflict_created');
              report.conflictCount += 1;
              result.conflictCount += 1;
              if (applyMode === 'apply') {
                const confRes = await options.syncHub.recordDrivePullConflict({
                  workspaceId,
                  module: p.collectionName,
                  recordId: recId,
                  driveRevision: driveRec.revision,
                  driveData: driveRec.data,
                  driveOwnerUid: driveRec.ownerUid,
                  pgData: pg.data,
                  pgOpId: pg.lastOpId,
                  pgOwnerUid: pg.ownerUid,
                  isDeleteConflict: false,
                });
                openConflictRecordKeys.add(recKey);
                result.conflictsCreated.push(confRes.conflict);
              }
            }
          }

          for (const [recId, pg] of pgMap.entries()) {
            const pgKey = `${p.collectionName}::${recId}`;
            if (
              !seenIds.has(recId) &&
              !reportedOnlyInPgKeys.has(pgKey) &&
              (p.isSingletonCollection || p.includeAllOwnersInPgOnly || pg.ownerUid === p.fallbackOwnerUid)
            ) {
              reportedOnlyInPgKeys.add(pgKey);
              result.onlyInPostgres.push({
                module: p.collectionName,
                recordId: recId,
                ownerUid: pg.ownerUid,
                pgRevision: pg.revision,
              });
            }
          }

          diagnostics.finalPgRecordCount = pgMap.size;
          report.diagnostics = diagnostics;
          return report;
        };

        // 1. Discover Stage 2 collection targets within authorized caller scope
        type PullCollectionTarget = {
          ownerUid: string;
          collectionName: string;
          manifestFileId: string;
          collectionFolderId?: string | null;
          snapshotsFolderId?: string | null;
          journalFolderId?: string | null;
          isShared: boolean;
        };

        const targets: PullCollectionTarget[] = [];
        const seenTargetKeys = new Set<string>();
        const coveredStage2RecordKeys = new Set<string>();
        const failedStage2Modules = new Set<string>();

        const allCols = await options.repository.listCollectionSyncsForWorkspace(
          workspaceId,
          isAdmin ? undefined : params.actorUid
        );
        for (const col of allCols) {
          if (!col.manifestFileId) continue;
          if (!isAdmin && ADMIN_ONLY_PULL_MODULES.has(col.collectionName)) continue;
          const k = `${col.ownerUid}::${col.collectionName}`;
          if (seenTargetKeys.has(k)) continue;
          seenTargetKeys.add(k);
          targets.push({
            ownerUid: col.ownerUid,
            collectionName: col.collectionName,
            manifestFileId: col.manifestFileId,
            collectionFolderId: col.collectionFolderId,
            snapshotsFolderId: col.snapshotsFolderId,
            journalFolderId: col.journalFolderId,
            isShared: false,
          });
        }

        // Discover canonical registered manifest files in PG workspace_drive_files (incl. shared collections or rebuilt DBs)
        const registeredFiles = isAdmin
          ? await options.repository.listDriveFilesForWorkspace(workspaceId, 'crm').catch((err) => {
              console.warn(`[stage2-drive-pull] Failed to list workspace CRM drive files for ${workspaceId}: ${redactSecretsForLog(err instanceof Error ? err.message : String(err))}`);
              return [];
            })
          : await options.repository.listDriveFilesForMember(workspaceId, params.actorUid, 'crm').catch((err) => {
              console.warn(`[stage2-drive-pull] Failed to list member CRM drive files for ${workspaceId}/${params.actorUid}: ${redactSecretsForLog(err instanceof Error ? err.message : String(err))}`);
              return [];
            });
        const sharedFiles = await options.repository
          .listDriveFilesForWorkspace(workspaceId, 'shared_files')
          .catch((err) => {
            console.warn(`[stage2-drive-pull] Failed to list shared drive files for ${workspaceId}: ${redactSecretsForLog(err instanceof Error ? err.message : String(err))}`);
            return [];
          });

        for (const rf of [...registeredFiles, ...sharedFiles]) {
          if (!rf.sourceCategory.startsWith('crm_manifest_')) continue;
          const collectionName = rf.sourceCategory.slice('crm_manifest_'.length);
          if (!collectionName) continue;
          if (!isAdmin && !rf.isShared && rf.ownerUid !== params.actorUid) continue;
          if (!isAdmin && ADMIN_ONLY_PULL_MODULES.has(collectionName)) continue;
          const k = `${rf.ownerUid}::${collectionName}`;
          if (seenTargetKeys.has(k)) continue;
          seenTargetKeys.add(k);
          targets.push({
            ownerUid: rf.ownerUid,
            collectionName,
            manifestFileId: rf.driveFileId,
            collectionFolderId: rf.parentFolderId,
            isShared: Boolean(rf.isShared),
          });
        }

        // Canonical ID-based subfolder traversal when a member's CRM folder has collections not yet in PG collection_sync
        if (accessToken && conn && (conn.connectionStatus === 'ready' || conn.connectionStatus === 'connected')) {
          const scopeMembers = isAdmin
            ? await options.repository.listMemberFolders(workspaceId, { includeRevoked: false })
            : await options.repository
                .getMemberFolder(workspaceId, params.actorUid)
                .then((m) => (m ? [m] : []));

          const discoverCollectionSubfolders = async (
            parentFolderId: string,
            memberUid: string
          ): Promise<void> => {
            const q = encodeURIComponent(
              `mimeType = '${DRIVE_FOLDER_MIME}' and trashed = false and '${escapeQueryVal(parentFolderId)}' in parents and appProperties has { key='veyloWorkspaceId' and value='${escapeQueryVal(workspaceId)}' }`
            );
            const fields = encodeURIComponent(
              'nextPageToken,files(id,name,mimeType,trashed,parents,appProperties)'
            );
            let pageToken: string | undefined;
            for (let page = 0; page < 20; page += 1) {
              const tokenParam = pageToken ? `&pageToken=${encodeURIComponent(pageToken)}` : '';
              const resp = await fetchImpl(
                `https://www.googleapis.com/drive/v3/files?q=${q}&pageSize=100&fields=${fields}${tokenParam}`,
                { headers: { Authorization: `Bearer ${accessToken}` } }
              );
              if (!resp.ok) {
                console.warn(
                  `[stage2-drive-pull] Subfolder discovery returned HTTP ${resp.status} for ${workspaceId}/${memberUid} parent=${parentFolderId}.`
                );
                return;
              }
              const json = (await resp.json().catch(() => ({}))) as {
                files?: DriveApiNode[];
                nextPageToken?: string;
              };
              for (const sub of json.files || []) {
                if (!sub.id || sub.trashed) continue;
                const nodeKey = sub.appProperties?.veyloNodeKey || '';
                if (sub.appProperties?.veyloUserId && sub.appProperties.veyloUserId !== memberUid) continue;
                if (nodeKey === `member:${memberUid}:crm:OtherCollections`) {
                  await discoverCollectionSubfolders(sub.id, memberUid);
                  continue;
                }
                const prefix = `member:${memberUid}:crm:`;
                if (!nodeKey.startsWith(prefix)) continue;
                const collectionName = nodeKey.slice(prefix.length);
                if (!collectionName || (!isAdmin && ADMIN_ONLY_PULL_MODULES.has(collectionName))) continue;
                const k = `${memberUid}::${collectionName}`;
                if (seenTargetKeys.has(k)) continue;
                const manifestNode = await driveFindFileByAppProps({
                  accessToken: accessToken!,
                  parentId: sub.id,
                  appProps: {
                    veyloWorkspaceId: workspaceId,
                    veyloOwnerUid: memberUid,
                    veyloArtifact: `manifest:${collectionName}`,
                  },
                }).catch((err) => {
                  console.warn(
                    `[stage2-drive-pull] Manifest lookup failed for ${workspaceId}/${memberUid}/${collectionName}: ${redactSecretsForLog(err instanceof Error ? err.message : String(err))}`
                  );
                  return null;
                });
                if (manifestNode?.id) {
                  seenTargetKeys.add(k);
                  targets.push({
                    ownerUid: memberUid,
                    collectionName,
                    manifestFileId: manifestNode.id,
                    collectionFolderId: sub.id,
                    isShared: false,
                  });
                }
              }
              if (!json.nextPageToken) break;
              pageToken = json.nextPageToken;
            }
          };

          for (const member of scopeMembers) {
            if (!isAdmin && member.userId !== params.actorUid) continue;
            if (!member.crmFolderId) continue;
            await discoverCollectionSubfolders(member.crmFolderId, member.userId).catch((err) => {
              console.warn(
                `[stage2-drive-pull] Member CRM discovery error for ${workspaceId}/${member.userId}: ${redactSecretsForLog(err instanceof Error ? err.message : String(err))}`
              );
            });
          }
        }

        // 2. Process all discovered Stage 2 collections (Parquet + JSONL replay)
        for (const target of targets) {
          result.collectionsChecked += 1;
          try {
            const manifestBuf = await verifyDriveFileAndDownload({
              fileId: target.manifestFileId,
              ownerUid: target.ownerUid,
              expectedParentFolderId: target.collectionFolderId,
              isShared: target.isShared,
              label: `${target.collectionName} manifest`,
            });
            let manifest: Stage2CollectionManifest;
            try {
              manifest = JSON.parse(manifestBuf.toString('utf8')) as Stage2CollectionManifest;
            } catch {
              throw new Error('Manifest file is not valid JSON.');
            }
            const { manifestChecksum, ...manifestBody } = manifest;
            const computedChecksum = sha256Hex(JSON.stringify(manifestBody));
            if (!manifestChecksum || computedChecksum !== manifestChecksum) {
              throw new Error('Manifest checksum verification failed — refusing to trust metadata.');
            }
            if (
              manifest.workspaceId !== workspaceId ||
              manifest.ownerUid !== target.ownerUid ||
              manifest.collection !== target.collectionName
            ) {
              throw new Error('Manifest workspace, owner, or collection identity mismatch.');
            }

            if (manifest.schemaFile?.driveFileId) {
              const schemaBuf = await verifyDriveFileAndDownload({
                fileId: manifest.schemaFile.driveFileId,
                ownerUid: target.ownerUid,
                expectedParentFolderId: target.collectionFolderId,
                expectedSha256: manifest.schemaFile.sha256Checksum,
                isShared: target.isShared,
                label: `${target.collectionName} schema.json`,
              });
              const parsedSchema = JSON.parse(schemaBuf.toString('utf8')) as {
                collection?: string;
                schemaVersion?: number;
              };
              if (
                parsedSchema.collection !== target.collectionName ||
                Number(parsedSchema.schemaVersion || 0) !== Number(manifest.schemaVersion || 0)
              ) {
                throw new Error(`schema.json version or collection mismatch for ${target.collectionName}.`);
              }
            }

            // Resolve canonical snapshots folder if target came from manifest discovery without snapshotsFolderId
            let resolvedSnapshotsFolderId = target.snapshotsFolderId ?? null;
            if (!resolvedSnapshotsFolderId && target.collectionFolderId && !target.isShared && accessToken) {
              const snapsFolder = await driveFindFolderByAppProps({
                accessToken,
                parentId: target.collectionFolderId,
                appProps: {
                  veyloWorkspaceId: workspaceId,
                  veyloOwnerUid: target.ownerUid,
                  veyloNodeKey: `member:${target.ownerUid}:crm:${target.collectionName}:snapshots`,
                },
              }).catch(() => null);
              if (snapsFolder?.id) {
                resolvedSnapshotsFolderId = snapsFolder.id;
              }
            }

            const filesDiscovered: string[] = [];
            const filesDownloaded: string[] = [];
            const filesDecoded: Stage2DrivePullCollectionDiagnostics['filesDecoded'] = [];
            const filesSkipped: Stage2DrivePullCollectionDiagnostics['filesSkipped'] = [];
            const rowSkipReasons: Record<string, number> = {};
            const bumpRowSkip = (reason: string) => {
              rowSkipReasons[reason] = (rowSkipReasons[reason] || 0) + 1;
            };

            const mergeDriveRecord = (
              map: Map<string, ReconstructedDriveRecord>,
              candidate: ReconstructedDriveRecord
            ): 'added' | 'replaced_newer' | 'kept_existing' => {
              const existing = map.get(candidate.recordId);
              if (!existing) {
                map.set(candidate.recordId, candidate);
                return 'added';
              }
              if (candidate.revision > existing.revision) {
                map.set(candidate.recordId, candidate);
                return 'replaced_newer';
              }
              if (candidate.revision < existing.revision) {
                return 'kept_existing';
              }
              if (candidate.seqNo > existing.seqNo) {
                map.set(candidate.recordId, candidate);
                return 'replaced_newer';
              }
              if (candidate.seqNo < existing.seqNo) {
                return 'kept_existing';
              }
              // Equal (revision, seqNo): preserve deletion tombstone over active record
              if (candidate.isDeleted && !existing.isDeleted) {
                map.set(candidate.recordId, candidate);
                return 'replaced_newer';
              }
              return 'kept_existing';
            };

            const decodeSnapshotIntoMap = (paramsSnap: {
              fileId: string;
              filename: string;
              source: 'latest' | 'previous' | 'folder_scan';
              buf: Buffer;
              driveRecords: Map<string, ReconstructedDriveRecord>;
              strictMetadata: boolean;
            }): { ok: boolean; reason?: string } => {
              let decoded: ReturnType<typeof readParquetTable>;
              try {
                decoded = readParquetTable(paramsSnap.buf);
              } catch (err) {
                const msg = redactSecretsForLog(err instanceof Error ? err.message : String(err));
                if (paramsSnap.source === 'latest') throw err;
                bumpRowSkip('decode_error');
                return { ok: false, reason: `decode_error:${msg}` };
              }
              const kv = decoded.metadata.keyValueMetadata || {};
              if (kv.veylo_workspace_id && kv.veylo_workspace_id !== workspaceId) {
                const msg = `Parquet metadata workspace mismatch (${kv.veylo_workspace_id}).`;
                if (paramsSnap.source === 'latest') throw new Error(msg);
                bumpRowSkip('wrong_workspace');
                return { ok: false, reason: 'wrong_workspace' };
              }
              if (paramsSnap.strictMetadata && !kv.veylo_workspace_id) {
                bumpRowSkip('wrong_workspace');
                return { ok: false, reason: 'missing_workspace_metadata' };
              }
              if (!target.isShared && kv.veylo_owner_uid && kv.veylo_owner_uid !== target.ownerUid) {
                const msg = `Parquet metadata owner mismatch (${kv.veylo_owner_uid}).`;
                if (paramsSnap.source === 'latest') throw new Error(msg);
                bumpRowSkip('wrong_owner');
                return { ok: false, reason: 'wrong_owner' };
              }
              if (kv.veylo_collection && kv.veylo_collection !== target.collectionName) {
                const msg = `Parquet metadata collection mismatch (${kv.veylo_collection}).`;
                if (paramsSnap.source === 'latest') throw new Error(msg);
                bumpRowSkip('wrong_collection');
                return { ok: false, reason: 'wrong_collection' };
              }

              let addedToMerge = 0;
              let replacedNewer = 0;
              let keptExisting = 0;
              for (const row of decoded.rows) {
                const recId = String(row.record_id || '').trim();
                if (!recId) continue;
                if (row.workspace_id && String(row.workspace_id) !== workspaceId) {
                  if (paramsSnap.source === 'latest') {
                    throw new Error(
                      `Parquet row ${recId} belongs to wrong workspace (${String(row.workspace_id)}).`
                    );
                  }
                  bumpRowSkip('wrong_workspace');
                  continue;
                }
                if (row.module && String(row.module) !== target.collectionName) {
                  if (paramsSnap.source === 'latest') {
                    throw new Error(
                      `Parquet row ${recId} belongs to wrong collection (${String(row.module)}).`
                    );
                  }
                  bumpRowSkip('wrong_collection');
                  continue;
                }
                const rowOwner =
                  typeof row.owner_uid === 'string' && row.owner_uid.trim()
                    ? row.owner_uid.trim()
                    : target.ownerUid;
                if (paramsSnap.strictMetadata && !target.isShared && rowOwner !== target.ownerUid) {
                  bumpRowSkip('wrong_owner');
                  continue;
                }
                const parsedData = safeParseJsonObject(row.data_json);
                const outcome = mergeDriveRecord(paramsSnap.driveRecords, {
                  recordId: recId,
                  ownerUid: rowOwner,
                  revision: Math.max(1, Number(row.revision || 1)),
                  seqNo: Math.max(0, Number(row.last_seq_no || 0)),
                  isDeleted: Boolean(row.is_deleted),
                  deletedAt: typeof row.deleted_at === 'string' && row.deleted_at ? row.deleted_at : null,
                  updatedAt:
                    typeof row.updated_at === 'string' && row.updated_at ? row.updated_at : checkedAt,
                  data: parsedData,
                });
                if (outcome === 'added') addedToMerge += 1;
                else if (outcome === 'replaced_newer') replacedNewer += 1;
                else keptExisting += 1;
                coveredStage2RecordKeys.add(`${target.collectionName}::${recId}`);
              }

              filesDecoded.push({
                fileId: paramsSnap.fileId,
                filename: paramsSnap.filename,
                source: paramsSnap.source,
                rowsDecoded: decoded.rows.length,
                addedToMerge,
                replacedNewer,
                keptExisting,
              });
              return { ok: true };
            };

            // Reconstruct records across latestSnapshot, previousSnapshots, and any additional
            // authorized Parquet snapshot files inside the verified snapshots/ folder.
            const driveRecords = new Map<string, ReconstructedDriveRecord>();
            const processedSnapshotIds = new Set<string>();

            const latestFileId = manifest.latestSnapshot.driveFileId;
            const latestFilename =
              manifest.latestSnapshot.filename || `${target.collectionName}_latest.parquet`;
            filesDiscovered.push(`${latestFilename} (${latestFileId}, latest)`);
            processedSnapshotIds.add(latestFileId);
            const snapBuf = await verifyDriveFileAndDownload({
              fileId: latestFileId,
              ownerUid: target.ownerUid,
              expectedParentFolderId: resolvedSnapshotsFolderId,
              expectedSha256: manifest.latestSnapshot.sha256Checksum,
              isShared: target.isShared,
              label: `${target.collectionName} Parquet snapshot`,
            });
            filesDownloaded.push(`${latestFilename} (${latestFileId})`);
            decodeSnapshotIntoMap({
              fileId: latestFileId,
              filename: latestFilename,
              source: 'latest',
              buf: snapBuf,
              driveRecords,
              strictMetadata: false,
            });

            for (const prev of manifest.previousSnapshots || []) {
              if (!prev?.driveFileId || processedSnapshotIds.has(prev.driveFileId)) continue;
              processedSnapshotIds.add(prev.driveFileId);
              const prevName = prev.filename || prev.driveFileId;
              filesDiscovered.push(`${prevName} (${prev.driveFileId}, previous)`);
              try {
                const prevBuf = await verifyDriveFileAndDownload({
                  fileId: prev.driveFileId,
                  ownerUid: target.ownerUid,
                  expectedParentFolderId: resolvedSnapshotsFolderId,
                  expectedSha256: prev.sha256Checksum || null,
                  isShared: target.isShared,
                  label: `${target.collectionName} previous Parquet snapshot ${prevName}`,
                });
                filesDownloaded.push(`${prevName} (${prev.driveFileId})`);
                const decRes = decodeSnapshotIntoMap({
                  fileId: prev.driveFileId,
                  filename: prevName,
                  source: 'previous',
                  buf: prevBuf,
                  driveRecords,
                  strictMetadata: false,
                });
                if (!decRes.ok) {
                  filesSkipped.push({
                    fileId: prev.driveFileId,
                    filename: prevName,
                    reason: decRes.reason || 'decode_failed',
                  });
                }
              } catch (prevErr) {
                if (prevErr instanceof Stage2DriveAuthError) throw prevErr;
                const safePrevMsg = redactSecretsForLog(
                  prevErr instanceof Error ? prevErr.message : String(prevErr)
                );
                filesSkipped.push({
                  fileId: prev.driveFileId,
                  filename: prevName,
                  reason: safePrevMsg,
                });
              }
            }

            if (resolvedSnapshotsFolderId && accessToken) {
              const listed = await driveListParquetFilesInFolder({
                accessToken,
                parentId: resolvedSnapshotsFolderId,
                workspaceId,
                ownerUid: target.ownerUid,
                isShared: target.isShared,
              });
              if (listed.error) {
                filesSkipped.push({
                  fileId: resolvedSnapshotsFolderId,
                  filename: 'snapshots/',
                  reason: listed.error,
                });
              }
              for (const extraFile of listed.files) {
                if (!extraFile.id || processedSnapshotIds.has(extraFile.id)) continue;
                processedSnapshotIds.add(extraFile.id);
                const extraName = extraFile.name || extraFile.id;
                filesDiscovered.push(`${extraName} (${extraFile.id}, folder_scan)`);
                try {
                  const extraBuf = await verifyDriveFileAndDownload({
                    fileId: extraFile.id,
                    ownerUid: target.ownerUid,
                    expectedParentFolderId: resolvedSnapshotsFolderId,
                    isShared: target.isShared,
                    label: `${target.collectionName} extra Parquet snapshot ${extraName}`,
                  });
                  filesDownloaded.push(`${extraName} (${extraFile.id})`);
                  const decRes = decodeSnapshotIntoMap({
                    fileId: extraFile.id,
                    filename: extraName,
                    source: 'folder_scan',
                    buf: extraBuf,
                    driveRecords,
                    strictMetadata: true,
                  });
                  if (!decRes.ok) {
                    filesSkipped.push({
                      fileId: extraFile.id,
                      filename: extraName,
                      reason: decRes.reason || 'decode_failed',
                    });
                  }
                } catch (extraErr) {
                  if (extraErr instanceof Stage2DriveAuthError) throw extraErr;
                  const safeExtraMsg = redactSecretsForLog(
                    extraErr instanceof Error ? extraErr.message : String(extraErr)
                  );
                  filesSkipped.push({
                    fileId: extraFile.id,
                    filename: extraName,
                    reason: safeExtraMsg,
                  });
                }
              }
            }

            // Replay changes.jsonl incremental journal on top of Parquet snapshot!
            if (manifest.journal?.driveFileId) {
              const journalBuf = await verifyDriveFileAndDownload({
                fileId: manifest.journal.driveFileId,
                ownerUid: target.ownerUid,
                expectedParentFolderId: target.journalFolderId,
                expectedSha256: manifest.journal.sha256Checksum,
                isShared: target.isShared,
                label: `${target.collectionName} journal/changes.jsonl`,
              });
              const entries = parseJsonlEntries(
                journalBuf.toString('utf8'),
                `${target.collectionName}/journal/changes.jsonl`
              ).sort((a, b) => Number(a.seqNo || 0) - Number(b.seqNo || 0));

              for (const entry of entries) {
                const recId = typeof entry.recordId === 'string' ? entry.recordId.trim() : '';
                if (!recId) continue;
                const seqNo = Math.max(0, Number(entry.seqNo || 0));
                const resultingRev = Math.max(1, Number(entry.resultingRevision || 1));
                const existing = driveRecords.get(recId);
                if (existing && seqNo <= existing.seqNo && resultingRev <= existing.revision) {
                  continue;
                }
                const payload = safeParseJsonObject(entry.payload);
                const opType = typeof entry.opType === 'string' ? entry.opType : 'update';
                const timestamp =
                  typeof entry.timestamp === 'string' && entry.timestamp ? entry.timestamp : checkedAt;
                const actorUid =
                  typeof entry.actorUid === 'string' && entry.actorUid.trim()
                    ? entry.actorUid.trim()
                    : existing?.ownerUid || target.ownerUid;

                let nextData: Record<string, unknown>;
                let isDeleted = existing?.isDeleted ?? false;
                let deletedAt = existing?.deletedAt ?? null;

                if (opType === 'delete') {
                  nextData = { ...(existing?.data || {}), ...payload, id: recId };
                  deletedAt =
                    typeof payload.deletedAt === 'string' && payload.deletedAt
                      ? payload.deletedAt
                      : timestamp;
                  nextData.deletedAt = deletedAt;
                  isDeleted = true;
                } else if (opType === 'restore') {
                  nextData = { ...(existing?.data || {}), ...payload, id: recId };
                  delete nextData.deletedAt;
                  isDeleted = false;
                  deletedAt = null;
                } else if (opType === 'create') {
                  nextData = { ...payload, id: recId };
                  isDeleted = Boolean(payload.deletedAt);
                  deletedAt = typeof payload.deletedAt === 'string' ? payload.deletedAt : null;
                } else {
                  nextData = { ...(existing?.data || {}), ...payload, id: recId };
                  if (payload.deletedAt && typeof payload.deletedAt === 'string') {
                    isDeleted = true;
                    deletedAt = payload.deletedAt;
                  } else if (isDeleted && !('deletedAt' in payload)) {
                    isDeleted = false;
                    deletedAt = null;
                  }
                }

                driveRecords.set(recId, {
                  recordId: recId,
                  ownerUid:
                    (typeof payload.ownerId === 'string' && payload.ownerId.trim()) ||
                    existing?.ownerUid ||
                    actorUid,
                  revision: existing ? Math.max(existing.revision, resultingRev) : resultingRev,
                  seqNo: existing ? Math.max(existing.seqNo, seqNo) : seqNo,
                  isDeleted,
                  deletedAt,
                  updatedAt: timestamp,
                  data: nextData,
                });
                coveredStage2RecordKeys.add(`${target.collectionName}::${recId}`);
              }
            }

            const report = await reconcileRecordMap({
              collectionName: target.collectionName,
              fallbackOwnerUid: target.ownerUid,
              driveRecords,
              isSingletonCollection: WORKSPACE_SINGLETON_MODULES.has(target.collectionName),
              sourceKind: target.isShared ? 'stage2_shared' : 'stage2_parquet_jsonl',
              manifestFileId: target.manifestFileId,
            });
            const mergedSkipReasons: Record<string, number> = {
              ...rowSkipReasons,
              ...(report.diagnostics?.skipReasons || {}),
            };
            report.diagnostics = {
              filesDiscovered,
              filesDownloaded,
              filesDecoded,
              filesSkipped,
              insertedCount: report.diagnostics?.insertedCount ?? 0,
              updatedCount: report.diagnostics?.updatedCount ?? 0,
              skipReasons: mergedSkipReasons,
              finalPgRecordCount: report.diagnostics?.finalPgRecordCount ?? 0,
            };
            console.info(
              '[stage2-drive-pull]',
              JSON.stringify({
                workspaceId,
                pullId,
                ownerUid: target.ownerUid,
                collection: target.collectionName,
                applyMode,
                filesDiscoveredCount: filesDiscovered.length,
                filesDownloadedCount: filesDownloaded.length,
                filesDecoded,
                filesSkipped,
                mergedDriveRecords: driveRecords.size,
                insertedCount: report.diagnostics.insertedCount,
                updatedCount: report.diagnostics.updatedCount,
                skipReasons: mergedSkipReasons,
                finalPgRecordCount: report.diagnostics.finalPgRecordCount,
              })
            );
            result.collections.push(report);
          } catch (err) {
            failedStage2Modules.add(target.collectionName);
            const safeMsg = redactSecretsForLog(err instanceof Error ? err.message : String(err));
            if (err instanceof Stage2DriveAuthError || /\b401\b|expired|revoked/i.test(safeMsg)) {
              result.reconnectRequired = true;
              result.errorCode = 'DRIVE_RECONNECT_REQUIRED';
            }
            result.errors.push({
              ownerUid: target.ownerUid,
              collection: target.collectionName,
              error: safeMsg,
            });
            result.collections.push({
              ownerUid: target.ownerUid,
              collection: target.collectionName,
              source: target.isShared ? 'stage2_shared' : 'stage2_parquet_jsonl',
              manifestFileId: target.manifestFileId,
              checkedCount: 0,
              restoredCount: 0,
              skippedIdenticalCount: 0,
              preservedPostgresCount: 0,
              conflictCount: 0,
              tombstonesPreservedCount: 0,
              error: safeMsg,
            });
          }
        }

        // 3. Optional Stage 1 Legacy Drive Archive Fallback Recovery (Admin only)
        if (
          canTryLegacyWithoutStage2 &&
          options.loadStage1ArchiveSnapshot &&
          !result.reconnectRequired &&
          failedStage2Modules.size === 0
        ) {
          try {
            const stage1 = await options.loadStage1ArchiveSnapshot(workspaceId);
            if (stage1 && stage1.snapshot) {
              result.stage1FallbackUsed = true;
              result.stage1ArchiveId = stage1.archiveId ?? verifiedArchive?.archiveId ?? null;
              result.stage1CollectionFallbackUsed = Boolean(stage1.collectionFallbackUsed);
              result.stage1VerifiedFilesCount = stage1.verifiedFilesCount ?? 0;
              const snap = stage1.snapshot as Record<string, unknown>;
              const tombstoneByKey = new Map<
                string,
                { deletedAt: string; revision: number; seqNo: number }
              >();
              for (const t of stage1.tombstones || []) {
                tombstoneByKey.set(`${t.module}::${t.recordId}`, {
                  deletedAt: t.deletedAt || checkedAt,
                  revision: Math.max(1, Number(t.revision || 1)),
                  seqNo: Math.max(0, Number(t.seqNo || 0)),
                });
              }

              const stage1Modules = new Map<string, Map<string, ReconstructedDriveRecord>>();
              const pushStage1Item = (
                moduleName: string,
                recordId: string,
                itemData: Record<string, unknown>,
                isDeleted = false,
                deletedAt: string | null = null,
                revision = 1
              ) => {
                if (
                  !recordId ||
                  failedStage2Modules.has(moduleName) ||
                  coveredStage2RecordKeys.has(`${moduleName}::${recordId}`)
                ) {
                  return;
                }
                let modMap = stage1Modules.get(moduleName);
                if (!modMap) {
                  modMap = new Map();
                  stage1Modules.set(moduleName, modMap);
                }
                const ownerUid =
                  (typeof itemData.ownerId === 'string' && itemData.ownerId.trim()) ||
                  (typeof itemData.ownerUid === 'string' && itemData.ownerUid.trim()) ||
                  params.actorUid;
                const tomb = tombstoneByKey.get(`${moduleName}::${recordId}`);
                const effectiveDeleted = isDeleted || Boolean(tomb);
                const effectiveDeletedAt = deletedAt || tomb?.deletedAt || null;
                const effectiveRev = Math.max(
                  1,
                  revision,
                  Number(itemData.revision || 1),
                  tomb?.revision || 1
                );
                modMap.set(recordId, {
                  recordId,
                  ownerUid,
                  revision: effectiveRev,
                  seqNo: stage1.watermarkSeq || 0,
                  isDeleted: effectiveDeleted,
                  deletedAt: effectiveDeletedAt,
                  updatedAt:
                    typeof itemData.updatedAt === 'string' && itemData.updatedAt
                      ? itemData.updatedAt
                      : checkedAt,
                  data: itemData,
                });
              };

              if (snap.workspace && typeof snap.workspace === 'object') {
                pushStage1Item(
                  'workspace',
                  workspaceId,
                  snap.workspace as Record<string, unknown>
                );
              }
              if (snap.teamSettings && typeof snap.teamSettings === 'object') {
                pushStage1Item(
                  'teamSettings',
                  workspaceId,
                  snap.teamSettings as Record<string, unknown>
                );
              }
              for (const roleRaw of stage1.customRoles || []) {
                const roleItem = roleRaw as Record<string, unknown>;
                const rid = typeof roleItem.id === 'string' ? roleItem.id : '';
                if (rid) pushStage1Item('customRoles', rid, roleItem);
              }
              for (const modName of STAGE1_ARRAY_MODULES) {
                const list = Array.isArray(snap[modName])
                  ? (snap[modName] as Array<Record<string, unknown>>)
                  : [];
                for (const item of list) {
                  const rawId =
                    typeof item?.id === 'string' && item.id.trim()
                      ? item.id.trim()
                      : modName === 'crmHistory' &&
                          typeof item?.eventKey === 'string' &&
                          item.eventKey.trim()
                        ? item.eventKey.trim()
                        : '';
                  if (!rawId) continue;
                  const delAt = typeof item.deletedAt === 'string' ? item.deletedAt : null;
                  pushStage1Item(modName, rawId, item, Boolean(delAt), delAt);
                }
              }
              // Pure deleted tombstones that were removed from active arrays in Stage 1 snapshot
              for (const t of stage1.tombstones || []) {
                if (
                  failedStage2Modules.has(t.module) ||
                  coveredStage2RecordKeys.has(`${t.module}::${t.recordId}`)
                ) {
                  continue;
                }
                const modMap = stage1Modules.get(t.module);
                if (!modMap || !modMap.has(t.recordId)) {
                  pushStage1Item(
                    t.module,
                    t.recordId,
                    { id: t.recordId, deletedAt: t.deletedAt || checkedAt },
                    true,
                    t.deletedAt || checkedAt,
                    t.revision || 1
                  );
                }
              }

              for (const [modName, driveRecords] of stage1Modules.entries()) {
                result.collectionsChecked += 1;
                const report = await reconcileRecordMap({
                  collectionName: modName,
                  fallbackOwnerUid: params.actorUid,
                  driveRecords,
                  isSingletonCollection: WORKSPACE_SINGLETON_MODULES.has(modName),
                  includeAllOwnersInPgOnly: true,
                  sourceKind: stage1.source,
                });
                result.collections.push(report);
              }
            }
          } catch (s1Err) {
            const safeMsg = redactSecretsForLog(s1Err instanceof Error ? s1Err.message : String(s1Err));
            if (s1Err instanceof Stage1RecoveryError) {
              result.missingFiles.push(...s1Err.missingFiles);
              result.checksumFailures.push(...s1Err.checksumFailures);
              result.folderIdentityErrors.push(...s1Err.folderIdentityErrors);
              if (result.restoredCount === 0 && !result.errorCode) {
                result.errorCode = s1Err.code;
                result.errorMessage = safeMsg;
              }
            } else if (s1Err instanceof Stage1TransportResolutionError) {
              if (s1Err.category === 'missing_files') {
                result.missingFiles.push(String(s1Err.details?.missingPath || safeMsg));
              } else {
                result.folderIdentityErrors.push(safeMsg);
              }
              if (result.restoredCount === 0 && !result.errorCode) {
                result.errorCode = s1Err.code;
                result.errorMessage = safeMsg;
              }
            } else if (s1Err instanceof DriveIdentityError) {
              result.folderIdentityErrors.push(safeMsg);
              if (result.restoredCount === 0 && !result.errorCode) {
                result.errorCode = s1Err.code;
                result.errorMessage = safeMsg;
              }
            } else if (result.restoredCount === 0 && !result.errorCode) {
              result.errorCode = 'STAGE1_RECOVERY_FAILED';
              result.errorMessage = safeMsg;
            }
            result.errors.push({
              ownerUid: params.actorUid,
              collection: '_stage1_archive',
              error: safeMsg,
            });
          }
        }

        const missingExpectedStage1Archive =
          isAdmin &&
          params.includeLegacyStage1 !== false &&
          result.verifiedArchiveExists &&
          !result.stage1FallbackUsed &&
          result.errors.length === 0;
        if (missingExpectedStage1Archive) {
          const msg = `PostgreSQL records a verified historical Stage 1 archive (${verifiedArchive!.archiveId}, ${verifiedArchive!.recordCount} records), but it was not recovered from Google Drive.`;
          result.folderIdentityErrors.push(msg);
          result.errors.push({
            ownerUid: params.actorUid,
            collection: '_stage1_archive',
            error: msg,
          });
          if (result.restoredCount === 0 && !result.errorCode) {
            result.errorCode = 'STAGE1_ARCHIVE_UNRECOVERED';
            result.errorMessage = msg;
          }
        }

        result.upToDate =
          result.restoredCount === 0 &&
          result.conflictCount === 0 &&
          result.errors.length === 0 &&
          result.missingFiles.length === 0 &&
          result.checksumFailures.length === 0 &&
          result.folderIdentityErrors.length === 0 &&
          !(
            result.verifiedArchiveExists &&
            !result.stage1FallbackUsed &&
            params.includeLegacyStage1 !== false
          );

        console.info(
          '[stage2-drive-pull-summary]',
          JSON.stringify({
            workspaceId,
            pullId,
            applyMode,
            scope: result.scope,
            collectionsChecked: result.collectionsChecked,
            restoredCount: result.restoredCount,
            skippedIdenticalCount: result.skippedIdenticalCount,
            preservedPostgresCount: result.preservedPostgresCount,
            conflictCount: result.conflictCount,
            tombstonesPreservedCount: result.tombstonesPreservedCount,
            errorCount: result.errors.length,
            upToDate: result.upToDate,
          })
        );

        if (
          applyMode === 'apply' &&
          isAdmin &&
          result.restoredCount > 0 &&
          result.errors.length === 0
        ) {
          const opsCheck = await options.executor.query<{ unsynced_cnt: string | number }>(
            `SELECT COUNT(*) AS unsynced_cnt
             FROM sync_operations
             WHERE workspace_id = $1
               AND COALESCE(drive_sync_status, 'pending') <> 'synced'`,
            [workspaceId]
          );
          if (Number(opsCheck.rows[0]?.unsynced_cnt ?? 0) === 0) {
            await options.executor.query(
              `UPDATE sync_workspace_state
               SET drive_last_synced_seq = GREATEST(drive_last_synced_seq, last_accepted_seq_no),
                   drive_sync_status = CASE
                     WHEN drive_sync_status IN ('pending', 'idle') THEN 'synced'
                     ELSE drive_sync_status
                   END,
                   updated_at = NOW()
               WHERE workspace_id = $1`,
              [workspaceId]
            );
          }
        }

        await finalizeAudit(
          result.errors.length > 0 ? 'completed_with_errors' : 'completed',
          result.errors[0]?.error ?? null
        );
        return result;
      });

      if (!lockOutcome.acquired || !lockOutcome.result) {
        return emptyResult({
          errorCode: 'PULL_IN_PROGRESS',
          errorMessage: 'Another Google Drive operation is already running for this workspace. Please retry in a moment.',
        });
      }
      return lockOutcome.result;
    },

    async reconcileFromDrive(params: {
      workspaceId: string;
      applyMode?: 'preview' | 'fill_missing';
      actorUid: string;
    }): Promise<Stage2ReconcileDiff> {
      const pull = await this.pullFromGoogleDrive({
        workspaceId: params.workspaceId,
        actorUid: params.actorUid,
        actorRole: 'company_admin',
        isMaster: false,
        applyMode: params.applyMode === 'fill_missing' ? 'apply' : 'preview',
      });
      if (pull.errorCode && pull.errors.length > 0 && pull.collectionsChecked === 0) {
        throw new Error(pull.errorMessage || pull.errors[0]!.error);
      }
      return {
        workspaceId: pull.workspaceId,
        applyMode: params.applyMode ?? 'preview',
        checkedAt: pull.checkedAt,
        collectionsChecked: pull.collectionsChecked,
        onlyInDrive: pull.onlyInDrive,
        onlyInPostgres: pull.onlyInPostgres,
        newerInDrive: pull.newerInDrive,
        newerInPostgres: pull.newerInPostgres,
        matchedCount: pull.skippedIdenticalCount,
        restoredCount: pull.restoredCount,
        errors: pull.errors,
      };
    },

    getSchedulerTelemetry(): Stage2SchedulerTelemetry {
      return {
        schedulerActive: pollerTimer !== null,
        runningCycle,
        pollIntervalMs,
        idlePersistenceMs: defaultIdleCacheReleaseMs,
        pendingIdleTimersCount: idleTimers.size,
        lastCycleStartedAt,
        lastCycleSucceededAt,
        lastCycleFailedAt,
        lastCycleErrorCode,
        autoCacheEvictionEnabled,
        lastCacheReleaseFailedAt,
        lastCacheReleaseErrorCode,
      };
    },

    isAutoCacheEvictionEnabled(): boolean {
      return autoCacheEvictionEnabled;
    },

    async listWorkspacesEligibleForCacheRelease(
      limit = 20,
      idleMs = defaultIdleCacheReleaseMs
    ): Promise<string[]> {
      const cutoffIso = new Date(nowMs() - Math.max(1, idleMs)).toISOString();
      const res = await options.executor.query<{ workspace_id: string }>(
        `SELECT s.workspace_id
         FROM sync_workspace_state s
         INNER JOIN workspace_drive_connections c ON c.workspace_id = s.workspace_id
         WHERE c.connection_status IN ('ready', 'connected')
           AND s.drive_sync_status = 'synced'
           AND COALESCE(s.archival_status, 'idle') = 'idle'
           AND COALESCE(s.hydration_status, 'idle') IN ('idle', 'complete')
           AND s.last_accepted_seq_no > 0
           AND s.drive_last_synced_seq >= s.last_accepted_seq_no
           AND s.last_verified_at IS NOT NULL
           AND s.last_accepted_change_at IS NOT NULL
           AND GREATEST(s.last_accepted_change_at, COALESCE(s.last_hydrated_at, s.last_accepted_change_at)) <= $1::timestamptz
         ORDER BY GREATEST(s.last_accepted_change_at, COALESCE(s.last_hydrated_at, s.last_accepted_change_at)) ASC
         LIMIT $2`,
        [cutoffIso, Math.max(1, Math.min(100, limit))]
      );
      return res.rows.map((r) => String(r.workspace_id));
    },

    async releaseInactiveSyncedCache(params: {
      workspaceId: string;
      idleMs?: number;
      verifyDriveFiles?: boolean;
    }): Promise<CacheReleaseResult> {
      const { workspaceId } = params;
      const effectiveIdleMs = Math.max(1, params.idleMs ?? defaultIdleCacheReleaseMs);
      const shouldVerifyDrive = params.verifyDriveFiles !== false;

      const isCanonicalDriveId = (
        value: string | null | undefined,
        ownerUid: string
      ): value is string => {
        if (!value || typeof value !== 'string') return false;
        const trimmed = value.trim();
        if (!trimmed || trimmed.includes('/') || /\s/.test(trimmed)) return false;
        if (trimmed === workspaceId || trimmed === ownerUid) return false;
        if (/^(fake|mock|placeholder|synthetic|temp)_/i.test(trimmed)) return false;
        return true;
      };

      const checkDbEligibility = async (
        runner: { query: PostgresExecutor['query'] },
        lockForUpdate: boolean
      ): Promise<
        | {
            ok: false;
            result: CacheReleaseResult;
          }
        | {
            ok: true;
            lastSynced: number;
            lastAccepted: number;
            requiredCols: WorkspaceDriveCollectionSyncRecord[];
            requiredKeys: string[];
          }
      > => {
        const stateRes = await runner.query<{
          drive_sync_status: string;
          archival_status: string;
          hydration_status: string | null;
          last_accepted_seq_no: string | number;
          drive_last_synced_seq: string | number;
          last_accepted_change_at: Date | string | null;
          last_hydrated_at: Date | string | null;
          last_verified_at: Date | string | null;
        }>(
          `SELECT drive_sync_status, archival_status, hydration_status,
                  last_accepted_seq_no, drive_last_synced_seq,
                  last_accepted_change_at, last_hydrated_at, last_verified_at
           FROM sync_workspace_state
           WHERE workspace_id = $1${lockForUpdate ? ' FOR UPDATE' : ''}`,
          [workspaceId]
        );
        const state = stateRes.rows[0];
        if (!state) {
          return {
            ok: false,
            result: { released: false, workspaceId, releasedOpsCount: 0, releasedRecordsCount: 0, reason: 'no_state' },
          };
        }
        if (state.archival_status === 'cache_released') {
          return {
            ok: false,
            result: { released: false, workspaceId, releasedOpsCount: 0, releasedRecordsCount: 0, reason: 'already_released' },
          };
        }
        const hydrationStatus = state.hydration_status || 'idle';
        if (hydrationStatus === 'pending' || hydrationStatus === 'partial' || hydrationStatus === 'failed') {
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'hydration_incomplete',
              detail: `Workspace hydration status is '${hydrationStatus}'.`,
            },
          };
        }
        if (state.drive_sync_status !== 'synced' || !state.last_verified_at) {
          return {
            ok: false,
            result: { released: false, workspaceId, releasedOpsCount: 0, releasedRecordsCount: 0, reason: 'not_verified_synced' },
          };
        }
        const lastAccepted = Number(state.last_accepted_seq_no || 0);
        const lastSynced = Number(state.drive_last_synced_seq || 0);
        if (lastAccepted <= 0 || lastSynced < lastAccepted) {
          return {
            ok: false,
            result: { released: false, workspaceId, releasedOpsCount: 0, releasedRecordsCount: 0, reason: 'unsynced_seq' },
          };
        }
        const lastChangeMs = state.last_accepted_change_at
          ? new Date(state.last_accepted_change_at).getTime()
          : NaN;
        const lastHydratedMs = state.last_hydrated_at
          ? new Date(state.last_hydrated_at).getTime()
          : 0;
        const effectiveLastActivityMs = Number.isFinite(lastChangeMs)
          ? Math.max(lastChangeMs, Number.isFinite(lastHydratedMs) ? lastHydratedMs : 0)
          : NaN;
        if (!Number.isFinite(effectiveLastActivityMs) || nowMs() - effectiveLastActivityMs < effectiveIdleMs) {
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: lastHydratedMs > lastChangeMs ? 'restoration_cooldown_active' : 'not_idle_long_enough',
            },
          };
        }

        // Never release if ANY operation is pending, syncing, failed, unverified, or above watermark
        const unsyncedOpsRes = await runner.query<{ cnt: string | number; bad_status: string | null }>(
          `SELECT COUNT(*)::int AS cnt,
                  MIN(CASE
                    WHEN COALESCE(drive_sync_status, 'pending') <> 'synced' THEN COALESCE(drive_sync_status, 'pending')
                    WHEN drive_verified_at IS NULL THEN 'unverified'
                    WHEN seq_no > $2 THEN 'above_watermark'
                    ELSE NULL
                  END) AS bad_status
           FROM sync_operations
           WHERE workspace_id = $1
             AND (
               COALESCE(drive_sync_status, 'pending') <> 'synced'
               OR drive_verified_at IS NULL
               OR seq_no > $2
             )`,
          [workspaceId, lastSynced]
        );
        if (Number(unsyncedOpsRes.rows[0]?.cnt ?? 0) > 0) {
          const badStatus = unsyncedOpsRes.rows[0]?.bad_status || 'unsynced';
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'unsynced_operations_present',
              detail: `Found unsynced or unverified operations (${badStatus}).`,
            },
          };
        }

        // Never release if ANY sync_records row is newer than the verified watermark
        const newerRecsRes = await runner.query<{ cnt: string | number }>(
          `SELECT COUNT(*)::int AS cnt
           FROM sync_records
           WHERE workspace_id = $1 AND last_seq_no > $2`,
          [workspaceId, lastSynced]
        );
        if (Number(newerRecsRes.rows[0]?.cnt ?? 0) > 0) {
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'records_newer_than_watermark',
            },
          };
        }

        // Resolve fallback admin owner for workspace singleton modules using the active runner/tx
        // (never call options.repository inside a transaction callback to avoid single-connection deadlocks)
        const connRes = await runner.query<{
          connection_status: string;
          connected_by_user_id: string | null;
        }>(
          `SELECT connection_status, connected_by_user_id
           FROM workspace_drive_connections
           WHERE workspace_id = $1`,
          [workspaceId]
        );
        const connRow = connRes.rows[0];
        if (!connRow || (connRow.connection_status !== 'ready' && connRow.connection_status !== 'connected')) {
          return {
            ok: false,
            result: { released: false, workspaceId, releasedOpsCount: 0, releasedRecordsCount: 0, reason: 'drive_connection_not_ready' },
          };
        }
        const memberFoldersRes = await runner.query<{
          user_id: string;
          member_role: string;
          crm_folder_id: string | null;
        }>(
          `SELECT user_id, member_role, crm_folder_id
           FROM workspace_member_drive_folders
           WHERE workspace_id = $1 AND access_status <> 'revoked'`,
          [workspaceId]
        );
        const memberByUid = new Map(memberFoldersRes.rows.map((m) => [String(m.user_id), m]));
        const fallbackAdminUid =
          (connRow.connected_by_user_id && memberByUid.get(String(connRow.connected_by_user_id))?.user_id) ||
          memberFoldersRes.rows.find((m) => m.member_role === 'company_admin' && m.crm_folder_id)?.user_id ||
          '';

        // Build complete required collection set from collection registry + sync_records + sync_operations
        const colSyncRowsRes = await runner.query<Record<string, unknown>>(
          `SELECT * FROM workspace_drive_collection_sync WHERE workspace_id = $1`,
          [workspaceId]
        );
        const colSyncByKey = new Map<string, WorkspaceDriveCollectionSyncRecord>();
        for (const r of colSyncRowsRes.rows) {
          const ownerUid = String(r.owner_uid || '');
          const collectionName = String(r.collection_name || '');
          if (!ownerUid || !collectionName) continue;
          colSyncByKey.set(`${ownerUid}::${collectionName}`, {
            workspaceId: String(r.workspace_id || workspaceId),
            ownerUid,
            collectionName,
            collectionFolderId: r.collection_folder_id ? String(r.collection_folder_id) : null,
            snapshotsFolderId: r.snapshots_folder_id ? String(r.snapshots_folder_id) : null,
            journalFolderId: r.journal_folder_id ? String(r.journal_folder_id) : null,
            manifestFileId: r.manifest_file_id ? String(r.manifest_file_id) : null,
            schemaFileId: r.schema_file_id ? String(r.schema_file_id) : null,
            latestSnapshotFileId: r.latest_snapshot_file_id ? String(r.latest_snapshot_file_id) : null,
            latestSnapshotFilename: r.latest_snapshot_filename ? String(r.latest_snapshot_filename) : null,
            latestSnapshotVersion: Number(r.latest_snapshot_version || 0),
            latestSnapshotSha256: r.latest_snapshot_sha256 ? String(r.latest_snapshot_sha256) : null,
            latestSnapshotCodec: r.latest_snapshot_codec ? String(r.latest_snapshot_codec) : null,
            latestRecordCount: Number(r.latest_record_count || 0),
            previousSnapshots: Array.isArray(r.previous_snapshots_json)
              ? (r.previous_snapshots_json as WorkspaceDriveCollectionSyncRecord['previousSnapshots'])
              : [],
            journalFileId: r.journal_file_id ? String(r.journal_file_id) : null,
            lastSyncedSeq: Number(r.last_synced_seq || 0),
            schemaVersion: Number(r.schema_version || 1),
            syncStatus: String(r.sync_status || 'pending') as WorkspaceDriveCollectionSyncRecord['syncStatus'],
            attemptCount: Number(r.attempt_count || 0),
            nextRetryAt: r.next_retry_at ? new Date(String(r.next_retry_at)).toISOString() : null,
            lastError: r.last_error ? String(r.last_error) : null,
            lastVerifiedAt: r.last_verified_at ? new Date(String(r.last_verified_at)).toISOString() : null,
            updatedAt: r.updated_at ? new Date(String(r.updated_at)).toISOString() : new Date(nowMs()).toISOString(),
          });
        }

        const recAggRes = await runner.query<{
          owner_uid: string | null;
          module: string;
          max_seq: string | number | null;
        }>(
          `SELECT owner_uid, module, MAX(last_seq_no) AS max_seq
           FROM sync_records
           WHERE workspace_id = $1
           GROUP BY owner_uid, module`,
          [workspaceId]
        );
        const opAggRes = await runner.query<{
          actor_uid: string | null;
          module: string;
          max_seq: string | number | null;
        }>(
          `SELECT actor_uid, module, MAX(seq_no) AS max_seq
           FROM sync_operations
           WHERE workspace_id = $1
           GROUP BY actor_uid, module`,
          [workspaceId]
        );

        const requiredMaxSeqByKey = new Map<string, number>();
        for (const key of colSyncByKey.keys()) {
          requiredMaxSeqByKey.set(key, 0);
        }
        const mergeRequiredKey = (rawOwner: string | null, rawModule: string, seq: number) => {
          const mod = String(rawModule || '').trim();
          if (!mod) return;
          const cleanOwner = rawOwner ? String(rawOwner).trim() : '';
          const resolvedOwner =
            cleanOwner || (WORKSPACE_SINGLETON_MODULES.has(mod) ? fallbackAdminUid : '');
          if (!resolvedOwner) {
            requiredMaxSeqByKey.set(`__missing_owner__::${mod}`, Math.max(requiredMaxSeqByKey.get(`__missing_owner__::${mod}`) ?? 0, seq));
            return;
          }
          const k = `${resolvedOwner}::${mod}`;
          requiredMaxSeqByKey.set(k, Math.max(requiredMaxSeqByKey.get(k) ?? 0, seq));
        };

        for (const r of recAggRes.rows) {
          mergeRequiredKey(r.owner_uid, r.module, Number(r.max_seq || 0));
        }
        for (const o of opAggRes.rows) {
          // Only add operation actor keys when no collection_sync already tracks this module under an owner
          const mod = String(o.module || '').trim();
          if (!mod) continue;
          const hasExistingModForSameSeq = Array.from(colSyncByKey.values()).some(
            (c) => c.collectionName === mod && c.lastSyncedSeq >= Number(o.max_seq || 0)
          );
          if (!hasExistingModForSameSeq) {
            mergeRequiredKey(o.actor_uid, mod, Number(o.max_seq || 0));
          }
        }

        // Authoritative secondary registries: catch collections missing from ALL THREE of
        // workspace_drive_collection_sync, sync_records, and sync_operations.
        const driveFilesRes = await runner.query<{
          owner_uid: string;
          source_category: string;
        }>(
          `SELECT DISTINCT owner_uid, source_category
           FROM workspace_drive_files
           WHERE workspace_id = $1
             AND (
               source_category LIKE 'crm_manifest_%'
               OR source_category LIKE 'crm_parquet_%'
               OR source_category LIKE 'crm_journal_%'
               OR source_category LIKE 'crm_schema_%'
             )`,
          [workspaceId]
        );
        for (const df of driveFilesRes.rows) {
          const cat = String(df.source_category || '');
          const mod = cat.replace(/^crm_(manifest|parquet|journal|schema)_/, '').trim();
          if (mod) {
            mergeRequiredKey(df.owner_uid, mod, 0);
          }
        }

        const prevTasksRes = await runner.query<{
          owner_uid: string;
          collection_name: string;
        }>(
          `SELECT owner_uid, collection_name
           FROM workspace_drive_restoration_tasks
           WHERE workspace_id = $1`,
          [workspaceId]
        );
        for (const pt of prevTasksRes.rows) {
          mergeRequiredKey(pt.owner_uid, pt.collection_name, 0);
        }

        const folderIdsRes = await runner.query<{
          owner_uid: string | null;
          folder_key: string;
        }>(
          `SELECT owner_uid, folder_key
           FROM workspace_drive_folder_identities
           WHERE workspace_id = $1
             AND folder_key LIKE 'member:%:crm:%'`,
          [workspaceId]
        );
        for (const fi of folderIdsRes.rows) {
          const m = String(fi.folder_key || '').match(/^member:([^:]+):crm:(.+)$/);
          if (!m) continue;
          const uid = fi.owner_uid ? String(fi.owner_uid) : m[1];
          const mod = m[2].trim();
          if (!mod || mod === 'OtherCollections') continue;
          mergeRequiredKey(uid, mod, 0);
        }

        if (requiredMaxSeqByKey.size === 0) {
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'no_verified_drive_snapshot',
              detail: 'No tracked collections exist for this workspace.',
            },
          };
        }

        const missingCollections: string[] = [];
        const unverifiedCollections: string[] = [];
        const requiredCols: WorkspaceDriveCollectionSyncRecord[] = [];

        for (const [key, reqMaxSeq] of requiredMaxSeqByKey.entries()) {
          const col = colSyncByKey.get(key);
          if (!col) {
            missingCollections.push(key);
            continue;
          }
          if (
            col.syncStatus !== 'synced' ||
            !col.lastVerifiedAt ||
            col.latestSnapshotVersion < 1 ||
            !col.latestSnapshotSha256 ||
            col.lastSyncedSeq < reqMaxSeq ||
            !isCanonicalDriveId(col.manifestFileId, col.ownerUid) ||
            !isCanonicalDriveId(col.latestSnapshotFileId, col.ownerUid) ||
            (col.journalFileId && !isCanonicalDriveId(col.journalFileId, col.ownerUid)) ||
            (col.schemaFileId && !isCanonicalDriveId(col.schemaFileId, col.ownerUid))
          ) {
            unverifiedCollections.push(key);
            continue;
          }
          requiredCols.push(col);
        }

        if (missingCollections.length > 0) {
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'missing_required_collection_snapshot',
              detail: `Missing Drive persistence metadata for ${missingCollections.length} collection(s).`,
              missingCollections,
            },
          };
        }
        if (unverifiedCollections.length > 0) {
          return {
            ok: false,
            result: {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'unverified_collections_present',
              detail: `${unverifiedCollections.length} collection(s) are pending, syncing, failed, unverified, or behind watermark.`,
              unverifiedCollections,
            },
          };
        }

        return {
          ok: true,
          lastSynced,
          lastAccepted,
          requiredCols,
          requiredKeys: Array.from(requiredMaxSeqByKey.keys()),
        };
      };

      const lockOutcome = await withWorkspaceLock(workspaceId, async () => {
        // Phase 1: DB pre-check without holding FOR UPDATE during Drive HTTP verification
        const preCheck = await checkDbEligibility(options.executor, false);
        if (!preCheck.ok) {
          return preCheck.result;
        }

        // Phase 1b: Cross-check authoritative Firestore drive_folders registry so a collection
        // omitted from ALL PostgreSQL tables still blocks premature cache release.
        if (options.identityRegistry) {
          const fsFolders = await options.identityRegistry
            .listWorkspaceFolderIdentities(workspaceId)
            .catch(() => null);
          if (fsFolders === null) {
            return {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'firestore_identity_registry_unavailable',
              detail: 'Unable to verify required collection set against authoritative Firestore drive_folders registry.',
            };
          }
          const knownKeys = new Set(preCheck.requiredKeys);
          const missingFromPg: string[] = [];
          for (const rec of fsFolders) {
            const m = String(rec.folderKey || '').match(/^member:([^:]+):crm:(.+)$/);
            if (!m) continue;
            const uid = rec.ownerUid || m[1];
            const mod = m[2].trim();
            if (!mod || mod === 'OtherCollections') continue;
            const key = `${uid}::${mod}`;
            if (!knownKeys.has(key)) {
              missingFromPg.push(key);
            }
          }
          if (missingFromPg.length > 0) {
            return {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'missing_required_collection_snapshot',
              detail: `Authoritative Firestore registry contains ${missingFromPg.length} collection(s) missing from PostgreSQL sync metadata.`,
              missingCollections: missingFromPg,
            };
          }
        }

        // Phase 2: Verify every required collection's manifest, snapshot, journal, and schema files on Google Drive
        if (shouldVerifyDrive) {
          let accessToken: string;
          try {
            const tok = await options.getAccessToken(workspaceId);
            accessToken = tok.accessToken;
          } catch (err) {
            return {
              released: false,
              workspaceId,
              releasedOpsCount: 0,
              releasedRecordsCount: 0,
              reason: 'drive_token_unavailable',
              detail: err instanceof Error ? err.message : String(err),
            };
          }

          const checkDriveNode = async (p: {
            fileId: string;
            ownerUid: string;
            expectedParentFolderId?: string | null;
            label: string;
          }): Promise<string | null> => {
            const meta = await driveGetMeta(accessToken, p.fileId);
            if (!meta || meta.trashed) {
              return `${p.label} is missing or trashed on Google Drive (${p.fileId}).`;
            }
            if (
              p.expectedParentFolderId &&
              Array.isArray(meta.parents) &&
              meta.parents.length > 0 &&
              !meta.parents.includes(p.expectedParentFolderId)
            ) {
              return `${p.label} is outside its expected parent folder.`;
            }
            if (meta.appProperties?.veyloWorkspaceId && meta.appProperties.veyloWorkspaceId !== workspaceId) {
              return `${p.label} workspace metadata mismatch.`;
            }
            if (meta.appProperties?.veyloOwnerUid && meta.appProperties.veyloOwnerUid !== p.ownerUid) {
              return `${p.label} owner metadata mismatch.`;
            }
            return null;
          };

          for (const col of preCheck.requiredCols) {
            const key = `${col.ownerUid}::${col.collectionName}`;
            const manifestErr = await checkDriveNode({
              fileId: col.manifestFileId!,
              ownerUid: col.ownerUid,
              expectedParentFolderId: col.collectionFolderId,
              label: `${key} manifest`,
            });
            if (manifestErr) {
              return {
                released: false,
                workspaceId,
                releasedOpsCount: 0,
                releasedRecordsCount: 0,
                reason: 'drive_file_missing_or_trashed',
                detail: manifestErr,
                unverifiedCollections: [key],
              };
            }

            const snapErr = await checkDriveNode({
              fileId: col.latestSnapshotFileId!,
              ownerUid: col.ownerUid,
              expectedParentFolderId: col.snapshotsFolderId,
              label: `${key} snapshot`,
            });
            if (snapErr) {
              return {
                released: false,
                workspaceId,
                releasedOpsCount: 0,
                releasedRecordsCount: 0,
                reason: 'drive_file_missing_or_trashed',
                detail: snapErr,
                unverifiedCollections: [key],
              };
            }

            if (col.journalFileId) {
              const jErr = await checkDriveNode({
                fileId: col.journalFileId,
                ownerUid: col.ownerUid,
                expectedParentFolderId: col.journalFolderId,
                label: `${key} journal`,
              });
              if (jErr) {
                return {
                  released: false,
                  workspaceId,
                  releasedOpsCount: 0,
                  releasedRecordsCount: 0,
                  reason: 'drive_file_missing_or_trashed',
                  detail: jErr,
                  unverifiedCollections: [key],
                };
              }
            }

            if (col.schemaFileId) {
              const sErr = await checkDriveNode({
                fileId: col.schemaFileId,
                ownerUid: col.ownerUid,
                expectedParentFolderId: col.collectionFolderId,
                label: `${key} schema`,
              });
              if (sErr) {
                return {
                  released: false,
                  workspaceId,
                  releasedOpsCount: 0,
                  releasedRecordsCount: 0,
                  reason: 'drive_file_missing_or_trashed',
                  detail: sErr,
                  unverifiedCollections: [key],
                };
              }
            }

            // Verify manifest JSON checksum & consistency with DB snapshot/journal pointers
            const manifestBuf = await driveDownloadBytes(accessToken, col.manifestFileId!);
            if (!manifestBuf) {
              return {
                released: false,
                workspaceId,
                releasedOpsCount: 0,
                releasedRecordsCount: 0,
                reason: 'manifest_verification_failed',
                detail: `Unable to read manifest bytes for ${key}.`,
                unverifiedCollections: [key],
              };
            }
            let manifest: Stage2CollectionManifest;
            try {
              manifest = JSON.parse(manifestBuf.toString('utf8')) as Stage2CollectionManifest;
            } catch {
              return {
                released: false,
                workspaceId,
                releasedOpsCount: 0,
                releasedRecordsCount: 0,
                reason: 'manifest_verification_failed',
                detail: `Invalid manifest JSON for ${key}.`,
                unverifiedCollections: [key],
              };
            }
            const { manifestChecksum, ...manifestBody } = manifest;
            if (!manifestChecksum || sha256Hex(JSON.stringify(manifestBody)) !== manifestChecksum) {
              return {
                released: false,
                workspaceId,
                releasedOpsCount: 0,
                releasedRecordsCount: 0,
                reason: 'manifest_verification_failed',
                detail: `Manifest checksum mismatch for ${key}.`,
                unverifiedCollections: [key],
              };
            }
            if (
              manifest.workspaceId !== workspaceId ||
              manifest.ownerUid !== col.ownerUid ||
              manifest.collection !== col.collectionName ||
              manifest.latestSnapshot?.driveFileId !== col.latestSnapshotFileId ||
              manifest.latestSnapshot?.sha256Checksum !== col.latestSnapshotSha256 ||
              (col.journalFileId && manifest.journal?.driveFileId !== col.journalFileId)
            ) {
              return {
                released: false,
                workspaceId,
                releasedOpsCount: 0,
                releasedRecordsCount: 0,
                reason: 'manifest_consistency_mismatch',
                detail: `Manifest pointers do not match PostgreSQL registry for ${key}.`,
                unverifiedCollections: [key],
              };
            }
          }
        }

        // Phase 3: Atomic FOR UPDATE recheck + cleanup + restoration task seeding
        return options.executor.transaction(async (tx) => {
          const finalCheck = await checkDbEligibility(tx, true);
          if (!finalCheck.ok) {
            return finalCheck.result;
          }

          const delOps = await tx.query(
            `DELETE FROM sync_operations
             WHERE workspace_id = $1
               AND seq_no <= $2
               AND drive_sync_status = 'synced'
               AND drive_verified_at IS NOT NULL`,
            [workspaceId, finalCheck.lastSynced]
          );
          const delRecs = await tx.query(
            `DELETE FROM sync_records
             WHERE workspace_id = $1
               AND last_seq_no <= $2`,
            [workspaceId, finalCheck.lastSynced]
          );

          // Seed per-(owner_uid, collection_name) pending restoration tasks for exact tracking
          for (const col of finalCheck.requiredCols) {
            await tx.query(
              `INSERT INTO workspace_drive_restoration_tasks (
                 workspace_id, owner_uid, collection_name, status,
                 restored_watermark, restored_count, last_error, verified_at, updated_at
               ) VALUES ($1, $2, $3, 'pending', 0, 0, NULL, NULL, NOW())
               ON CONFLICT (workspace_id, owner_uid, collection_name)
               DO UPDATE SET
                 status = 'pending',
                 restored_watermark = 0,
                 restored_count = 0,
                 last_error = NULL,
                 verified_at = NULL,
                 updated_at = NOW()`,
              [workspaceId, col.ownerUid, col.collectionName]
            );
          }

          // Mark cache released WITHOUT altering last_accepted_change_at or Drive watermarks
          await tx.query(
            `UPDATE sync_workspace_state
             SET archival_status = 'cache_released',
                 hydration_status = 'pending',
                 hydrated_watermark = 0,
                 hydration_last_error = NULL,
                 archive_due_at = NULL,
                 dirty_since_at = NULL,
                 updated_at = NOW()
             WHERE workspace_id = $1`,
            [workspaceId]
          );

          return {
            released: true,
            workspaceId,
            releasedOpsCount: delOps.rowCount ?? 0,
            releasedRecordsCount: delRecs.rowCount ?? 0,
            verifiedCollectionsCount: finalCheck.requiredCols.length,
          };
        });
      });

      if (!lockOutcome.acquired || !lockOutcome.result) {
        return { released: false, workspaceId, releasedOpsCount: 0, releasedRecordsCount: 0, reason: 'lock_busy' };
      }
      return lockOutcome.result;
    },

    async ensureWorkspaceHydratedFromDrive(params: {
      workspaceId: string;
      actorUid: string;
      actorRole?: string;
      isMaster?: boolean;
      forceRefresh?: boolean;
    }): Promise<WorkspaceHydrationResult> {
      const isAdmin =
        Boolean(params.isMaster) ||
        params.actorRole === 'master_admin' ||
        params.actorRole === 'company_admin';
      const nowIso = new Date(nowMs()).toISOString();

      const stateRes = await options.executor.query<{
        archival_status: string;
        hydration_status: string | null;
        drive_last_synced_seq: string | number | null;
      }>(
        `SELECT archival_status, hydration_status, drive_last_synced_seq
         FROM sync_workspace_state
         WHERE workspace_id = $1`,
        [params.workspaceId]
      );
      const stateRow = stateRes.rows[0];
      if (!stateRow) {
        return {
          wasCacheReleased: false,
          hydrated: false,
          scope: 'none',
          workspaceHydrationComplete: true,
          hydrationStatus: 'idle',
          restoredCount: 0,
          pendingTasksCount: 0,
          failedTasksCount: 0,
        };
      }

      const archivalStatus = stateRow.archival_status || 'idle';
      const hydrationStatus = (stateRow.hydration_status || 'idle') as WorkspaceHydrationResult['hydrationStatus'];
      const targetWatermark = Number(stateRow.drive_last_synced_seq || 0);
      const wasActuallyCacheReleased =
        archivalStatus === 'cache_released' ||
        hydrationStatus === 'pending' ||
        hydrationStatus === 'partial' ||
        hydrationStatus === 'failed';
      const needsHydration = Boolean(params.forceRefresh) || wasActuallyCacheReleased;

      if (!needsHydration) {
        return {
          wasCacheReleased: false,
          hydrated: false,
          scope: 'none',
          workspaceHydrationComplete: true,
          hydrationStatus,
          restoredCount: 0,
          pendingTasksCount: 0,
          failedTasksCount: 0,
        };
      }

      // If a Staff member whose own tasks are already restored returns again while workspace is partial,
      // skip redundant Drive downloads unless forceRefresh is explicitly requested.
      if (!isAdmin && !params.forceRefresh && hydrationStatus === 'partial') {
        const callerTasksRes = await options.executor.query<{
          owner_uid: string;
          status: string;
          verified_at: Date | string | null;
        }>(
          `SELECT owner_uid, status, verified_at
           FROM workspace_drive_restoration_tasks
           WHERE workspace_id = $1`,
          [params.workspaceId]
        );
        const myTasks = callerTasksRes.rows.filter((t) => t.owner_uid === params.actorUid);
        const myColSyncRes = await options.executor.query<{ cnt: string | number }>(
          `SELECT COUNT(*)::int AS cnt
           FROM workspace_drive_collection_sync
           WHERE workspace_id = $1 AND owner_uid = $2`,
          [params.workspaceId, params.actorUid]
        );
        const hasMyCols = Number(myColSyncRes.rows[0]?.cnt ?? 0) > 0;
        const allMineRestored =
          myTasks.length > 0 &&
          myTasks.every((t) => t.status === 'restored' && t.verified_at !== null);
        if (allMineRestored || (!hasMyCols && callerTasksRes.rows.length > 0)) {
          const pendingTasksCount = callerTasksRes.rows.filter((t) => t.status === 'pending').length;
          const failedTasksCount = callerTasksRes.rows.filter((t) => t.status === 'failed').length;
          return {
            wasCacheReleased: true,
            hydrated: true,
            scope: 'member_and_shared',
            workspaceHydrationComplete: false,
            hydrationStatus: 'partial',
            restoredCount: 0,
            pendingTasksCount,
            failedTasksCount,
          };
        }
      }

      const pull = await this.pullFromGoogleDrive({
        workspaceId: params.workspaceId,
        actorUid: params.actorUid,
        actorRole: isAdmin ? params.actorRole || 'company_admin' : 'company_staff',
        isMaster: Boolean(params.isMaster),
        applyMode: 'apply',
      });

      const hasGlobalFailure =
        Boolean(pull.errorCode) ||
        pull.errors.length > 0 ||
        pull.missingFiles.length > 0 ||
        pull.checksumFailures.length > 0 ||
        pull.folderIdentityErrors.length > 0;

      // Update per-collection restoration tasks strictly for collections actually checked by this scope
      const colSyncRes = await options.executor.query<{
        owner_uid: string;
        collection_name: string;
        last_synced_seq: string | number;
      }>(
        `SELECT owner_uid, collection_name, last_synced_seq
         FROM workspace_drive_collection_sync
         WHERE workspace_id = $1`,
        [params.workspaceId]
      );
      const colSyncSeqMap = new Map<string, number>();
      for (const r of colSyncRes.rows) {
        colSyncSeqMap.set(`${r.owner_uid}::${r.collection_name}`, Number(r.last_synced_seq || 0));
      }

      for (const colReport of pull.collections) {
        if (!isAdmin && colReport.ownerUid !== params.actorUid) continue;
        const watermark = colSyncSeqMap.get(`${colReport.ownerUid}::${colReport.collection}`) ?? targetWatermark;
        if (colReport.error) {
          await options.executor.query(
            `INSERT INTO workspace_drive_restoration_tasks (
               workspace_id, owner_uid, collection_name, status,
               restored_watermark, restored_count, last_error, verified_at, updated_at
             ) VALUES ($1, $2, $3, 'failed', 0, $4, $5, NULL, $6::timestamptz)
             ON CONFLICT (workspace_id, owner_uid, collection_name)
             DO UPDATE SET
               status = 'failed',
               restored_count = $4,
               last_error = $5,
               verified_at = NULL,
               updated_at = $6::timestamptz`,
            [
              params.workspaceId,
              colReport.ownerUid,
              colReport.collection,
              colReport.restoredCount,
              colReport.error.slice(0, 500),
              nowIso,
            ]
          );
        } else {
          await options.executor.query(
            `INSERT INTO workspace_drive_restoration_tasks (
               workspace_id, owner_uid, collection_name, status,
               restored_watermark, restored_count, last_error, verified_at, updated_at
             ) VALUES ($1, $2, $3, 'restored', $4, $5, NULL, $6::timestamptz, $6::timestamptz)
             ON CONFLICT (workspace_id, owner_uid, collection_name)
             DO UPDATE SET
               status = 'restored',
               restored_watermark = GREATEST(workspace_drive_restoration_tasks.restored_watermark, $4),
               restored_count = $5,
               last_error = NULL,
               verified_at = $6::timestamptz,
               updated_at = $6::timestamptz`,
            [
              params.workspaceId,
              colReport.ownerUid,
              colReport.collection,
              watermark,
              colReport.restoredCount,
              nowIso,
            ]
          );
        }
      }

      // Evaluate full workspace completion across ALL required tasks and collection sync rows
      const tasksAfterRes = await options.executor.query<{
        owner_uid: string;
        collection_name: string;
        status: string;
        verified_at: Date | string | null;
      }>(
        `SELECT owner_uid, collection_name, status, verified_at
         FROM workspace_drive_restoration_tasks
         WHERE workspace_id = $1`,
        [params.workspaceId]
      );
      const taskKeySet = new Set(tasksAfterRes.rows.map((t) => `${t.owner_uid}::${t.collection_name}`));
      let missingRequiredTaskCount = 0;
      for (const r of colSyncRes.rows) {
        if (!taskKeySet.has(`${r.owner_uid}::${r.collection_name}`)) {
          missingRequiredTaskCount += 1;
        }
      }
      const pendingTasksCount =
        tasksAfterRes.rows.filter((t) => t.status === 'pending').length + missingRequiredTaskCount;
      const failedTasksCount = tasksAfterRes.rows.filter((t) => t.status === 'failed').length;

      if (hasGlobalFailure) {
        const errCode =
          pull.errorCode ??
          (pull.missingFiles.length > 0
            ? 'DRIVE_MISSING_FILES'
            : pull.checksumFailures.length > 0
              ? 'DRIVE_CHECKSUM_MISMATCH'
              : pull.folderIdentityErrors.length > 0
                ? 'DRIVE_FOLDER_IDENTITY_ERROR'
                : 'DRIVE_HYDRATION_FAILED');
        const errMessage =
          pull.errorMessage ??
          pull.errors[0]?.error ??
          pull.missingFiles[0] ??
          pull.folderIdentityErrors[0] ??
          'Failed to restore workspace data from Google Drive.';

        await options.executor.query(
          `UPDATE sync_workspace_state
           SET archival_status = $4,
               hydration_status = 'failed',
               hydration_last_error = $2,
               updated_at = $3::timestamptz
           WHERE workspace_id = $1`,
          [
            params.workspaceId,
            errMessage.slice(0, 500),
            nowIso,
            wasActuallyCacheReleased ? 'cache_released' : archivalStatus,
          ]
        );
        console.info(
          '[stage2-drive-hydration]',
          JSON.stringify({
            workspaceId: params.workspaceId,
            scope: isAdmin ? 'workspace' : 'member_and_shared',
            hydrationStatus: 'failed',
            workspaceHydrationComplete: false,
            restoredCount: pull.restoredCount,
            errorCode: errCode,
          })
        );
        return {
          wasCacheReleased: wasActuallyCacheReleased,
          hydrated: false,
          scope: isAdmin ? 'workspace' : 'member_and_shared',
          workspaceHydrationComplete: false,
          hydrationStatus: 'failed',
          restoredCount: pull.restoredCount,
          pendingTasksCount,
          failedTasksCount: Math.max(failedTasksCount, 1),
          errorCode: errCode,
          errorMessage: errMessage,
        };
      }

      // Only mark full workspace hydration complete when Admin/authorized workspace scope succeeds
      // AND every required collection/member task is restored with zero pending/failed tasks.
      const allTasksRestored =
        pendingTasksCount === 0 &&
        failedTasksCount === 0 &&
        tasksAfterRes.rows.every((t) => t.status === 'restored' && t.verified_at !== null);

      const isWorkspaceComplete = isAdmin && allTasksRestored;

      if (isWorkspaceComplete) {
        const unsyncedAfterHydrateRes = await options.executor.query<{ cnt: string | number }>(
          `SELECT COUNT(*)::int AS cnt
           FROM sync_operations
           WHERE workspace_id = $1
             AND (COALESCE(drive_sync_status, 'pending') <> 'synced' OR drive_verified_at IS NULL)`,
          [params.workspaceId]
        );
        const allOpsVerified = Number(unsyncedAfterHydrateRes.rows[0]?.cnt ?? 0) === 0;
        if (allOpsVerified) {
          await options.executor.query(
            `UPDATE workspace_drive_collection_sync c
             SET last_synced_seq = GREATEST(
               c.last_synced_seq,
               COALESCE((
                 SELECT MAX(r.last_seq_no)
                 FROM sync_records r
                 WHERE r.workspace_id = c.workspace_id
                   AND r.owner_uid = c.owner_uid
                   AND r.module = c.collection_name
               ), 0)
             )
             WHERE c.workspace_id = $1
               AND c.sync_status = 'synced'
               AND c.last_verified_at IS NOT NULL`,
            [params.workspaceId]
          );
        }
        await options.executor.query(
          `UPDATE sync_workspace_state
           SET archival_status = 'idle',
               hydration_status = 'complete',
               drive_last_synced_seq = CASE
                 WHEN $4::boolean THEN GREATEST(drive_last_synced_seq, last_accepted_seq_no)
                 ELSE drive_last_synced_seq
               END,
               hydrated_watermark = CASE
                 WHEN $4::boolean THEN GREATEST(hydrated_watermark, last_accepted_seq_no, $2)
                 ELSE GREATEST(hydrated_watermark, $2)
               END,
               last_hydrated_at = $3::timestamptz,
               hydration_last_error = NULL,
               updated_at = $3::timestamptz
           WHERE workspace_id = $1`,
          [params.workspaceId, targetWatermark, nowIso, allOpsVerified]
        );
        console.info(
          '[stage2-drive-hydration]',
          JSON.stringify({
            workspaceId: params.workspaceId,
            scope: 'workspace',
            hydrationStatus: 'complete',
            workspaceHydrationComplete: true,
            restoredCount: pull.restoredCount,
            pendingTasksCount: 0,
            failedTasksCount: 0,
          })
        );
        return {
          wasCacheReleased: wasActuallyCacheReleased,
          hydrated: true,
          scope: 'workspace',
          workspaceHydrationComplete: true,
          hydrationStatus: 'complete',
          restoredCount: pull.restoredCount,
          pendingTasksCount: 0,
          failedTasksCount: 0,
        };
      }

      // Partial hydration (e.g., Staff-first return or incomplete collection set):
      // NEVER mark the whole workspace hydrated/idle!
      // Record last_hydrated_at for cooldown without faking last_accepted_change_at.
      await options.executor.query(
        `UPDATE sync_workspace_state
         SET archival_status = $3,
             hydration_status = 'partial',
             last_hydrated_at = $2::timestamptz,
             hydration_last_error = NULL,
             updated_at = $2::timestamptz
         WHERE workspace_id = $1`,
        [
          params.workspaceId,
          nowIso,
          wasActuallyCacheReleased ? 'cache_released' : archivalStatus,
        ]
      );
      console.info(
        '[stage2-drive-hydration]',
        JSON.stringify({
          workspaceId: params.workspaceId,
          scope: isAdmin ? 'workspace' : 'member_and_shared',
          hydrationStatus: 'partial',
          workspaceHydrationComplete: false,
          restoredCount: pull.restoredCount,
          pendingTasksCount,
          failedTasksCount,
        })
      );
      return {
        wasCacheReleased: wasActuallyCacheReleased,
        hydrated: true,
        scope: isAdmin ? 'workspace' : 'member_and_shared',
        workspaceHydrationComplete: false,
        hydrationStatus: 'partial',
        restoredCount: pull.restoredCount,
        pendingTasksCount,
        failedTasksCount,
      };
    },

    async runPendingSyncCycle(): Promise<Stage2DriveSyncResult[]> {
      if (runningCycle) return [];
      runningCycle = true;
      lastCycleStartedAt = new Date(nowMs()).toISOString();
      try {
        const wsIds = await this.listWorkspacesWithPendingDriveSync(20);
        const results: Stage2DriveSyncResult[] = [];
        for (const wsId of wsIds) {
          results.push(await this.syncWorkspaceNow({ workspaceId: wsId }));
        }
        // Automatically release verified temporary PG cache rows for genuinely inactive workspaces (default: 4h)
        // Gated strictly behind VEYLO_STAGE2_CACHE_EVICTION_ENABLED (default: OFF until controlled live verification passes).
        if (autoCacheEvictionEnabled) {
          const failedWsSet = new Set(
            results
              .filter((r) => Boolean(r.errorCode) || r.failedCollections.length > 0)
              .map((r) => r.workspaceId)
          );
          const idleWsIds = await this.listWorkspacesEligibleForCacheRelease(20);
          for (const wsId of idleWsIds) {
            if (failedWsSet.has(wsId)) continue;
            try {
              const rel = await this.releaseInactiveSyncedCache({ workspaceId: wsId });
              if (!rel.released) {
                const benignSkipReasons = new Set([
                  'lock_busy',
                  'already_released',
                  'hydration_incomplete',
                  'not_verified_synced',
                  'unsynced_seq',
                  'not_idle_long_enough',
                  'restoration_cooldown_active',
                  'unsynced_operations_present',
                  'records_newer_than_watermark',
                ]);
                if (!rel.reason || !benignSkipReasons.has(rel.reason)) {
                  lastCacheReleaseFailedAt = new Date(nowMs()).toISOString();
                  lastCacheReleaseErrorCode = sanitizeCycleErrorCode(rel.reason || 'CACHE_RELEASE_FAILED');
                  console.error(
                    `[stage2] Cache release skipped/failed for workspace ${wsId}: ${lastCacheReleaseErrorCode} (${redactSecretsForLog(rel.detail || '')})`
                  );
                }
              }
            } catch (relErr) {
              lastCacheReleaseFailedAt = new Date(nowMs()).toISOString();
              lastCacheReleaseErrorCode = sanitizeCycleErrorCode('CACHE_RELEASE_EXCEPTION');
              console.error(
                `[stage2] Cache release exception for workspace ${wsId}: ${redactSecretsForLog(relErr instanceof Error ? relErr.message : String(relErr))}`
              );
            }
          }
        }
        const firstFailure = results.find(
          (r) => Boolean(r.errorCode) || r.failedCollections.length > 0
        );
        const finishedAt = new Date(nowMs()).toISOString();
        if (firstFailure) {
          lastCycleFailedAt = finishedAt;
          lastCycleErrorCode = sanitizeCycleErrorCode(
            firstFailure.errorCode || 'COLLECTION_SYNC_FAILED'
          );
        } else {
          lastCycleSucceededAt = finishedAt;
          lastCycleErrorCode = null;
        }
        return results;
      } catch (err) {
        lastCycleFailedAt = new Date(nowMs()).toISOString();
        const errCode =
          err && typeof err === 'object' && 'code' in err && typeof (err as { code?: unknown }).code === 'string'
            ? (err as { code: string }).code
            : 'CYCLE_ERROR';
        lastCycleErrorCode = sanitizeCycleErrorCode(errCode);
        throw err;
      } finally {
        runningCycle = false;
      }
    },

    startBackgroundScheduler(): void {
      if (pollerTimer) return;
      pollerTimer = setInterval(() => {
        void this.runPendingSyncCycle().catch(() => undefined);
      }, pollIntervalMs);
      pollerTimer.unref?.();
    },

    stopBackgroundScheduler(): void {
      if (pollerTimer) {
        clearInterval(pollerTimer);
        pollerTimer = null;
      }
      for (const timer of idleTimers.values()) {
        clearTimeout(timer);
      }
      idleTimers.clear();
    },

    nudgeWorkspaceSync(workspaceId: string): void {
      if (!pollerTimer) return;
      const targetId = String(workspaceId || '').trim();
      if (!targetId) return;
      const existing = idleTimers.get(targetId);
      if (existing) {
        clearTimeout(existing);
      }
      const delayMs = Math.min(Math.max(1, defaultIdleCacheReleaseMs), 2_147_483_647);
      const timer = setTimeout(() => {
        idleTimers.delete(targetId);
        // Re-check authoritative PG inactivity (last_accepted_change_at) before automatic background sync
        void this.runPendingSyncCycle().catch(() => undefined);
      }, delayMs);
      timer.unref?.();
      idleTimers.set(targetId, timer);
    },
  };
}

export type Stage2DriveSyncEngine = ReturnType<typeof createStage2DriveSyncEngine>;
