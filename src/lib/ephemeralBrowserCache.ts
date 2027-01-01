import type {
  AttachmentOrphanRecoveryRecord,
  ByosMigrationState,
  ConflictCopyRecord,
  CrmFileLink,
  StorageProviderId,
  StorageQuotaStatus,
  SyncQueueOperation,
  WorkspaceBackupSnapshot,
} from '../types/crm';

/**
 * Pure in-memory, process/tab-scoped ephemeral cache.
 *
 * PostgreSQL is the sole operational relational database and Google Drive is
 * the canonical BYOS storage. This module MUST NEVER open IndexedDB, write to
 * localStorage/sessionStorage, initialize SQLite/PGlite, or act as a
 * persistent browser database. All maps below exist solely for transient
 * in-memory state within the current runtime session and vanish on reload.
 */

export const QUOTA_EXCEEDED_MESSAGE =
  'Your browser storage is running low. Connect your storage provider and synchronize your data before continuing to create more records.';

export const STORAGE_UNAVAILABLE_MESSAGE =
  'Temporary browser storage is unavailable or restricted in this session.';

export const CACHE_CORRUPTION_MESSAGE =
  'Some temporary workspace data appears incomplete or corrupted. Reload from PostgreSQL or reconnect your storage provider.';

export class LocalStorageQuotaError extends Error {
  readonly code = 'QUOTA_EXCEEDED';

  constructor(message = QUOTA_EXCEEDED_MESSAGE) {
    super(message);
    this.name = 'LocalStorageQuotaError';
  }
}

export class LocalStorageUnavailableError extends Error {
  readonly code = 'STORAGE_UNAVAILABLE';

  constructor(message = STORAGE_UNAVAILABLE_MESSAGE) {
    super(message);
    this.name = 'LocalStorageUnavailableError';
  }
}

export class CacheCorruptionError extends Error {
  readonly code = 'CACHE_CORRUPTED';
  readonly workspaceKey: string;

  constructor(message = CACHE_CORRUPTION_MESSAGE, workspaceKey = '') {
    super(message);
    this.name = 'CacheCorruptionError';
    this.workspaceKey = workspaceKey;
  }
}

export interface CachedWorkspaceRecord {
  workspaceKey: string;
  snapshot: WorkspaceBackupSnapshot;
  localRevision: number;
  syncedRevision: number;
  activeProviderId: StorageProviderId;
  remoteFileId?: string;
  remoteUpdatedAt?: string;
  dirty: boolean;
  updatedAt: string;
}

export interface LocalVaultFileRecord {
  id: string;
  workspaceKey?: string;
  name: string;
  mimeType: string;
  sizeBytes: number;
  uploadedAt: string;
  data: ArrayBuffer;
}

export interface PreviewBlobCacheEntry {
  cacheKey: string;
  workspaceKey: string;
  attachmentId: string;
  mimeType: string;
  sizeBytes: number;
  data: ArrayBuffer;
  cachedAtMs: number;
  expiresAtMs: number;
}

export interface StoredCrmHistoryRecord {
  id: string;
  workspaceKey: string;
  eventKey: string;
  entityKind: 'contact' | 'company' | 'deal' | 'activity' | 'quote' | 'team';
  entityId: string;
  entityLabel: string;
  action: string;
  actorUid?: string;
  actorName?: string;
  timestampIso: string | null;
  details?: string;
  stage?: string;
  outcome?: 'Won' | 'Lost' | 'Open';
  currencyCode?: string;
  value?: number;
}

export interface PartitionCacheEntry {
  cacheKey: string;
  workspaceKey: string;
  relativePath: string;
  content: string;
  versionToken?: string;
  cachedAt: string;
}

const MAX_MEMORY_FILE_CACHE_BYTES = 25 * 1024 * 1024;
const MAX_PREVIEW_CACHE_TOTAL_BYTES = 30 * 1024 * 1024;
const MAX_SINGLE_PREVIEW_CACHE_BYTES = 10 * 1024 * 1024;
const PREVIEW_CACHE_TTL_MS = 15 * 60 * 1000;
const QUOTA_PRESSURE_THRESHOLD = 0.95;

const workspaceMemoryMap = new Map<string, CachedWorkspaceRecord>();
const fileMemoryMap = new Map<string, LocalVaultFileRecord>();
const syncQueueMemoryMap = new Map<string, SyncQueueOperation>();
const conflictMemoryMap = new Map<string, ConflictCopyRecord>();
const localHandlesMemoryMap = new Map<string, FileSystemDirectoryHandle>();
const partitionCacheMemoryMap = new Map<string, PartitionCacheEntry>();
const orphanRecoveryMemoryMap = new Map<string, AttachmentOrphanRecoveryRecord>();
const previewBlobCacheMemoryMap = new Map<string, PreviewBlobCacheEntry>();
const migrationStateMemoryMap = new Map<string, ByosMigrationState>();
const crmHistoryMemoryMap = new Map<string, StoredCrmHistoryRecord[]>();

const workspaceWriteChains = new Map<string, Promise<unknown>>();
const workspaceSeqCounters = new Map<string, number>();
const inProcessMigrationLocks = new Map<string, { ownerId: string; expiresAtMs: number }>();

type QuotaListener = (status: StorageQuotaStatus) => void;
const quotaListeners = new Set<QuotaListener>();
let lastQuotaStatus: StorageQuotaStatus = { exceeded: false };

export interface EphemeralCacheTestOptions {
  simulateUnavailable?: boolean;
  simulateQuotaExceeded?: boolean;
  corruptedWorkspaceKeys?: string[];
  simulateEstimate?: { usage: number; quota: number } | null;
}

let testOptions: EphemeralCacheTestOptions = {};

export function setEphemeralCacheTestOptions(opts: EphemeralCacheTestOptions): void {
  testOptions = { ...opts };
}

export function resetEphemeralCacheTestState(): void {
  testOptions = {};
  workspaceMemoryMap.clear();
  fileMemoryMap.clear();
  syncQueueMemoryMap.clear();
  conflictMemoryMap.clear();
  localHandlesMemoryMap.clear();
  partitionCacheMemoryMap.clear();
  orphanRecoveryMemoryMap.clear();
  previewBlobCacheMemoryMap.clear();
  migrationStateMemoryMap.clear();
  crmHistoryMemoryMap.clear();
  workspaceWriteChains.clear();
  workspaceSeqCounters.clear();
  inProcessMigrationLocks.clear();
  lastQuotaStatus = { exceeded: false };
}

export function buildPartitionKey(workspaceId: string, uid?: string | null): string {
  const cleanWs = (workspaceId || 'local').trim() || 'local';
  const cleanUid = (uid || '').trim();
  if (!cleanUid || cleanWs === 'local') {
    return cleanWs;
  }
  if (cleanWs.startsWith(`${cleanUid}::`)) {
    return cleanWs;
  }
  return `${cleanUid}::${cleanWs}`;
}

export function emitStorageStatus(status: StorageQuotaStatus): void {
  lastQuotaStatus = status;
  for (const listener of quotaListeners) {
    listener(lastQuotaStatus);
  }
}

export function onStorageQuotaChange(listener: QuotaListener): () => void {
  quotaListeners.add(listener);
  if (lastQuotaStatus.exceeded) {
    listener(lastQuotaStatus);
  }
  return () => {
    quotaListeners.delete(listener);
  };
}

export function getStorageQuotaStatus(): StorageQuotaStatus {
  return lastQuotaStatus;
}

export function clearStorageQuotaWarning(): void {
  emitStorageStatus({ exceeded: false });
}

function assertWritableMemoryCache(): void {
  if (testOptions.simulateUnavailable) {
    emitStorageStatus({
      exceeded: true,
      reason: 'restricted',
      message: STORAGE_UNAVAILABLE_MESSAGE,
      occurredAt: new Date().toISOString(),
    });
    throw new LocalStorageUnavailableError();
  }
  if (testOptions.simulateQuotaExceeded) {
    emitStorageStatus({
      exceeded: true,
      reason: 'quota',
      message: QUOTA_EXCEEDED_MESSAGE,
      occurredAt: new Date().toISOString(),
      usageRatio: 0.99,
    });
    throw new LocalStorageQuotaError(QUOTA_EXCEEDED_MESSAGE);
  }
}

export async function checkBrowserStorageCapacity(): Promise<{
  ok: boolean;
  usageBytes?: number;
  quotaBytes?: number;
  usageRatio?: number;
}> {
  assertWritableMemoryCache();

  const estimate = testOptions.simulateEstimate ?? null;
  if (
    estimate &&
    typeof estimate.usage === 'number' &&
    typeof estimate.quota === 'number' &&
    estimate.quota > 0
  ) {
    const ratio = estimate.usage / estimate.quota;
    if (ratio >= QUOTA_PRESSURE_THRESHOLD) {
      emitStorageStatus({
        exceeded: true,
        reason: 'quota',
        message: QUOTA_EXCEEDED_MESSAGE,
        occurredAt: new Date().toISOString(),
        usageBytes: estimate.usage,
        quotaBytes: estimate.quota,
        usageRatio: ratio,
      });
      throw new LocalStorageQuotaError(QUOTA_EXCEEDED_MESSAGE);
    }
    return {
      ok: true,
      usageBytes: estimate.usage,
      quotaBytes: estimate.quota,
      usageRatio: ratio,
    };
  }
  return { ok: true };
}

export function validateCachedWorkspaceRecord(
  record: unknown,
  expectedWorkspaceKey?: string
): CachedWorkspaceRecord {
  if (!record || typeof record !== 'object' || Array.isArray(record)) {
    throw new CacheCorruptionError(CACHE_CORRUPTION_MESSAGE, expectedWorkspaceKey || '');
  }
  const rec = record as Partial<CachedWorkspaceRecord>;
  const key = typeof rec.workspaceKey === 'string' ? rec.workspaceKey : expectedWorkspaceKey || '';
  if (key && testOptions.corruptedWorkspaceKeys?.includes(key)) {
    throw new CacheCorruptionError(CACHE_CORRUPTION_MESSAGE, key);
  }
  if (
    typeof rec.workspaceKey !== 'string' ||
    !rec.workspaceKey.trim() ||
    (Boolean(expectedWorkspaceKey) && rec.workspaceKey !== expectedWorkspaceKey) ||
    typeof rec.localRevision !== 'number' ||
    !Number.isFinite(rec.localRevision) ||
    !rec.snapshot ||
    typeof rec.snapshot !== 'object' ||
    Array.isArray(rec.snapshot) ||
    !rec.snapshot.workspace ||
    typeof rec.snapshot.workspace !== 'object'
  ) {
    throw new CacheCorruptionError(CACHE_CORRUPTION_MESSAGE, key);
  }
  const collectionKeys: Array<keyof WorkspaceBackupSnapshot> = [
    'companies',
    'contacts',
    'deals',
    'activities',
    'campaigns',
    'quotes',
    'bookingLinks',
    'teamMembers',
  ];
  for (const col of collectionKeys) {
    const val = rec.snapshot[col];
    if (val !== undefined && !Array.isArray(val)) {
      throw new CacheCorruptionError(
        `${CACHE_CORRUPTION_MESSAGE} (Invalid "${col}" section.)`,
        key
      );
    }
  }
  return rec as CachedWorkspaceRecord;
}

export async function withWorkspaceWriteLock<T>(
  workspaceKey: string,
  fn: () => Promise<T>
): Promise<T> {
  const lockKey = workspaceKey || 'local';
  const previous = workspaceWriteChains.get(lockKey) ?? Promise.resolve();
  const next = previous.catch(() => undefined).then(fn);
  workspaceWriteChains.set(lockKey, next);
  try {
    return await next;
  } finally {
    if (workspaceWriteChains.get(lockKey) === next) {
      workspaceWriteChains.delete(lockKey);
    }
  }
}

export async function evictRebuildableCaches(workspaceKey?: string): Promise<number> {
  let evicted = 0;
  for (const [key, entry] of partitionCacheMemoryMap.entries()) {
    if (!workspaceKey || entry.workspaceKey === workspaceKey) {
      partitionCacheMemoryMap.delete(key);
      evicted += 1;
    }
  }
  clearVaultMemoryCache(workspaceKey);
  await clearPreviewBlobCache(workspaceKey);
  return evicted;
}

function pruneFileMemoryCacheIfNeeded(): void {
  let totalBytes = 0;
  for (const rec of fileMemoryMap.values()) {
    totalBytes += rec.sizeBytes || rec.data.byteLength || 0;
  }
  if (totalBytes <= MAX_MEMORY_FILE_CACHE_BYTES) return;
  for (const [id, rec] of fileMemoryMap.entries()) {
    if (totalBytes <= MAX_MEMORY_FILE_CACHE_BYTES) break;
    fileMemoryMap.delete(id);
    totalBytes -= rec.sizeBytes || rec.data.byteLength || 0;
  }
}

export function clearVaultMemoryCache(workspaceKey?: string): void {
  if (!workspaceKey) {
    fileMemoryMap.clear();
    return;
  }
  for (const [id, rec] of fileMemoryMap.entries()) {
    if (rec.workspaceKey === workspaceKey) {
      fileMemoryMap.delete(id);
    }
  }
}

export async function loadCachedWorkspace(
  workspaceKey: string
): Promise<CachedWorkspaceRecord | null> {
  if (!workspaceKey) return null;
  if (testOptions.corruptedWorkspaceKeys?.includes(workspaceKey)) {
    throw new CacheCorruptionError(CACHE_CORRUPTION_MESSAGE, workspaceKey);
  }
  if (testOptions.simulateUnavailable) {
    throw new LocalStorageUnavailableError();
  }
  const mem = workspaceMemoryMap.get(workspaceKey) ?? null;
  return mem ? validateCachedWorkspaceRecord(mem, workspaceKey) : null;
}

export async function saveCachedWorkspace(
  record: CachedWorkspaceRecord
): Promise<CachedWorkspaceRecord> {
  assertWritableMemoryCache();
  await checkBrowserStorageCapacity();
  return withWorkspaceWriteLock(record.workspaceKey, async () => {
    validateCachedWorkspaceRecord(record, record.workspaceKey);
    workspaceMemoryMap.set(record.workspaceKey, record);
    return record;
  });
}

async function allocateNextSequence(workspaceKey: string): Promise<number> {
  const existing = workspaceSeqCounters.get(workspaceKey);
  if (typeof existing === 'number') {
    const next = existing + 1;
    workspaceSeqCounters.set(workspaceKey, next);
    return next;
  }
  const ops = await getPendingSyncOperations(workspaceKey).catch(() => [] as SyncQueueOperation[]);
  let maxSeq = 0;
  for (const op of ops) {
    if (typeof op.sequence === 'number' && op.sequence > maxSeq) {
      maxSeq = op.sequence;
    }
  }
  const next = Math.max(maxSeq + 1, ops.length + 1);
  workspaceSeqCounters.set(workspaceKey, next);
  return next;
}

export async function commitWorkspaceMutationAtomic(params: {
  workspaceKey: string;
  snapshot: WorkspaceBackupSnapshot;
  activeProviderId: StorageProviderId;
  syncOperation?: Omit<
    SyncQueueOperation,
    'id' | 'createdAt' | 'retryCount' | 'status' | 'sequence' | 'workspaceKey'
  > & {
    id?: string;
    workspaceKey?: string;
    createdAt?: string;
    retryCount?: number;
    status?: SyncQueueOperation['status'];
  };
  historyEvent?: StoredCrmHistoryRecord;
}): Promise<{
  cachedRecord: CachedWorkspaceRecord;
  syncOp: SyncQueueOperation | null;
}> {
  assertWritableMemoryCache();
  await checkBrowserStorageCapacity();

  return withWorkspaceWriteLock(params.workspaceKey, async () => {
    const existing = await loadCachedWorkspace(params.workspaceKey).catch((err) => {
      if (err instanceof CacheCorruptionError) throw err;
      return null;
    });
    const nextRevision = (existing?.localRevision ?? 0) + 1;
    const cachedRecord: CachedWorkspaceRecord = {
      workspaceKey: params.workspaceKey,
      snapshot: params.snapshot,
      localRevision: nextRevision,
      syncedRevision: existing?.syncedRevision ?? 0,
      activeProviderId: params.activeProviderId,
      remoteFileId: existing?.remoteFileId,
      remoteUpdatedAt: existing?.remoteUpdatedAt,
      dirty: true,
      updatedAt: params.snapshot.exportedAt || new Date().toISOString(),
    };
    validateCachedWorkspaceRecord(cachedRecord, params.workspaceKey);

    let syncOp: SyncQueueOperation | null = null;
    if (params.syncOperation) {
      const seq = await allocateNextSequence(params.workspaceKey);
      syncOp = {
        id:
          params.syncOperation.id ||
          `sync_${Date.now()}_${seq}_${Math.random().toString(36).slice(2, 8)}`,
        workspaceKey: params.workspaceKey,
        entityType: params.syncOperation.entityType,
        operation: params.syncOperation.operation,
        recordId: params.syncOperation.recordId,
        payload: params.syncOperation.payload,
        createdAt: params.syncOperation.createdAt || new Date().toISOString(),
        sequence: seq,
        retryCount: params.syncOperation.retryCount ?? 0,
        status: params.syncOperation.status || 'pending',
        lastError: params.syncOperation.lastError,
        nextAttemptAt: params.syncOperation.nextAttemptAt,
      };
    }

    workspaceMemoryMap.set(cachedRecord.workspaceKey, cachedRecord);
    if (syncOp) {
      syncQueueMemoryMap.set(syncOp.id, syncOp);
    }
    if (params.historyEvent) {
      const list = crmHistoryMemoryMap.get(params.workspaceKey) || [];
      if (!list.some((item) => item.eventKey === params.historyEvent!.eventKey)) {
        crmHistoryMemoryMap.set(
          params.workspaceKey,
          [params.historyEvent, ...list].slice(0, 2500)
        );
      }
    }
    return { cachedRecord, syncOp };
  });
}

export async function queueLocalWorkspaceEdit(params: {
  workspaceKey: string;
  snapshot: WorkspaceBackupSnapshot;
  activeProviderId: StorageProviderId;
}): Promise<CachedWorkspaceRecord> {
  const { cachedRecord } = await commitWorkspaceMutationAtomic({
    workspaceKey: params.workspaceKey,
    snapshot: params.snapshot,
    activeProviderId: params.activeProviderId,
  });
  return cachedRecord;
}

export async function markWorkspaceSynced(params: {
  workspaceKey: string;
  syncedRevision: number;
  activeProviderId: StorageProviderId;
  remoteFileId?: string;
  remoteUpdatedAt?: string;
}): Promise<CachedWorkspaceRecord | null> {
  if (params.activeProviderId === 'none') {
    return loadCachedWorkspace(params.workspaceKey);
  }
  return withWorkspaceWriteLock(params.workspaceKey, async () => {
    const existing = await loadCachedWorkspace(params.workspaceKey);
    if (!existing) return null;
    const dirty = existing.localRevision > params.syncedRevision;
    const updated: CachedWorkspaceRecord = {
      ...existing,
      syncedRevision: Math.max(existing.syncedRevision, params.syncedRevision),
      activeProviderId: params.activeProviderId,
      remoteFileId: params.remoteFileId ?? existing.remoteFileId,
      remoteUpdatedAt: params.remoteUpdatedAt ?? new Date().toISOString(),
      dirty,
      updatedAt: new Date().toISOString(),
    };
    assertWritableMemoryCache();
    workspaceMemoryMap.set(updated.workspaceKey, updated);
    return updated;
  });
}

export async function clearCachedWorkspace(workspaceKey: string): Promise<void> {
  workspaceMemoryMap.delete(workspaceKey);
}

/**
 * Prevents silent overwrite of uncommitted in-memory edits by older remote snapshots.
 */
export function shouldOverwriteLocalWithRemote(
  localRecord: CachedWorkspaceRecord | null,
  remoteUpdatedAt: string | undefined
): boolean {
  if (!localRecord) return true;
  if (localRecord.dirty || localRecord.localRevision > localRecord.syncedRevision) {
    return false;
  }
  if (!remoteUpdatedAt) return false;
  if (!localRecord.remoteUpdatedAt) return true;
  const remoteMs = Date.parse(remoteUpdatedAt);
  const localMs = Date.parse(localRecord.remoteUpdatedAt);
  if (Number.isNaN(remoteMs)) return false;
  if (Number.isNaN(localMs)) return true;
  return remoteMs > localMs;
}

export async function saveVaultFile(
  file: File,
  workspaceKey?: string
): Promise<CrmFileLink> {
  assertWritableMemoryCache();
  await checkBrowserStorageCapacity();
  const id = `vault_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`;
  const uploadedAt = new Date().toISOString();
  const mimeType = file.type || 'application/octet-stream';
  const buffer = await file.arrayBuffer();
  const record: LocalVaultFileRecord = {
    id,
    workspaceKey,
    name: file.name,
    mimeType,
    sizeBytes: file.size || buffer.byteLength,
    uploadedAt,
    data: buffer,
  };

  fileMemoryMap.set(id, record);
  pruneFileMemoryCacheIfNeeded();

  return {
    id,
    name: record.name,
    mimeType: record.mimeType,
    sizeBytes: record.sizeBytes,
    provider: 'demo-vault',
    externalId: id,
    uploadedAt,
    linkedEntityType: 'workspace',
  };
}

export async function listVaultFiles(workspaceKey?: string): Promise<LocalVaultFileRecord[]> {
  const records = Array.from(fileMemoryMap.values());
  if (!workspaceKey) return records;
  return records.filter((rec) => !rec.workspaceKey || rec.workspaceKey === workspaceKey);
}

export async function getVaultFileBlob(id: string): Promise<Blob | null> {
  const cached = fileMemoryMap.get(id);
  if (!cached) return null;
  return new Blob([cached.data], { type: cached.mimeType || 'application/octet-stream' });
}

export async function deleteVaultFile(id: string): Promise<void> {
  fileMemoryMap.delete(id);
}

// ---------- In-Memory FIFO Sync Queue (Session-Only) ----------

function sortQueueOpsFifo(ops: SyncQueueOperation[], workspaceKey: string): SyncQueueOperation[] {
  return ops
    .filter((op) => op.workspaceKey === workspaceKey)
    .sort((a, b) => {
      const seqA = typeof a.sequence === 'number' ? a.sequence : Number.MAX_SAFE_INTEGER;
      const seqB = typeof b.sequence === 'number' ? b.sequence : Number.MAX_SAFE_INTEGER;
      if (seqA !== seqB) return seqA - seqB;
      return Date.parse(a.createdAt) - Date.parse(b.createdAt);
    });
}

export async function enqueueSyncOperation(
  input: Omit<SyncQueueOperation, 'id' | 'createdAt' | 'retryCount' | 'status'> & {
    id?: string;
    createdAt?: string;
    retryCount?: number;
    status?: SyncQueueOperation['status'];
    sequence?: number;
  }
): Promise<SyncQueueOperation> {
  assertWritableMemoryCache();
  await checkBrowserStorageCapacity();
  return withWorkspaceWriteLock(input.workspaceKey, async () => {
    const sequence = input.sequence ?? (await allocateNextSequence(input.workspaceKey));
    const op: SyncQueueOperation = {
      id: input.id || `sync_${Date.now()}_${sequence}_${Math.random().toString(36).slice(2, 8)}`,
      workspaceKey: input.workspaceKey,
      entityType: input.entityType,
      operation: input.operation,
      recordId: input.recordId,
      payload: input.payload,
      createdAt: input.createdAt || new Date().toISOString(),
      sequence,
      retryCount: input.retryCount ?? 0,
      status: input.status || 'pending',
      lastError: input.lastError,
      nextAttemptAt: input.nextAttemptAt,
    };
    syncQueueMemoryMap.set(op.id, op);
    return op;
  });
}

export async function getPendingSyncOperations(
  workspaceKey: string
): Promise<SyncQueueOperation[]> {
  if (testOptions.simulateUnavailable) {
    throw new LocalStorageUnavailableError();
  }
  return sortQueueOpsFifo(Array.from(syncQueueMemoryMap.values()), workspaceKey);
}

export async function updateSyncOperation(op: SyncQueueOperation): Promise<SyncQueueOperation> {
  assertWritableMemoryCache();
  syncQueueMemoryMap.set(op.id, op);
  return op;
}

export async function removeSyncOperation(id: string): Promise<void> {
  syncQueueMemoryMap.delete(id);
}

export async function clearWorkspaceSyncOperations(
  workspaceKey: string,
  options?: { upToSequence?: number }
): Promise<void> {
  const ops = await getPendingSyncOperations(workspaceKey);
  for (const op of ops) {
    if (
      options?.upToSequence !== undefined &&
      typeof op.sequence === 'number' &&
      op.sequence > options.upToSequence
    ) {
      continue;
    }
    await removeSyncOperation(op.id);
  }
}

// ---------- In-Memory Conflict Copy Store (Session-Only) ----------

export async function saveConflictCopy(
  input: Omit<ConflictCopyRecord, 'id' | 'savedAt'> & { id?: string; savedAt?: string }
): Promise<ConflictCopyRecord> {
  assertWritableMemoryCache();
  await checkBrowserStorageCapacity();
  const record: ConflictCopyRecord = {
    id: input.id || `conflict_${Date.now()}_${Math.random().toString(36).slice(2, 8)}`,
    workspaceKey: input.workspaceKey,
    source: input.source,
    reason: input.reason,
    savedAt: input.savedAt || new Date().toISOString(),
    localUpdatedAt: input.localUpdatedAt,
    remoteUpdatedAt: input.remoteUpdatedAt,
    snapshot: input.snapshot,
  };
  conflictMemoryMap.set(record.id, record);
  return record;
}

export async function listConflictCopies(workspaceKey: string): Promise<ConflictCopyRecord[]> {
  return Array.from(conflictMemoryMap.values())
    .filter((item) => item.workspaceKey === workspaceKey)
    .sort((a, b) => Date.parse(b.savedAt) - Date.parse(a.savedAt));
}

export async function deleteConflictCopy(id: string): Promise<void> {
  conflictMemoryMap.delete(id);
}

export async function clearWorkspaceConflicts(workspaceKey: string): Promise<void> {
  const items = await listConflictCopies(workspaceKey);
  for (const item of items) {
    await deleteConflictCopy(item.id);
  }
}

// ---------- In-Memory CRM History Cache (Session-Only) ----------

export async function listCrmHistoryFromStore(
  workspaceKey: string
): Promise<StoredCrmHistoryRecord[]> {
  if (!workspaceKey) return [];
  return crmHistoryMemoryMap.get(workspaceKey) || [];
}

export async function saveCrmHistoryEventToStore(
  record: StoredCrmHistoryRecord
): Promise<void> {
  assertWritableMemoryCache();
  const existing = crmHistoryMemoryMap.get(record.workspaceKey) || [];
  if (!existing.some((e) => e.eventKey === record.eventKey)) {
    crmHistoryMemoryMap.set(record.workspaceKey, [record, ...existing].slice(0, 2500));
  }
}

export async function clearWorkspaceCrmHistory(workspaceKey: string): Promise<void> {
  crmHistoryMemoryMap.delete(workspaceKey);
}

// ---------- In-Memory Migration State & Single-Flight Lock ----------

export async function loadMigrationState(
  workspaceKey: string
): Promise<ByosMigrationState | null> {
  if (!workspaceKey) return null;
  return migrationStateMemoryMap.get(workspaceKey) ?? null;
}

export async function saveMigrationState(
  state: ByosMigrationState
): Promise<ByosMigrationState> {
  assertWritableMemoryCache();
  migrationStateMemoryMap.set(state.workspaceKey, state);
  return state;
}

export async function clearMigrationState(workspaceKey: string): Promise<void> {
  migrationStateMemoryMap.delete(workspaceKey);
  inProcessMigrationLocks.delete(workspaceKey);
}

export async function acquireMigrationLock(
  workspaceKey: string,
  ownerId: string,
  ttlMs = 120_000
): Promise<boolean> {
  const nowMs = Date.now();
  const memLock = inProcessMigrationLocks.get(workspaceKey);
  if (memLock && memLock.expiresAtMs > nowMs && memLock.ownerId !== ownerId) {
    return false;
  }
  const existing = await loadMigrationState(workspaceKey);
  if (
    existing?.lockOwnerId &&
    existing.lockOwnerId !== ownerId &&
    existing.lockExpiresAt &&
    Date.parse(existing.lockExpiresAt) > nowMs
  ) {
    return false;
  }
  const expiresAtIso = new Date(nowMs + ttlMs).toISOString();
  inProcessMigrationLocks.set(workspaceKey, { ownerId, expiresAtMs: nowMs + ttlMs });
  if (existing) {
    await saveMigrationState({
      ...existing,
      lockOwnerId: ownerId,
      lockExpiresAt: expiresAtIso,
      updatedAt: new Date(nowMs).toISOString(),
    });
  }
  return true;
}

export async function releaseMigrationLock(
  workspaceKey: string,
  ownerId: string
): Promise<void> {
  const memLock = inProcessMigrationLocks.get(workspaceKey);
  if (memLock && memLock.ownerId === ownerId) {
    inProcessMigrationLocks.delete(workspaceKey);
  }
  const existing = await loadMigrationState(workspaceKey);
  if (existing && existing.lockOwnerId === ownerId) {
    await saveMigrationState({
      ...existing,
      lockOwnerId: null,
      lockExpiresAt: null,
      updatedAt: new Date().toISOString(),
    });
  }
}

export async function clearWorkspaceEphemeralCache(workspaceKey: string): Promise<void> {
  await clearCachedWorkspace(workspaceKey);
  await clearWorkspaceSyncOperations(workspaceKey);
  await clearWorkspaceConflicts(workspaceKey);
  await clearWorkspaceCrmHistory(workspaceKey);
  await clearMigrationState(workspaceKey);
  await clearLocalDirectoryHandle(workspaceKey);
  await evictRebuildableCaches(workspaceKey);
  await clearWorkspaceAttachmentOrphans(workspaceKey);
  await clearPreviewBlobCache(workspaceKey);
  clearVaultMemoryCache(workspaceKey);
  const vaultFiles = await listVaultFiles(workspaceKey);
  for (const file of vaultFiles) {
    if (file.workspaceKey === workspaceKey) {
      await deleteVaultFile(file.id);
    }
  }
}

// ---------- In-Memory File System Directory Handles (Tab-Session Only) ----------

export async function saveLocalDirectoryHandle(
  workspaceKey: string,
  handle: FileSystemDirectoryHandle
): Promise<void> {
  if (!workspaceKey || !handle) return;
  localHandlesMemoryMap.set(workspaceKey, handle);
}

export async function loadLocalDirectoryHandle(
  workspaceKey: string
): Promise<FileSystemDirectoryHandle | null> {
  if (!workspaceKey) return null;
  return localHandlesMemoryMap.get(workspaceKey) ?? null;
}

export async function clearLocalDirectoryHandle(workspaceKey: string): Promise<void> {
  localHandlesMemoryMap.delete(workspaceKey);
}

// ---------- In-Memory Partition Cache ----------

export async function savePartitionCacheEntry(
  workspaceKey: string,
  relativePath: string,
  content: string,
  versionToken?: string
): Promise<void> {
  const entry: PartitionCacheEntry = {
    cacheKey: `${workspaceKey}::${relativePath}`,
    workspaceKey,
    relativePath,
    content,
    versionToken,
    cachedAt: new Date().toISOString(),
  };
  partitionCacheMemoryMap.set(entry.cacheKey, entry);
}

export async function loadPartitionCacheEntry(
  workspaceKey: string,
  relativePath: string
): Promise<PartitionCacheEntry | null> {
  return partitionCacheMemoryMap.get(`${workspaceKey}::${relativePath}`) ?? null;
}

// ---------- Dependency-Ordered Idempotent Sync Queue & Backoff Helpers ----------

const ENTITY_DEPENDENCY_RANK: Record<SyncQueueOperation['entityType'], number> = {
  workspace: 0,
  teamSettings: 0,
  customRoles: 1,
  outboundWebhooks: 1,
  teamMember: 1,
  company: 1,
  contact: 2,
  campaign: 3,
  automation: 3,
  bookingLink: 3,
  deal: 4,
  quote: 5,
  activity: 6,
  teamActivity: 7,
  teamNotifications: 7,
  crmHistory: 7,
  auditLog: 7,
  trash: 8,
  snapshot: 9,
};

export function computeSyncRetryDelayMs(
  retryCount: number,
  baseDelayMs = 1500,
  maxDelayMs = 60_000,
  randomFn: () => number = Math.random
): number {
  const exp = Math.min(maxDelayMs, baseDelayMs * Math.pow(2, Math.max(0, retryCount)));
  const jitter = Math.floor(exp * 0.25 * randomFn());
  return Math.min(maxDelayMs, exp + jitter);
}

export async function enqueueIdempotentSyncOperation(
  input: Omit<SyncQueueOperation, 'id' | 'createdAt' | 'retryCount' | 'status'> & {
    idempotencyKey?: string;
  }
): Promise<SyncQueueOperation> {
  const deterministicId =
    input.idempotencyKey ||
    `idem:${input.workspaceKey}:${input.entityType}:${input.recordId || 'global'}:${input.operation}`;
  return enqueueSyncOperation({
    ...input,
    id: deterministicId,
  });
}

export async function getDependencyOrderedSyncOperations(
  workspaceKey: string
): Promise<SyncQueueOperation[]> {
  const ops = await getPendingSyncOperations(workspaceKey);
  return ops.sort((a, b) => {
    const rankDiff =
      (ENTITY_DEPENDENCY_RANK[a.entityType] ?? 99) -
      (ENTITY_DEPENDENCY_RANK[b.entityType] ?? 99);
    if (rankDiff !== 0) return rankDiff;
    const seqA = typeof a.sequence === 'number' ? a.sequence : Number.MAX_SAFE_INTEGER;
    const seqB = typeof b.sequence === 'number' ? b.sequence : Number.MAX_SAFE_INTEGER;
    if (seqA !== seqB) return seqA - seqB;
    return Date.parse(a.createdAt) - Date.parse(b.createdAt);
  });
}

export async function recordSyncOperationFailure(
  id: string,
  errorMessage: string,
  options: { maxRetries?: number; nowMs?: number } = {}
): Promise<SyncQueueOperation | null> {
  const maxRetries = options.maxRetries ?? 8;
  const nowMs = options.nowMs ?? Date.now();
  const op = syncQueueMemoryMap.get(id) ?? null;
  if (!op) return null;
  const nextRetry = op.retryCount + 1;
  const exhausted = nextRetry >= maxRetries;
  const delay = computeSyncRetryDelayMs(nextRetry - 1);
  const updated: SyncQueueOperation = {
    ...op,
    retryCount: nextRetry,
    status: exhausted ? 'failed' : 'pending',
    lastError: errorMessage,
    nextAttemptAt: exhausted ? undefined : new Date(nowMs + delay).toISOString(),
  };
  return updateSyncOperation(updated);
}

// ---------- In-Memory Attachment Orphan Recovery Journal (Session-Only) ----------

export async function saveAttachmentOrphanRecovery(
  record: AttachmentOrphanRecoveryRecord
): Promise<AttachmentOrphanRecoveryRecord> {
  assertWritableMemoryCache();
  await checkBrowserStorageCapacity();
  const sanitized: AttachmentOrphanRecoveryRecord = {
    attachmentId: record.attachmentId,
    workspaceKey: record.workspaceKey,
    provider: record.provider,
    externalId: record.externalId,
    relativePath: record.relativePath,
    name: record.name,
    mimeType: record.mimeType,
    sizeBytes: record.sizeBytes,
    linkedEntityType: record.linkedEntityType,
    linkedEntityId: record.linkedEntityId,
    linkedEntityName: record.linkedEntityName,
    uploadedByUid: record.uploadedByUid,
    uploadedByName: record.uploadedByName,
    uploadedAt: record.uploadedAt,
    reason: record.reason,
    createdAt: record.createdAt || new Date().toISOString(),
  };
  orphanRecoveryMemoryMap.set(sanitized.attachmentId, sanitized);
  return sanitized;
}

export async function listAttachmentOrphanRecoveries(
  workspaceKey: string
): Promise<AttachmentOrphanRecoveryRecord[]> {
  return Array.from(orphanRecoveryMemoryMap.values())
    .filter((item) => item.workspaceKey === workspaceKey)
    .sort((a, b) => Date.parse(b.createdAt) - Date.parse(a.createdAt));
}

export async function deleteAttachmentOrphanRecovery(attachmentId: string): Promise<void> {
  orphanRecoveryMemoryMap.delete(attachmentId);
}

export async function clearWorkspaceAttachmentOrphans(workspaceKey: string): Promise<void> {
  const items = await listAttachmentOrphanRecoveries(workspaceKey);
  for (const item of items) {
    await deleteAttachmentOrphanRecovery(item.attachmentId);
  }
}

// ---------- Bounded, TTL-Scoped In-Memory Attachment Preview Cache ----------

export async function savePreviewBlobCache(params: {
  workspaceKey: string;
  attachmentId: string;
  blob: Blob;
  mimeType: string;
  nowMs?: number;
  ttlMs?: number;
}): Promise<void> {
  const sizeBytes = params.blob.size;
  if (!params.workspaceKey || !params.attachmentId) return;
  if (sizeBytes <= 0 || sizeBytes > MAX_SINGLE_PREVIEW_CACHE_BYTES) return;

  const nowMs = params.nowMs ?? Date.now();
  const ttlMs = params.ttlMs ?? PREVIEW_CACHE_TTL_MS;
  const cacheKey = `${params.workspaceKey}::${params.attachmentId}`;
  const data = await params.blob.arrayBuffer();

  for (const [k, existing] of previewBlobCacheMemoryMap.entries()) {
    if (existing.expiresAtMs <= nowMs) {
      previewBlobCacheMemoryMap.delete(k);
    }
  }
  let memBytes = 0;
  for (const existing of previewBlobCacheMemoryMap.values()) {
    memBytes += existing.sizeBytes;
  }
  for (const [k, existing] of previewBlobCacheMemoryMap.entries()) {
    if (memBytes + sizeBytes <= MAX_PREVIEW_CACHE_TOTAL_BYTES) break;
    previewBlobCacheMemoryMap.delete(k);
    memBytes -= existing.sizeBytes;
  }

  previewBlobCacheMemoryMap.set(cacheKey, {
    cacheKey,
    workspaceKey: params.workspaceKey,
    attachmentId: params.attachmentId,
    mimeType: params.mimeType || 'application/octet-stream',
    sizeBytes,
    data,
    cachedAtMs: nowMs,
    expiresAtMs: nowMs + ttlMs,
  });
}

export async function getPreviewBlobCache(
  workspaceKey: string,
  attachmentId: string,
  nowMs = Date.now()
): Promise<Blob | null> {
  if (!workspaceKey || !attachmentId) return null;
  const cacheKey = `${workspaceKey}::${attachmentId}`;
  const mem = previewBlobCacheMemoryMap.get(cacheKey);
  if (!mem) return null;
  if (mem.expiresAtMs <= nowMs) {
    previewBlobCacheMemoryMap.delete(cacheKey);
    return null;
  }
  return new Blob([mem.data], { type: mem.mimeType });
}

export async function deletePreviewBlobCache(
  workspaceKey: string,
  attachmentId: string
): Promise<void> {
  previewBlobCacheMemoryMap.delete(`${workspaceKey}::${attachmentId}`);
}

export async function clearPreviewBlobCache(workspaceKey?: string): Promise<void> {
  if (!workspaceKey) {
    previewBlobCacheMemoryMap.clear();
    return;
  }
  for (const [k, entry] of previewBlobCacheMemoryMap.entries()) {
    if (entry.workspaceKey === workspaceKey) {
      previewBlobCacheMemoryMap.delete(k);
    }
  }
}
