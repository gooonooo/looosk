# Phase 4 Controlled Staging Test Plan & Migration Safety Runbook

> **Verification Boundary:** Local repository tests run against **PGlite** and **mocked HTTP/Firebase/Drive/Redis** layers only. Real PostgreSQL 15/16, live Firebase Auth/Firestore, real Google OAuth (`drive.file`), live Google Drive (My Drive + Shared Drive), and live Redis/BullMQ must be verified in a dedicated controlled staging environment before enabling production cutover.

---

## 1. Safety Defaults (Must Remain Enforced)

| Environment Variable | Default | Purpose |
| --- | --- | --- |
| `VEYLO_DRIVE_PERSISTENCE_IDLE_MINUTES` | `240` | 4-hour genuine inactivity threshold before eligible cache release. |
| `VEYLO_STAGE2_CACHE_EVICTION_ENABLED` | `false` | Stage 2 PG cache eviction disabled until live staging passes. |
| `VEYLO_DRIVE_ALLOW_CUSTOMER_DELETE` | `false` | Blocks Veylo-initiated deletion of customer Drive files/folders. |

> **Important Drive Ownership Caveat:** Veylo prevents its own code from deleting customer Drive files and preserves the last recoverable copy during handover/sync, but Veylo **cannot** prevent a personal My Drive owner from deleting their own files directly inside Google Drive.

---

## 2. Migration 011–015 Safety & Recovery Procedure

### Pre-Migration Checklist
1. Take a full PostgreSQL snapshot / verify Point-in-Time Recovery (PITR) is active and tested.
2. Confirm `DATABASE_URL` points to the staging database first (never production).
3. Set conservative session timeouts during manual migration verification:
   ```sql
   SET lock_timeout = '5s';
   SET statement_timeout = '120s';
   ```
4. Verify no long-running idle-in-transaction sessions hold locks on `sync_records`, `sync_operations`, or `workspace_memberships`.

### Migration Behavior & Known Limits
- **Migration 011 (`nonTransactional`):** Executes `CREATE INDEX CONCURRENTLY IF NOT EXISTS`. On live PostgreSQL, the runner now checks `pg_index.indisvalid = false` and runs `DROP INDEX CONCURRENTLY IF EXISTS` before recreating any index left invalid by an interrupted prior run.
- **Migration 014:** Adds handover OAuth token refs, BFS folder queue checkpointing, lease columns (`lease_owner`, `lease_expires_at`), resumable upload columns, and `oauth_pending_states.{purpose, handover_migration_id, handover_role}`.
- **Migration 015:**
  - Adds supporting FK and lease-recovery indexes.
  - Adds foreign keys using **`NOT VALID`** first so pre-existing legacy orphan rows never abort migration or delete customer data; validates each constraint (`VALIDATE CONSTRAINT`) **only** when zero orphan rows exist.
  - Adds deferred constraint trigger `trg_ws_memberships_ensure_active_admin` paired with unique partial index `idx_ws_memberships_single_active_admin` to enforce **exactly one active Company Admin** per workspace in `workspace_records` at transaction commit.
- **Forward-Only Limitation:** Migrations `001`–`015` are forward-only. There are no destructive `DOWN` migrations. Rollback requires restoring from the pre-migration snapshot/PITR or deploying a forward fix migration.

### Readiness Check After Migration
Call `getPostgresMigrationStatus(executor)` (or check `/api/health`) and verify:
- `currentVersion === 15`
- `missingTables`, `missingColumns`, `missingIndexes`, `invalidIndexes`, `missingForeignKeys`, `missingTriggers` are all empty `[]`
- Inspect `unvalidatedConstraints` if any legacy orphan rows existed; remediate ownership cleanly via SQL audit (never delete customer rows blindly), then run `ALTER TABLE <table> VALIDATE CONSTRAINT <name>;`.

### Failed Migration Recovery
1. Check `schema_migrations` for the last committed version.
2. For Migration 011: rerun migrations — invalid indexes are dropped concurrently and rebuilt automatically.
3. For transactional migrations (012–015): PostgreSQL rolls back the failed transaction cleanly. Inspect the error, remediate the blocker (e.g., lock contention or pre-existing schema drift), and re-run.
4. For unrecoverable data issues: restore from PITR snapshot taken in step 1.

---

## 3. External Prerequisites for Controlled Staging

- Isolated **PostgreSQL 15/16** staging instance (`DATABASE_URL`).
- Isolated **Redis** / Upstash staging instance (`REDIS_URL` / `rediss://`).
- Dedicated **Firebase** staging project (Auth + Firestore Admin SDK credentials).
- **Google Cloud OAuth** client configured with `https://www.googleapis.com/auth/drive.file` and staging callback URL `/api/byos/google/callback`.
- Dedicated test accounts (non-customer data):
  1. Personal Gmail A & Personal Gmail B (for Gmail -> Gmail handover).
  2. Google Workspace Domain Admin A & Staff/New Admin B (same-domain My Drive handover).
  3. Google Workspace **Shared Drive** with Organizer role toggle for Admin A / Admin B.
  4. Non-affiliated personal Gmail C (for isolation/negative auth test).
  5. Departed Staff + Replacement Staff test accounts.

---

## 4. Eight Controlled Staging Scenarios & Pass Gates

| # | Scenario | Layer Tested | Pass Gate |
| --- | --- | --- | --- |
| 1 | PostgreSQL 15/16 fresh + upgrade migrations (`001 -> 015`) | Real PG | `getPostgresMigrationStatus()` reports `upToDate: true`, zero invalid indexes, all FKs validated, trigger enforces 0-admin rejection & atomic swap. |
| 2 | Personal Gmail -> Gmail Drive handover | Real OAuth + Real Drive | Folder-first copy completes, SHA-256 verified, source untouched until cutover, cutover remaps canonical PG IDs cleanly. |
| 3 | Same-domain Workspace My Drive handover | Real OAuth + Real Drive | Ownership transfer attempted & verified via Google API; fallback streaming copy works for non-transferable items; parent hierarchy matches. |
| 4 | Workspace Shared Drive Admin handover | Real OAuth + Real Shared Drive | ZERO files copied; destination Admin OAuth + Organizer role verified before cutover; token promoted to `owner_workspace_shared`. |
| 5 | Interrupted large file resumable upload | Real Drive + Real Redis + Real PG | Forced disconnect mid-transfer resumes via `resumable_session_uri`, recovers cleanly from `410`/`416`, SHA-256 matches byte-for-byte, zero duplicate files. |
| 6 | Firebase / Firestore outage & recovery | Real Firebase + Real PG | Transient outage keeps outbox `pending` with backoff; missing workspace doc reconciles safely from authoritative PG metadata; permanent 404 transitions to `failed_permanent`. |
| 7 | 2-step Admin transfer (`auth_time` + single-use confirm token) | Real Firebase + Real PG | Stale `auth_time` rejected; confirm token single-use; old Admin claims/tokens revoked; SSE/download tickets invalidated; no Drive metadata rewrite before handover. |
| 8 | Staff departure, replacement reassignment & personal workspace preservation | Real Firebase + Real PG + Real Drive | Legacy `emergency-suspend` & `complete-handover` keep PG/Firestore/outbox consistent; replacement receives reassigned CRM rows only; departed Staff's personal workspace & Drive remain intact. |

---

## 5. Verification Layer Matrix

| Layer | Current Status |
| --- | --- |
| Local TypeScript / Lint / Build | Verified locally via `tsc --noEmit`, `lint_applet`, `npm run build`. |
| PGlite (PostgreSQL compatibility) | Verified locally via Vitest `--pool=forks --maxWorkers=1`. |
| Mocked Google Drive / OAuth / Firebase / Fallback Queue | Verified locally via unit/integration tests. |
| Real PostgreSQL 15/16 | **Not verified live** — pending staging execution. |
| Real Firebase Auth / Firestore | **Not verified live** — pending staging execution. |
| Real Google OAuth (`drive.file`) & Drive API | **Not verified live** — pending staging execution. |
| Real Redis / BullMQ (Upstash / Railway) | **Not verified live** — pending staging execution. |
