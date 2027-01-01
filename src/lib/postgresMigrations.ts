import type { PostgresExecutor } from './postgresPool.ts';

export interface PostgresMigrationDefinition {
  version: number;
  name: string;
  nonTransactional?: boolean;
  statements: readonly string[];
}

export const POSTGRES_SYNC_MIGRATIONS: readonly PostgresMigrationDefinition[] = [
  {
    version: 1,
    name: '001_initial_sync_hub',
    statements: [
      `CREATE TABLE IF NOT EXISTS sync_workspace_state (
        workspace_id TEXT PRIMARY KEY,
        next_seq_no BIGINT NOT NULL DEFAULT 1,
        last_accepted_seq_no BIGINT NOT NULL DEFAULT 0,
        last_accepted_change_at TIMESTAMPTZ,
        archive_due_at TIMESTAMPTZ,
        archival_status TEXT NOT NULL DEFAULT 'idle',
        active_archive_id TEXT,
        active_archive_watermark BIGINT,
        last_verified_archive_id TEXT,
        last_verified_manifest_version INTEGER NOT NULL DEFAULT 0,
        last_verified_seq_watermark BIGINT NOT NULL DEFAULT 0,
        last_verified_drive_provider TEXT,
        last_verified_drive_path TEXT,
        last_verified_manifest_sha256 TEXT,
        last_verified_at TIMESTAMPTZ,
        schema_version INTEGER NOT NULL DEFAULT 2,
        last_error TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_sync_ws_archive_due
        ON sync_workspace_state (archive_due_at, archival_status)`,
      `CREATE TABLE IF NOT EXISTS sync_operations (
        id BIGSERIAL PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        operation_id TEXT NOT NULL,
        seq_no BIGINT NOT NULL,
        actor_uid TEXT NOT NULL,
        actor_name TEXT NOT NULL DEFAULT '',
        module TEXT NOT NULL,
        record_id TEXT NOT NULL,
        op_type TEXT NOT NULL,
        base_revision INTEGER NOT NULL DEFAULT 0,
        resulting_revision INTEGER NOT NULL DEFAULT 1,
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        changed_fields_json JSONB NOT NULL DEFAULT '[]'::jsonb,
        schema_version INTEGER NOT NULL DEFAULT 2,
        client_created_at TIMESTAMPTZ NOT NULL,
        server_received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        idempotency_key TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'accepted',
        archive_id TEXT,
        drive_verified_at TIMESTAMPTZ,
        CONSTRAINT uq_sync_ops_workspace_op UNIQUE (workspace_id, operation_id),
        CONSTRAINT uq_sync_ops_workspace_seq UNIQUE (workspace_id, seq_no),
        CONSTRAINT uq_sync_ops_workspace_idem UNIQUE (workspace_id, idempotency_key)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_sync_ops_ws_seq
        ON sync_operations (workspace_id, seq_no ASC)`,
      `CREATE INDEX IF NOT EXISTS idx_sync_ops_ws_status
        ON sync_operations (workspace_id, status, seq_no ASC)`,
      `CREATE TABLE IF NOT EXISTS sync_records (
        workspace_id TEXT NOT NULL,
        module TEXT NOT NULL,
        record_id TEXT NOT NULL,
        current_revision INTEGER NOT NULL DEFAULT 1,
        owner_uid TEXT,
        data_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        field_revisions_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        is_deleted BOOLEAN NOT NULL DEFAULT FALSE,
        deleted_at TIMESTAMPTZ,
        last_seq_no BIGINT NOT NULL,
        last_operation_id TEXT NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, module, record_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_sync_records_ws_seq
        ON sync_records (workspace_id, last_seq_no ASC)`,
      `CREATE TABLE IF NOT EXISTS sync_conflicts (
        conflict_id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        module TEXT NOT NULL,
        record_id TEXT NOT NULL,
        conflict_type TEXT NOT NULL,
        base_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        local_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        remote_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        conflicting_fields_json JSONB NOT NULL DEFAULT '[]'::jsonb,
        local_op_id TEXT NOT NULL,
        remote_op_id TEXT NOT NULL,
        local_actor_uid TEXT NOT NULL,
        remote_actor_uid TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'open',
        resolution_json JSONB,
        resolved_by_uid TEXT,
        resolved_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_sync_conflicts_ws_status
        ON sync_conflicts (workspace_id, status, created_at DESC)`,
      `CREATE TABLE IF NOT EXISTS sync_archives (
        archive_id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        provider TEXT NOT NULL,
        manifest_version INTEGER NOT NULL,
        watermark_seq BIGINT NOT NULL,
        op_count INTEGER NOT NULL DEFAULT 0,
        record_count INTEGER NOT NULL DEFAULT 0,
        tombstone_count INTEGER NOT NULL DEFAULT 0,
        schema_version INTEGER NOT NULL DEFAULT 2,
        manifest_sha256 TEXT,
        checksums_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        drive_files_json JSONB NOT NULL DEFAULT '[]'::jsonb,
        status TEXT NOT NULL DEFAULT 'building',
        attempt_count INTEGER NOT NULL DEFAULT 1,
        last_error TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        verified_at TIMESTAMPTZ,
        cleaned_at TIMESTAMPTZ
      )`,
      `CREATE INDEX IF NOT EXISTS idx_sync_archives_ws_ver
        ON sync_archives (workspace_id, manifest_version DESC)`,
      `CREATE TABLE IF NOT EXISTS sync_consumer_cursors (
        workspace_id TEXT NOT NULL,
        consumer_id TEXT NOT NULL,
        user_uid TEXT NOT NULL,
        last_acked_seq BIGINT NOT NULL DEFAULT 0,
        last_seen_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, consumer_id)
      )`,
      `CREATE TABLE IF NOT EXISTS sync_sse_tickets (
        ticket_hash TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        user_uid TEXT NOT NULL,
        role TEXT NOT NULL,
        is_master BOOLEAN NOT NULL DEFAULT FALSE,
        expires_at TIMESTAMPTZ NOT NULL,
        consumed_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_sync_sse_tickets_exp
        ON sync_sse_tickets (expires_at)`,
    ],
  },
  {
    version: 2,
    name: '002_incremental_dirty_age_and_stage',
    statements: [
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS dirty_since_at TIMESTAMPTZ`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS verified_sync_count INTEGER NOT NULL DEFAULT 0`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS last_full_snapshot_version INTEGER NOT NULL DEFAULT 0`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS last_full_snapshot_at TIMESTAMPTZ`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS last_module_checksums_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS current_sync_stage TEXT`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS current_sync_op_id TEXT`,
      `CREATE INDEX IF NOT EXISTS idx_sync_ws_dirty_since
        ON sync_workspace_state (dirty_since_at, archival_status)`,
    ],
  },
  {
    version: 3,
    name: '003_migrate_ops_and_scheduler_to_postgres',
    statements: [
      `CREATE TABLE IF NOT EXISTS feedback_reports (
        id TEXT PRIMARY KEY,
        user_id TEXT NOT NULL,
        workspace_id TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'under_review',
        admin_read BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb
      )`,
      `CREATE INDEX IF NOT EXISTS idx_feedback_reports_user_created
        ON feedback_reports (user_id, created_at DESC)`,
      `CREATE INDEX IF NOT EXISTS idx_feedback_reports_ws
        ON feedback_reports (workspace_id)`,
      `CREATE INDEX IF NOT EXISTS idx_feedback_reports_created
        ON feedback_reports (created_at DESC)`,
      `CREATE TABLE IF NOT EXISTS tally_support_receipts (
        dedup_key TEXT PRIMARY KEY,
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        received_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_tally_support_receipts_received
        ON tally_support_receipts (received_at DESC)`,
      `CREATE TABLE IF NOT EXISTS tally_runtime_config (
        config_key TEXT PRIMARY KEY,
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE TABLE IF NOT EXISTS system_announcements (
        id TEXT PRIMARY KEY,
        title TEXT NOT NULL,
        message TEXT NOT NULL,
        severity TEXT NOT NULL DEFAULT 'info',
        active BOOLEAN NOT NULL DEFAULT TRUE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_system_announcements_active_updated
        ON system_announcements (active, updated_at DESC)`,
      `CREATE TABLE IF NOT EXISTS scheduler_links (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        public_token TEXT NOT NULL UNIQUE,
        active BOOLEAN NOT NULL DEFAULT TRUE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb
      )`,
      `CREATE INDEX IF NOT EXISTS idx_scheduler_links_ws_updated
        ON scheduler_links (workspace_id, updated_at DESC)`,
      `CREATE TABLE IF NOT EXISTS scheduler_bookings (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        booking_link_id TEXT NOT NULL,
        manage_token_hash TEXT UNIQUE,
        idempotency_composite TEXT UNIQUE,
        start_iso TEXT NOT NULL,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb
      )`,
      `CREATE INDEX IF NOT EXISTS idx_scheduler_bookings_ws_start
        ON scheduler_bookings (workspace_id, start_iso ASC)`,
      `CREATE TABLE IF NOT EXISTS scheduler_sync_spool (
        workspace_id TEXT NOT NULL,
        booking_id TEXT NOT NULL,
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, booking_id)
      )`,
      `CREATE TABLE IF NOT EXISTS calendar_oauth_tokens (
        workspace_id TEXT NOT NULL,
        storage_key TEXT NOT NULL,
        provider TEXT NOT NULL DEFAULT 'google-calendar',
        envelope_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, storage_key)
      )`,
    ],
  },
  {
    version: 4,
    name: '004_workspace_drive_folder_registry',
    statements: [
      `CREATE TABLE IF NOT EXISTS workspace_drive_connections (
        workspace_id TEXT PRIMARY KEY,
        google_account_id TEXT,
        root_folder_id TEXT,
        workspace_root_folder_id TEXT,
        members_folder_id TEXT,
        connection_status TEXT NOT NULL DEFAULT 'disconnected',
        encrypted_refresh_token_reference TEXT,
        connected_by_user_id TEXT,
        last_error TEXT,
        connected_at TIMESTAMPTZ,
        verified_at TIMESTAMPTZ,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_connections_status
        ON workspace_drive_connections (connection_status)`,
      `CREATE TABLE IF NOT EXISTS workspace_member_drive_folders (
        id BIGSERIAL PRIMARY KEY,
        workspace_id TEXT NOT NULL REFERENCES workspace_drive_connections(workspace_id) ON DELETE RESTRICT,
        user_id TEXT NOT NULL,
        membership_id TEXT,
        member_role TEXT NOT NULL DEFAULT 'company_staff',
        member_root_folder_id TEXT,
        crm_folder_id TEXT,
        imports_folder_id TEXT,
        attachments_folder_id TEXT,
        exports_folder_id TEXT,
        documents_folder_id TEXT,
        provision_status TEXT NOT NULL DEFAULT 'pending_drive_connection',
        access_status TEXT NOT NULL DEFAULT 'active',
        last_error TEXT,
        verified_at TIMESTAMPTZ,
        revoked_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT uq_workspace_member_drive_folders_ws_user UNIQUE (workspace_id, user_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_member_drive_folders_ws_status
        ON workspace_member_drive_folders (workspace_id, provision_status)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_member_drive_folders_user
        ON workspace_member_drive_folders (user_id)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_member_drive_folders_root_id
        ON workspace_member_drive_folders (member_root_folder_id)`,
      `CREATE TABLE IF NOT EXISTS workspace_shared_drive_folders (
        workspace_id TEXT PRIMARY KEY REFERENCES workspace_drive_connections(workspace_id) ON DELETE RESTRICT,
        shared_root_folder_id TEXT,
        shared_files_folder_id TEXT,
        shared_documents_folder_id TEXT,
        verified_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE TABLE IF NOT EXISTS workspace_drive_files (
        id BIGSERIAL PRIMARY KEY,
        workspace_id TEXT NOT NULL REFERENCES workspace_drive_connections(workspace_id) ON DELETE RESTRICT,
        owner_uid TEXT NOT NULL,
        member_folder_id TEXT,
        parent_folder_id TEXT NOT NULL,
        subfolder_kind TEXT NOT NULL,
        drive_file_id TEXT NOT NULL,
        original_filename TEXT NOT NULL,
        content_type TEXT NOT NULL DEFAULT 'application/octet-stream',
        size_bytes BIGINT NOT NULL DEFAULT 0,
        sha256_checksum TEXT,
        revision INTEGER NOT NULL DEFAULT 1,
        source_category TEXT NOT NULL DEFAULT 'attachment',
        is_shared BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CONSTRAINT uq_workspace_drive_files_ws_file UNIQUE (workspace_id, drive_file_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_files_ws_owner_kind
        ON workspace_drive_files (workspace_id, owner_uid, subfolder_kind)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_files_ws_parent
        ON workspace_drive_files (workspace_id, parent_folder_id)`,
    ],
  },
  {
    version: 5,
    name: '005_oauth_pending_states',
    statements: [
      `CREATE TABLE IF NOT EXISTS oauth_pending_states (
        state_hash TEXT PRIMARY KEY,
        provider TEXT NOT NULL,
        uid TEXT NOT NULL,
        workspace_id TEXT NOT NULL,
        code_verifier TEXT NOT NULL,
        redirect_uri TEXT NOT NULL,
        opener_origin TEXT NOT NULL,
        expires_at TIMESTAMPTZ NOT NULL,
        consumed_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_oauth_pending_states_exp
        ON oauth_pending_states (expires_at)`,
    ],
  },
  {
    version: 6,
    name: '006_stage2_drive_sync_outbox',
    statements: [
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS drive_sync_status TEXT NOT NULL DEFAULT 'idle'`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS drive_sync_attempts INTEGER NOT NULL DEFAULT 0`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS drive_next_retry_at TIMESTAMPTZ`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS drive_last_error TEXT`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS drive_last_synced_seq BIGINT NOT NULL DEFAULT 0`,
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_sync_status TEXT NOT NULL DEFAULT 'pending'`,
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_sync_attempts INTEGER NOT NULL DEFAULT 0`,
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_next_retry_at TIMESTAMPTZ`,
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_last_error TEXT`,
      `CREATE INDEX IF NOT EXISTS idx_sync_ops_drive_pending
        ON sync_operations (workspace_id, drive_sync_status, seq_no ASC)`,
      `CREATE TABLE IF NOT EXISTS workspace_drive_collection_sync (
        workspace_id TEXT NOT NULL REFERENCES workspace_drive_connections(workspace_id) ON DELETE RESTRICT,
        owner_uid TEXT NOT NULL,
        collection_name TEXT NOT NULL,
        collection_folder_id TEXT,
        snapshots_folder_id TEXT,
        journal_folder_id TEXT,
        manifest_file_id TEXT,
        schema_file_id TEXT,
        latest_snapshot_file_id TEXT,
        latest_snapshot_filename TEXT,
        latest_snapshot_version INTEGER NOT NULL DEFAULT 0,
        latest_snapshot_sha256 TEXT,
        latest_snapshot_codec TEXT,
        latest_record_count INTEGER NOT NULL DEFAULT 0,
        previous_snapshots_json JSONB NOT NULL DEFAULT '[]'::jsonb,
        journal_file_id TEXT,
        last_synced_seq BIGINT NOT NULL DEFAULT 0,
        schema_version INTEGER NOT NULL DEFAULT 1,
        sync_status TEXT NOT NULL DEFAULT 'pending',
        attempt_count INTEGER NOT NULL DEFAULT 0,
        next_retry_at TIMESTAMPTZ,
        last_error TEXT,
        last_verified_at TIMESTAMPTZ,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, owner_uid, collection_name)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_col_sync_status
        ON workspace_drive_collection_sync (workspace_id, sync_status)`,
    ],
  },
  {
    version: 7,
    name: '007_stage2_sync_leases_and_other_folders',
    statements: [
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_sync_started_at TIMESTAMPTZ`,
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_sync_lease_expires_at TIMESTAMPTZ`,
      `ALTER TABLE sync_operations
        ADD COLUMN IF NOT EXISTS drive_sync_lease_owner TEXT`,
      `CREATE INDEX IF NOT EXISTS idx_sync_ops_drive_lease
        ON sync_operations (workspace_id, drive_sync_status, drive_sync_lease_expires_at)`,
      `ALTER TABLE workspace_member_drive_folders
        ADD COLUMN IF NOT EXISTS other_collections_folder_id TEXT`,
    ],
  },
  {
    version: 8,
    name: '008_drive_pull_audits',
    statements: [
      `CREATE TABLE IF NOT EXISTS drive_pull_audits (
        pull_id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        actor_uid TEXT NOT NULL,
        actor_role TEXT NOT NULL,
        apply_mode TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'running',
        collections_checked INTEGER NOT NULL DEFAULT 0,
        restored_count INTEGER NOT NULL DEFAULT 0,
        skipped_identical_count INTEGER NOT NULL DEFAULT 0,
        preserved_pg_count INTEGER NOT NULL DEFAULT 0,
        conflict_count INTEGER NOT NULL DEFAULT 0,
        tombstones_preserved_count INTEGER NOT NULL DEFAULT 0,
        error_count INTEGER NOT NULL DEFAULT 0,
        stage1_fallback_used BOOLEAN NOT NULL DEFAULT FALSE,
        details_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        error_message TEXT,
        started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        completed_at TIMESTAMPTZ
      )`,
      `CREATE INDEX IF NOT EXISTS idx_drive_pull_audits_ws_started
        ON drive_pull_audits (workspace_id, started_at DESC)`,
    ],
  },
  {
    version: 9,
    name: '009_drive_folder_identity_registry',
    statements: [
      `CREATE TABLE IF NOT EXISTS workspace_drive_folder_identities (
        workspace_id TEXT NOT NULL REFERENCES workspace_drive_connections(workspace_id) ON DELETE RESTRICT,
        folder_key TEXT NOT NULL,
        owner_uid TEXT,
        folder_type TEXT NOT NULL,
        drive_folder_id TEXT NOT NULL,
        parent_folder_id TEXT,
        folder_name TEXT NOT NULL,
        previous_drive_folder_id TEXT,
        verification_status TEXT NOT NULL DEFAULT 'verified',
        replaced_at TIMESTAMPTZ,
        verified_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, folder_key)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_folder_ids_lookup
        ON workspace_drive_folder_identities (workspace_id, owner_uid, folder_type)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_folder_ids_drive_id
        ON workspace_drive_folder_identities (workspace_id, drive_folder_id)`,
    ],
  },
  {
    version: 10,
    name: '010_restoration_cooldown_and_tracking',
    statements: [
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS last_hydrated_at TIMESTAMPTZ`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS hydration_status TEXT NOT NULL DEFAULT 'idle'`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS hydrated_watermark BIGINT NOT NULL DEFAULT 0`,
      `ALTER TABLE sync_workspace_state
        ADD COLUMN IF NOT EXISTS hydration_last_error TEXT`,
      `CREATE TABLE IF NOT EXISTS workspace_drive_restoration_tasks (
        workspace_id TEXT NOT NULL,
        owner_uid TEXT NOT NULL,
        collection_name TEXT NOT NULL,
        status TEXT NOT NULL DEFAULT 'pending',
        restored_watermark BIGINT NOT NULL DEFAULT 0,
        restored_count INTEGER NOT NULL DEFAULT 0,
        last_error TEXT,
        verified_at TIMESTAMPTZ,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, owner_uid, collection_name)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_restoration_tasks_status
        ON workspace_drive_restoration_tasks (workspace_id, status)`,
    ],
  },
  {
    version: 11,
    name: '011_performance_and_dedup_indexes',
    nonTransactional: true,
    statements: [
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_sync_records_ws_mod_active_seq
        ON sync_records (workspace_id, module, is_deleted, last_seq_no ASC)`,
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_sync_records_ws_mod_owner_active_seq
        ON sync_records (workspace_id, module, owner_uid, is_deleted, last_seq_no ASC)`,
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_sync_records_contacts_email_norm
        ON sync_records (workspace_id, LOWER(TRIM(COALESCE(data_json->>'email', ''))))
        WHERE module = 'contacts' AND is_deleted = FALSE`,
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_sync_records_companies_name_norm
        ON sync_records (workspace_id, LOWER(TRIM(regexp_replace(COALESCE(data_json->>'name', ''), '\\s+', ' ', 'g'))))
        WHERE module = 'companies' AND is_deleted = FALSE`,
      `CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_sync_ops_ws_unsynced_seq
        ON sync_operations (workspace_id, seq_no ASC)
        WHERE COALESCE(drive_sync_status, 'pending') <> 'synced'`,
    ],
  },
  {
    version: 12,
    name: '012_workspace_ownership_invites_and_handover',
    statements: [
      `CREATE TABLE IF NOT EXISTS workspace_accounts (
        uid TEXT PRIMARY KEY,
        email TEXT NOT NULL,
        display_name TEXT NOT NULL DEFAULT '',
        account_type TEXT NOT NULL DEFAULT 'personal' CHECK (account_type IN ('personal', 'company_member', 'company_admin')),
        active_workspace_id TEXT,
        email_verified BOOLEAN NOT NULL DEFAULT FALSE,
        is_platform_super_admin BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE TABLE IF NOT EXISTS workspace_records (
        workspace_id TEXT PRIMARY KEY,
        name TEXT NOT NULL,
        company_admin_uid TEXT NOT NULL,
        plan_key TEXT NOT NULL DEFAULT 'unactivated',
        subscription_status TEXT NOT NULL DEFAULT 'unactivated' CHECK (subscription_status IN ('unactivated', 'active', 'past_due', 'suspended', 'expired')),
        seat_limit INTEGER NOT NULL DEFAULT 0 CHECK (seat_limit >= 0),
        origin_payment_id TEXT,
        created_from_purchase BOOLEAN NOT NULL DEFAULT FALSE,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_records_origin_payment
        ON workspace_records (origin_payment_id)
        WHERE origin_payment_id IS NOT NULL`,
      `CREATE TABLE IF NOT EXISTS workspace_memberships (
        workspace_id TEXT NOT NULL,
        user_id TEXT NOT NULL,
        role TEXT NOT NULL CHECK (role IN ('company_admin', 'company_staff')),
        status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'suspended', 'revoked')),
        email TEXT NOT NULL DEFAULT '',
        display_name TEXT NOT NULL DEFAULT '',
        invited_by_uid TEXT,
        invite_id TEXT,
        joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        revoked_at TIMESTAMPTZ,
        revoked_by_uid TEXT,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (workspace_id, user_id)
      )`,
      // Database-enforced invariant: at most ONE active Company Admin per workspace.
      `CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_memberships_single_active_admin
        ON workspace_memberships (workspace_id)
        WHERE role = 'company_admin' AND status = 'active'`,
      `CREATE INDEX IF NOT EXISTS idx_ws_memberships_user
        ON workspace_memberships (user_id, status)`,
      `CREATE TABLE IF NOT EXISTS workspace_processed_payments (
        payment_id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        purchaser_uid TEXT NOT NULL,
        plan_key TEXT NOT NULL,
        seat_limit INTEGER NOT NULL CHECK (seat_limit >= 0),
        status TEXT NOT NULL CHECK (status IN ('succeeded', 'failed', 'pending')),
        processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE TABLE IF NOT EXISTS workspace_invite_codes (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        code_hash TEXT NOT NULL UNIQUE,
        code_prefix TEXT NOT NULL DEFAULT '',
        bound_email TEXT,
        assigned_role TEXT NOT NULL DEFAULT 'company_staff' CHECK (assigned_role = 'company_staff'),
        max_uses INTEGER NOT NULL DEFAULT 1 CHECK (max_uses >= 1 AND max_uses <= 500),
        used_count INTEGER NOT NULL DEFAULT 0 CHECK (used_count >= 0 AND used_count <= max_uses),
        status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'exhausted', 'revoked', 'expired')),
        created_by_uid TEXT NOT NULL,
        expires_at TIMESTAMPTZ NOT NULL,
        revoked_at TIMESTAMPTZ,
        revoked_by_uid TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_invite_codes_ws_status
        ON workspace_invite_codes (workspace_id, status)`,
      `CREATE TABLE IF NOT EXISTS workspace_invite_redemptions (
        invite_id TEXT NOT NULL,
        workspace_id TEXT NOT NULL,
        user_id TEXT NOT NULL,
        redeemed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (invite_id, user_id)
      )`,
      `CREATE TABLE IF NOT EXISTS workspace_admin_transfers (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        previous_admin_uid TEXT NOT NULL,
        proposed_admin_uid TEXT NOT NULL,
        status TEXT NOT NULL CHECK (status IN (
          'initiated',
          'drive_readiness_checked',
          'pg_transferred',
          'firestore_sync_pending',
          'completed',
          'failed_recoverable',
          'cancelled',
          'expired'
        )),
        confirm_token_hash TEXT,
        confirm_token_expires_at TIMESTAMPTZ,
        confirm_token_used_at TIMESTAMPTZ,
        idempotency_key TEXT,
        drive_type TEXT NOT NULL DEFAULT 'unknown' CHECK (drive_type IN ('my_drive', 'shared_drive', 'disconnected', 'unknown')),
        drive_readiness_status TEXT NOT NULL DEFAULT 'pending' CHECK (drive_readiness_status IN ('pending', 'ready', 'requires_oauth', 'requires_manual_sharing', 'blocked')),
        oauth_reauthorization_required BOOLEAN NOT NULL DEFAULT FALSE,
        firestore_sync_status TEXT NOT NULL DEFAULT 'pending' CHECK (firestore_sync_status IN ('pending', 'synced', 'failed_retryable', 'not_configured')),
        initiated_by_uid TEXT NOT NULL,
        confirmed_at TIMESTAMPTZ,
        completed_at TIMESTAMPTZ,
        failure_code TEXT,
        failure_detail TEXT,
        retry_count INTEGER NOT NULL DEFAULT 0,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        CHECK (previous_admin_uid <> proposed_admin_uid)
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_admin_transfers_active
        ON workspace_admin_transfers (workspace_id)
        WHERE status IN ('initiated', 'drive_readiness_checked', 'pg_transferred', 'firestore_sync_pending', 'failed_recoverable')`,
      `CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_admin_transfers_idempotency
        ON workspace_admin_transfers (workspace_id, idempotency_key)
        WHERE idempotency_key IS NOT NULL`,
      `CREATE TABLE IF NOT EXISTS workspace_drive_handover_migrations (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        handover_kind TEXT NOT NULL CHECK (handover_kind IN ('admin_transfer', 'staff_departure')),
        source_owner_uid TEXT NOT NULL,
        destination_owner_uid TEXT NOT NULL,
        drive_type TEXT NOT NULL CHECK (drive_type IN ('my_drive_personal', 'my_drive_workspace', 'shared_drive', 'unknown')),
        status TEXT NOT NULL CHECK (status IN (
          'initiated',
          'source_authorization_pending',
          'destination_authorization_pending',
          'inventory_in_progress',
          'ownership_transfer_in_progress',
          'copy_in_progress',
          'verification_in_progress',
          'cutover_ready',
          'destination_activated',
          'old_connection_retirement_pending',
          'completed',
          'failed_recoverable'
        )),
        source_root_folder_id TEXT,
        destination_root_folder_id TEXT,
        source_google_account TEXT,
        destination_google_account TEXT,
        estimated_size_bytes BIGINT NOT NULL DEFAULT 0,
        total_discovered_folders INTEGER NOT NULL DEFAULT 0,
        total_discovered_files INTEGER NOT NULL DEFAULT 0,
        ownership_transfers_requested INTEGER NOT NULL DEFAULT 0,
        ownership_transfers_accepted INTEGER NOT NULL DEFAULT 0,
        files_copied INTEGER NOT NULL DEFAULT 0,
        files_verified INTEGER NOT NULL DEFAULT 0,
        files_skipped INTEGER NOT NULL DEFAULT 0,
        files_failed INTEGER NOT NULL DEFAULT 0,
        inventory_watermark_seq BIGINT NOT NULL DEFAULT 0,
        checkpoint_cursor TEXT,
        last_error_code TEXT,
        last_error_message TEXT,
        idempotency_key TEXT,
        started_by_uid TEXT NOT NULL,
        activated_at TIMESTAMPTZ,
        completed_at TIMESTAMPTZ,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_drive_handover_active
        ON workspace_drive_handover_migrations (workspace_id, handover_kind, source_owner_uid)
        WHERE status NOT IN ('completed', 'failed_recoverable')`,
      `CREATE TABLE IF NOT EXISTS workspace_drive_handover_items (
        migration_id TEXT NOT NULL,
        source_drive_id TEXT NOT NULL,
        destination_drive_id TEXT,
        source_parent_id TEXT,
        destination_parent_id TEXT,
        item_kind TEXT NOT NULL CHECK (item_kind IN ('folder', 'file')),
        mime_type TEXT NOT NULL DEFAULT 'application/octet-stream',
        size_bytes BIGINT NOT NULL DEFAULT 0,
        source_sha256 TEXT,
        destination_sha256 TEXT,
        transfer_strategy TEXT NOT NULL CHECK (transfer_strategy IN ('preserve_shared_drive', 'ownership_transfer', 'copy_stream', 'skip')),
        status TEXT NOT NULL CHECK (status IN (
          'pending',
          'ownership_requested',
          'ownership_accepted',
          'copied',
          'verified',
          'skipped',
          'failed'
        )),
        skip_reason TEXT,
        error_code TEXT,
        error_message TEXT,
        attempts INTEGER NOT NULL DEFAULT 0,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        PRIMARY KEY (migration_id, source_drive_id)
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_handover_items_status
        ON workspace_drive_handover_items (migration_id, status)`,
      `CREATE TABLE IF NOT EXISTS workspace_ownership_audit_events (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        transfer_id TEXT,
        actor_uid TEXT NOT NULL,
        previous_admin_uid TEXT,
        new_admin_uid TEXT,
        operation TEXT NOT NULL,
        result TEXT NOT NULL CHECK (result IN ('allowed', 'succeeded', 'blocked', 'failed', 'pending')),
        failure_code TEXT,
        details_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_ownership_audit_ws_created
        ON workspace_ownership_audit_events (workspace_id, created_at DESC)`,
    ],
  },
  {
    version: 13,
    name: 'admin_transfer_and_authority_outbox_v1',
    statements: [
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS firestore_synced BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS old_admin_claims_updated BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS new_admin_claims_updated BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS old_admin_tokens_revoked BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS new_admin_tokens_revoked BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMPTZ`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS last_attempt_at TIMESTAMPTZ`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS lease_owner TEXT`,
      `ALTER TABLE workspace_admin_transfers
         ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ`,
      `CREATE TABLE IF NOT EXISTS workspace_authority_outbox (
        id TEXT PRIMARY KEY,
        operation_type TEXT NOT NULL CHECK (operation_type IN ('admin_transfer_sync', 'staff_departure_revoke')),
        workspace_id TEXT NOT NULL,
        entity_id TEXT NOT NULL,
        actor_uid TEXT NOT NULL,
        target_uid TEXT NOT NULL,
        payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
        status TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed_permanent')),
        attempts INTEGER NOT NULL DEFAULT 0,
        max_attempts INTEGER NOT NULL DEFAULT 8,
        next_retry_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        last_attempt_at TIMESTAMPTZ,
        lease_owner TEXT,
        lease_expires_at TIMESTAMPTZ,
        firestore_synced BOOLEAN NOT NULL DEFAULT FALSE,
        claims_updated BOOLEAN NOT NULL DEFAULT FALSE,
        tokens_revoked BOOLEAN NOT NULL DEFAULT FALSE,
        last_error_code TEXT,
        last_error_message TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        completed_at TIMESTAMPTZ
      )`,
      `CREATE UNIQUE INDEX IF NOT EXISTS idx_ws_authority_outbox_op_entity
        ON workspace_authority_outbox (operation_type, workspace_id, entity_id)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_authority_outbox_due
        ON workspace_authority_outbox (status, next_retry_at)
        WHERE status IN ('pending', 'processing')`,
      `CREATE TABLE IF NOT EXISTS workspace_staff_departures (
        id TEXT PRIMARY KEY,
        workspace_id TEXT NOT NULL,
        departing_staff_uid TEXT NOT NULL,
        actor_uid TEXT NOT NULL,
        reason TEXT,
        seat_released BOOLEAN NOT NULL DEFAULT FALSE,
        pg_revoked BOOLEAN NOT NULL DEFAULT TRUE,
        firestore_revoked BOOLEAN NOT NULL DEFAULT FALSE,
        tokens_revoked BOOLEAN NOT NULL DEFAULT FALSE,
        sync_status TEXT NOT NULL CHECK (sync_status IN ('completed', 'sync_pending', 'failed_recoverable')),
        outbox_id TEXT,
        handover_migration_id TEXT,
        failure_code TEXT,
        failure_detail TEXT,
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        completed_at TIMESTAMPTZ
      )`,
      `CREATE INDEX IF NOT EXISTS idx_ws_staff_departures_ws_uid
        ON workspace_staff_departures (workspace_id, departing_staff_uid, created_at DESC)`,
    ],
  },
  {
    version: 14,
    name: 'drive_handover_real_execution_v1',
    statements: [
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS source_token_ref TEXT`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS destination_token_ref TEXT`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS source_authorized_at TIMESTAMPTZ`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS destination_authorized_at TIMESTAMPTZ`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS shared_drive_id TEXT`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS pending_folder_queue_json JSONB NOT NULL DEFAULT '[]'::jsonb`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS lease_owner TEXT`,
      `ALTER TABLE workspace_drive_handover_migrations
         ADD COLUMN IF NOT EXISTS lease_expires_at TIMESTAMPTZ`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS source_name TEXT NOT NULL DEFAULT ''`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS is_shortcut BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS shortcut_target_id TEXT`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS owned_by_me BOOLEAN NOT NULL DEFAULT FALSE`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS can_copy BOOLEAN NOT NULL DEFAULT TRUE`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS drive_owner_email TEXT`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS md5_checksum TEXT`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS resumable_session_uri TEXT`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS bytes_transferred BIGINT NOT NULL DEFAULT 0`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS verification_details_json JSONB NOT NULL DEFAULT '{}'::jsonb`,
      `ALTER TABLE workspace_drive_handover_items
         ADD COLUMN IF NOT EXISTS verified_at TIMESTAMPTZ`,
      `ALTER TABLE oauth_pending_states
         ADD COLUMN IF NOT EXISTS purpose TEXT NOT NULL DEFAULT 'workspace_connect'`,
      `ALTER TABLE oauth_pending_states
         ADD COLUMN IF NOT EXISTS handover_migration_id TEXT`,
      `ALTER TABLE oauth_pending_states
         ADD COLUMN IF NOT EXISTS handover_role TEXT`,
    ],
  },
  {
    version: 15,
    name: '015_phase4_integrity_fks_and_admin_invariant',
    statements: [
      // Supporting indexes for FK lookups, handover lease recovery, and outbox joins
      `CREATE INDEX IF NOT EXISTS idx_ws_processed_payments_ws
         ON workspace_processed_payments (workspace_id)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_admin_transfers_ws_status
         ON workspace_admin_transfers (workspace_id, status)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_drive_handover_mig_lease
         ON workspace_drive_handover_migrations (status, lease_expires_at)`,
      `CREATE INDEX IF NOT EXISTS idx_ws_staff_departures_outbox
         ON workspace_staff_departures (outbox_id)
         WHERE outbox_id IS NOT NULL`,
      `CREATE INDEX IF NOT EXISTS idx_ws_invite_redemptions_ws_user
         ON workspace_invite_redemptions (workspace_id, user_id)`,

      // Safe non-destructive foreign keys: created NOT VALID so pre-existing legacy orphan rows
      // never fail migration or delete customer data, and VALIDATED only when zero orphans exist.
      `DO $$
      DECLARE
        rec RECORD;
        orphan_count BIGINT;
      BEGIN
        FOR rec IN SELECT * FROM (VALUES
          ('workspace_records', 'fk_ws_records_admin_account', 'company_admin_uid', 'workspace_accounts', 'uid', 'NO ACTION'),
          ('workspace_memberships', 'fk_ws_memberships_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_memberships', 'fk_ws_memberships_account', 'user_id', 'workspace_accounts', 'uid', 'RESTRICT'),
          ('workspace_processed_payments', 'fk_ws_processed_payments_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_invite_codes', 'fk_ws_invite_codes_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_invite_redemptions', 'fk_ws_invite_redemptions_invite', 'invite_id', 'workspace_invite_codes', 'id', 'RESTRICT'),
          ('workspace_invite_redemptions', 'fk_ws_invite_redemptions_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_admin_transfers', 'fk_ws_admin_transfers_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_drive_handover_migrations', 'fk_ws_drive_handover_migrations_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_drive_handover_items', 'fk_ws_drive_handover_items_migration', 'migration_id', 'workspace_drive_handover_migrations', 'id', 'CASCADE'),
          ('workspace_authority_outbox', 'fk_ws_authority_outbox_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT'),
          ('workspace_staff_departures', 'fk_ws_staff_departures_workspace', 'workspace_id', 'workspace_records', 'workspace_id', 'RESTRICT')
        ) AS t(tbl, cname, col, ref_tbl, ref_col, on_del)
        LOOP
          IF NOT EXISTS (
            SELECT 1 FROM pg_constraint c
            JOIN pg_class cl ON cl.oid = c.conrelid
            JOIN pg_namespace ns ON ns.oid = cl.relnamespace
            WHERE ns.nspname = current_schema()
              AND cl.relname = rec.tbl
              AND c.conname = rec.cname
          ) THEN
            EXECUTE format(
              'ALTER TABLE %I ADD CONSTRAINT %I FOREIGN KEY (%I) REFERENCES %I (%I) ON DELETE %s NOT VALID',
              rec.tbl, rec.cname, rec.col, rec.ref_tbl, rec.ref_col, rec.on_del
            );
          END IF;

          EXECUTE format(
            'SELECT COUNT(*) FROM %I child WHERE child.%I IS NOT NULL AND NOT EXISTS (SELECT 1 FROM %I parent WHERE parent.%I = child.%I)',
            rec.tbl, rec.col, rec.ref_tbl, rec.ref_col, rec.col
          ) INTO orphan_count;

          IF orphan_count = 0 THEN
            EXECUTE format('ALTER TABLE %I VALIDATE CONSTRAINT %I', rec.tbl, rec.cname);
          END IF;
        END LOOP;
      END
      $$`,

      // Transaction-aware deferred constraint trigger enforcing >= 1 active Company Admin
      // on every workspace present in workspace_records (paired with unique partial index
      // idx_ws_memberships_single_active_admin which enforces <= 1 active Company Admin).
      `CREATE OR REPLACE FUNCTION veylo_enforce_active_company_admin()
      RETURNS TRIGGER AS $$
      DECLARE
        target_ws_id TEXT;
        ws_exists BOOLEAN;
        active_admin_count INTEGER;
      BEGIN
        target_ws_id := COALESCE(NEW.workspace_id, OLD.workspace_id);
        IF target_ws_id IS NULL THEN
          RETURN NULL;
        END IF;

        SELECT EXISTS (
          SELECT 1 FROM workspace_records WHERE workspace_id = target_ws_id
        ) INTO ws_exists;

        IF NOT ws_exists THEN
          RETURN NULL;
        END IF;

        SELECT COUNT(*)::int
        INTO active_admin_count
        FROM workspace_memberships
        WHERE workspace_id = target_ws_id
          AND role = 'company_admin'
          AND status = 'active';

        IF active_admin_count < 1 THEN
          RAISE EXCEPTION 'Workspace % must retain exactly one active Company Admin (found 0 at commit).', target_ws_id
            USING ERRCODE = '23514';
        END IF;

        RETURN NULL;
      END;
      $$ LANGUAGE plpgsql`,

      `DROP TRIGGER IF EXISTS trg_ws_memberships_ensure_active_admin ON workspace_memberships`,

      `CREATE CONSTRAINT TRIGGER trg_ws_memberships_ensure_active_admin
       AFTER INSERT OR UPDATE OR DELETE ON workspace_memberships
       DEFERRABLE INITIALLY DEFERRED
       FOR EACH ROW
       EXECUTE FUNCTION veylo_enforce_active_company_admin()`,
    ],
  },
];

export async function runPostgresSyncMigrations(
  executor: PostgresExecutor
): Promise<{ appliedVersions: number[]; currentVersion: number }> {
  await executor.query(`
    CREATE TABLE IF NOT EXISTS schema_migrations (
      version INTEGER PRIMARY KEY,
      name TEXT NOT NULL,
      applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
    )
  `);

  const appliedRes = await executor.query<{ version: number }>(
    'SELECT version FROM schema_migrations ORDER BY version ASC'
  );
  const alreadyApplied = new Set(appliedRes.rows.map((r) => Number(r.version)));
  const newlyApplied: number[] = [];

  for (const migration of POSTGRES_SYNC_MIGRATIONS) {
    if (alreadyApplied.has(migration.version)) {
      continue;
    }
    if (migration.nonTransactional) {
      await executor.withAdvisoryLock(`schema_migration_${migration.version}`, async () => {
        const checkAgain = await executor.query<{ version: number }>(
          'SELECT version FROM schema_migrations WHERE version = $1',
          [migration.version]
        );
        if (checkAgain.rows.length > 0) {
          return;
        }
        const isLivePg = executor.backendKind === 'pg';
        for (const stmt of migration.statements) {
          // On live PostgreSQL, recover from any previously interrupted CREATE INDEX CONCURRENTLY
          // that left an INVALID index before re-issuing CREATE INDEX CONCURRENTLY IF NOT EXISTS.
          if (isLivePg) {
            const idxMatch = stmt.match(
              /CREATE\s+(?:UNIQUE\s+)?INDEX\s+CONCURRENTLY\s+IF\s+NOT\s+EXISTS\s+([a-zA-Z0-9_]+)/i
            );
            if (idxMatch?.[1]) {
              const idxName = idxMatch[1];
              const invalidCheck = await executor.query<{ index_name: string }>(
                `SELECT c.relname AS index_name
                 FROM pg_index i
                 JOIN pg_class c ON c.oid = i.indexrelid
                 JOIN pg_namespace n ON n.oid = c.relnamespace
                 WHERE n.nspname = current_schema()
                   AND c.relname = $1
                   AND i.indisvalid = FALSE`,
                [idxName]
              );
              if (invalidCheck.rows.length > 0) {
                await executor.query(`DROP INDEX CONCURRENTLY IF EXISTS "${idxName}"`);
              }
            }
          }
          const sql = isLivePg
            ? stmt
            : stmt.replace(/CREATE\s+INDEX\s+CONCURRENTLY\s+IF\s+NOT\s+EXISTS/gi, 'CREATE INDEX IF NOT EXISTS');
          await executor.query(sql);
        }
        await executor.query(
          'INSERT INTO schema_migrations (version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING',
          [migration.version, migration.name]
        );
        newlyApplied.push(migration.version);
      });
      continue;
    }
    await executor.transaction(async (tx) => {
      const checkAgain = await tx.query<{ version: number }>(
        'SELECT version FROM schema_migrations WHERE version = $1',
        [migration.version]
      );
      if (checkAgain.rows.length > 0) {
        return;
      }
      for (const stmt of migration.statements) {
        await tx.query(stmt);
      }
      await tx.query(
        'INSERT INTO schema_migrations (version, name) VALUES ($1, $2) ON CONFLICT (version) DO NOTHING',
        [migration.version, migration.name]
      );
      newlyApplied.push(migration.version);
    });
  }

  const latestVersion = POSTGRES_SYNC_MIGRATIONS.reduce(
    (max, item) => Math.max(max, item.version),
    0
  );
  return {
    appliedVersions: newlyApplied,
    currentVersion: latestVersion,
  };
}

export const REQUIRED_SYNC_TABLES = [
  'schema_migrations',
  'sync_workspace_state',
  'sync_operations',
  'sync_records',
  'sync_conflicts',
  'sync_archives',
  'sync_consumer_cursors',
  'sync_sse_tickets',
  'feedback_reports',
  'tally_support_receipts',
  'tally_runtime_config',
  'system_announcements',
  'scheduler_links',
  'scheduler_bookings',
  'scheduler_sync_spool',
  'calendar_oauth_tokens',
  'workspace_drive_connections',
  'workspace_member_drive_folders',
  'workspace_shared_drive_folders',
  'workspace_drive_files',
  'workspace_drive_collection_sync',
  'workspace_drive_folder_identities',
  'workspace_drive_restoration_tasks',
  'oauth_pending_states',
  'drive_pull_audits',
  'workspace_accounts',
  'workspace_records',
  'workspace_memberships',
  'workspace_processed_payments',
  'workspace_invite_codes',
  'workspace_invite_redemptions',
  'workspace_admin_transfers',
  'workspace_drive_handover_migrations',
  'workspace_drive_handover_items',
  'workspace_ownership_audit_events',
  'workspace_authority_outbox',
  'workspace_staff_departures',
] as const;

export const REQUIRED_SCHEMA_COLUMNS: ReadonlyArray<{ table: string; column: string }> = [
  // Migration 014 OAuth pending state columns
  { table: 'oauth_pending_states', column: 'purpose' },
  { table: 'oauth_pending_states', column: 'handover_migration_id' },
  { table: 'oauth_pending_states', column: 'handover_role' },
  // Migration 014 handover checkpoint & lease columns
  { table: 'workspace_drive_handover_migrations', column: 'source_token_ref' },
  { table: 'workspace_drive_handover_migrations', column: 'destination_token_ref' },
  { table: 'workspace_drive_handover_migrations', column: 'pending_folder_queue_json' },
  { table: 'workspace_drive_handover_migrations', column: 'lease_owner' },
  { table: 'workspace_drive_handover_migrations', column: 'lease_expires_at' },
  { table: 'workspace_drive_handover_items', column: 'resumable_session_uri' },
  { table: 'workspace_drive_handover_items', column: 'bytes_transferred' },
  { table: 'workspace_drive_handover_items', column: 'verified_at' },
  // Migration 013 authority outbox columns
  { table: 'workspace_authority_outbox', column: 'status' },
  { table: 'workspace_authority_outbox', column: 'lease_owner' },
  { table: 'workspace_authority_outbox', column: 'lease_expires_at' },
  { table: 'workspace_authority_outbox', column: 'next_retry_at' },
  { table: 'workspace_authority_outbox', column: 'firestore_synced' },
  { table: 'workspace_authority_outbox', column: 'claims_updated' },
  { table: 'workspace_authority_outbox', column: 'tokens_revoked' },
];

export const REQUIRED_SCHEMA_INDEXES = [
  'idx_sync_records_ws_mod_active_seq',
  'idx_sync_ops_ws_unsynced_seq',
  'idx_ws_memberships_single_active_admin',
  'idx_ws_authority_outbox_op_entity',
  'idx_ws_authority_outbox_due',
  'idx_ws_drive_handover_active',
  'idx_ws_drive_handover_mig_lease',
  'idx_ws_admin_transfers_active',
] as const;

export const REQUIRED_SCHEMA_FOREIGN_KEYS = [
  'fk_ws_memberships_workspace',
  'fk_ws_memberships_account',
  'fk_ws_processed_payments_workspace',
  'fk_ws_invite_codes_workspace',
  'fk_ws_invite_redemptions_invite',
  'fk_ws_invite_redemptions_workspace',
  'fk_ws_admin_transfers_workspace',
  'fk_ws_drive_handover_migrations_workspace',
  'fk_ws_drive_handover_items_migration',
  'fk_ws_authority_outbox_workspace',
  'fk_ws_staff_departures_workspace',
  'fk_ws_records_admin_account',
] as const;

export const REQUIRED_SCHEMA_TRIGGERS = [
  'trg_ws_memberships_ensure_active_admin',
] as const;

export interface PostgresMigrationStatus {
  currentVersion: number;
  latestExpectedVersion: number;
  appliedVersions: number[];
  requiredTablesPresent: boolean;
  missingTables: string[];
  missingColumns: string[];
  missingIndexes: string[];
  invalidIndexes: string[];
  missingForeignKeys: string[];
  unvalidatedConstraints: string[];
  missingTriggers: string[];
  upToDate: boolean;
}

export async function getPostgresMigrationStatus(
  executor: PostgresExecutor
): Promise<PostgresMigrationStatus> {
  const latestExpectedVersion = POSTGRES_SYNC_MIGRATIONS.reduce(
    (max, item) => Math.max(max, item.version),
    0
  );

  const tablesRes = await executor.query<{ table_name: string }>(
    `SELECT table_name
     FROM information_schema.tables
     WHERE table_schema = current_schema()
       AND table_name = ANY($1::text[])`,
    [REQUIRED_SYNC_TABLES]
  );
  const presentSet = new Set(tablesRes.rows.map((r) => String(r.table_name)));
  const missingTables = REQUIRED_SYNC_TABLES.filter((t) => !presentSet.has(t));

  let appliedVersions: number[] = [];
  if (presentSet.has('schema_migrations')) {
    const migRes = await executor.query<{ version: number }>(
      'SELECT version FROM schema_migrations ORDER BY version ASC'
    );
    appliedVersions = migRes.rows.map((r) => Number(r.version));
  }

  const colTables = [...new Set(REQUIRED_SCHEMA_COLUMNS.map((c) => c.table))];
  const colsRes = await executor.query<{ table_name: string; column_name: string }>(
    `SELECT table_name, column_name
     FROM information_schema.columns
     WHERE table_schema = current_schema()
       AND table_name = ANY($1::text[])`,
    [colTables]
  );
  const presentCols = new Set(colsRes.rows.map((r) => `${r.table_name}.${r.column_name}`));
  const missingColumns = REQUIRED_SCHEMA_COLUMNS
    .filter((c) => !presentCols.has(`${c.table}.${c.column}`))
    .map((c) => `${c.table}.${c.column}`);

  const idxRes = await executor.query<{ index_name: string; indisvalid: boolean }>(
    `SELECT c.relname AS index_name, i.indisvalid
     FROM pg_index i
     JOIN pg_class c ON c.oid = i.indexrelid
     JOIN pg_namespace n ON n.oid = c.relnamespace
     WHERE n.nspname = current_schema()`
  );
  const validIndexes = new Set<string>();
  const invalidIndexes: string[] = [];
  const allIndexes = new Set<string>();
  for (const row of idxRes.rows) {
    const name = String(row.index_name);
    allIndexes.add(name);
    if (row.indisvalid) {
      validIndexes.add(name);
    } else {
      invalidIndexes.push(name);
    }
  }
  const missingIndexes = REQUIRED_SCHEMA_INDEXES.filter((idx) => !allIndexes.has(idx));

  const fkRes = await executor.query<{ conname: string; convalidated: boolean }>(
    `SELECT c.conname, c.convalidated
     FROM pg_constraint c
     JOIN pg_class cl ON cl.oid = c.conrelid
     JOIN pg_namespace ns ON ns.oid = cl.relnamespace
     WHERE ns.nspname = current_schema()
       AND c.contype = 'f'`
  );
  const fkSet = new Set(fkRes.rows.map((r) => String(r.conname)));
  const missingForeignKeys = REQUIRED_SCHEMA_FOREIGN_KEYS.filter((fk) => !fkSet.has(fk));
  const unvalidatedConstraints = fkRes.rows
    .filter((r) => !r.convalidated)
    .map((r) => String(r.conname));

  const trgRes = await executor.query<{ tgname: string }>(
    `SELECT t.tgname
     FROM pg_trigger t
     JOIN pg_class cl ON cl.oid = t.tgrelid
     JOIN pg_namespace ns ON ns.oid = cl.relnamespace
     WHERE ns.nspname = current_schema()
       AND NOT t.tgisinternal
       AND t.tgname = ANY($1::text[])`,
    [REQUIRED_SCHEMA_TRIGGERS]
  );
  const trgSet = new Set(trgRes.rows.map((r) => String(r.tgname)));
  const missingTriggers = REQUIRED_SCHEMA_TRIGGERS.filter((t) => !trgSet.has(t));

  const currentVersion = appliedVersions.reduce((max, v) => Math.max(max, v), 0);
  const requiredTablesPresent = missingTables.length === 0;
  const schemaHealthy =
    requiredTablesPresent &&
    missingColumns.length === 0 &&
    missingIndexes.length === 0 &&
    invalidIndexes.length === 0 &&
    missingForeignKeys.length === 0 &&
    missingTriggers.length === 0;

  return {
    currentVersion,
    latestExpectedVersion,
    appliedVersions,
    requiredTablesPresent,
    missingTables,
    missingColumns,
    missingIndexes,
    invalidIndexes,
    missingForeignKeys,
    unvalidatedConstraints,
    missingTriggers,
    upToDate: schemaHealthy && currentVersion >= latestExpectedVersion,
  };
}
