-- Safe migration for a v0.4.4 store with ZERO outstanding execution_leases.
-- Runtime preflight MUST abort if execution_leases contains any rows.
BEGIN IMMEDIATE;
DROP TABLE IF EXISTS execution_leases;
CREATE TABLE execution_leases(
  lease_ref TEXT PRIMARY KEY,
  authorization_id TEXT NOT NULL,
  reservation_epoch_ref TEXT NOT NULL,
  capability_snapshot_ref TEXT NOT NULL,
  capability_epoch TEXT NOT NULL,
  destination_route TEXT NOT NULL,
  destination_instance_ref TEXT NOT NULL,
  destination_is_live INTEGER NOT NULL CHECK(destination_is_live IN (0,1)),
  governed_subject TEXT NOT NULL,
  payload_identity TEXT,
  semantic_effect_key TEXT NOT NULL,
  operation_payload_digest TEXT NOT NULL,
  precondition_digest TEXT NOT NULL,
  valid_until TEXT NOT NULL,
  lease_digest TEXT NOT NULL,
  claimed INTEGER NOT NULL DEFAULT 0 CHECK(claimed IN (0,1)),
  FOREIGN KEY(authorization_id) REFERENCES auth_records(authorization_id),
  UNIQUE(authorization_id,reservation_epoch_ref));
CREATE TABLE IF NOT EXISTS schema_meta(schema_name TEXT PRIMARY KEY, schema_version TEXT NOT NULL);
INSERT OR REPLACE INTO schema_meta(schema_name,schema_version) VALUES('lumen_tam_ledger','0.4.5');
COMMIT;
