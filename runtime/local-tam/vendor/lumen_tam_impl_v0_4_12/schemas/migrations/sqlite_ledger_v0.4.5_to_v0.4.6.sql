-- v0.4.5 -> v0.4.6 structural migration. Authorization records are integrity-checked and version-rewritten by runtime preflight.
CREATE TABLE IF NOT EXISTS route_admissions(
  route_id TEXT NOT NULL, destination_instance_ref TEXT NOT NULL, source_ref TEXT NOT NULL, admitted INTEGER NOT NULL CHECK(admitted=1), record_digest TEXT NOT NULL,
  PRIMARY KEY(route_id,destination_instance_ref));
