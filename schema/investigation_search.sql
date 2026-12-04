PRAGMA application_id=1280266826;
PRAGMA user_version=1;
CREATE TABLE cache_run(id TEXT PRIMARY KEY) STRICT;
CREATE TABLE search_document(address TEXT PRIMARY KEY, generation TEXT NOT NULL, record TEXT NOT NULL, text TEXT NOT NULL) STRICT;
CREATE VIRTUAL TABLE search_fts USING fts5(address UNINDEXED, text, tokenize='unicode61');
CREATE TABLE relation_projection(id INTEGER PRIMARY KEY, generation TEXT NOT NULL, source TEXT NOT NULL, target TEXT NOT NULL, label TEXT NOT NULL, qualification TEXT NOT NULL) STRICT;
CREATE INDEX idx_relation_source ON relation_projection(generation,source,id);
CREATE INDEX idx_relation_target ON relation_projection(generation,target,id);
