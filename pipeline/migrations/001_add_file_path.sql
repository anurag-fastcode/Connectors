-- Migration 001: add file_path column to documents
-- Run: docker exec -i data-ingestion-pg psql -U admin -d data_ingestion < pipeline/migrations/001_add_file_path.sql

ALTER TABLE documents
    ADD COLUMN IF NOT EXISTS file_path TEXT DEFAULT NULL;

COMMENT ON COLUMN documents.file_path IS 'Absolute path to the file on local disk storage.';

CREATE INDEX IF NOT EXISTS idx_documents_file_path
    ON documents (file_path)
    WHERE file_path IS NOT NULL;
