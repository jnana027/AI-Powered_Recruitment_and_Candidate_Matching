# Phase 2 – Bronze Layer (notebook 09_bronze_document_ingestion)

## Flow
New files land in recruitment_files → notebook 08 moves them to incremental_files → Bronze reads ONLY
incremental_files/{job_descriptions,resumes}
→ 2 Auto Loader streams (`cloudFiles`, `binaryFile`, `trigger(availableNow=True)`), each with its own checkpoint under
`/Volumes/rag_project/recruitment/incremental_files/_checkpoints/bronze_layer/<source>`
→ `foreachBatch` → text extraction UDF (python-docx / pypdf) → MERGE into three Delta tables.

Each run reads only files its stream has not seen before (Auto Loader checkpoint).

## Tables (rag_project.bronze_layer, Delta, Change Data Feed on)
| Table | Grain | Key columns |
|---|---|---|
| bronze_document_metadata | one row per unique document (by content) | document_key (SHA-256), document_id, business_id, document_type, document_version, file_path, source_volume, file size/mtime, parse_status, parse_error, parser, page/word/char counts, parse_attempts, processing_status, ingestion_run_id, ingestion_timestamp, last_seen_timestamp |
| bronze_candidate_documents | one row per unique resume | document_key, document_id, candidate_id, document_version, file_path, raw_content (BINARY), raw_text, parse_status |
| bronze_job_documents | one row per unique JD | document_key, document_id, job_id, document_version, file_path, raw_content (BINARY), raw_text, parse_status |

## Rules
- document_key = SHA-256 of the bytes. Same file seen again (e.g. moved by notebook 08 from recruitment_files to incremental_files) → no duplicate; only file_path / source_volume / last_seen are updated.
- document_id = DOC-<business_id>-V<version> from the file name; DOC-UNKNOWN-<sha12> when the name does not follow the convention.
- Parsing never stops the pipeline: failures are stored with parse_status = FAILED and a parse_error. Causes include empty file, bad signature, unsupported extension, corrupt file, and fewer than 20 words (scanned PDF, OCR needed).
- processing_status: READY_FOR_SILVER | PARSE_FAILED (retried by the retry cell, up to 3 attempts) | PARSE_FAILED_FINAL.
- raw_content keeps the original bytes, so Bronze does not depend on files staying in the volume.
- Silver should read only rows with processing_status = 'READY_FOR_SILVER' (Change Data Feed is enabled for incremental Silver loads).

Status: parser and file-name logic tested locally on 53 generated documents and failure cases. Spark/Delta/Auto Loader cells have not yet been run on Databricks.
