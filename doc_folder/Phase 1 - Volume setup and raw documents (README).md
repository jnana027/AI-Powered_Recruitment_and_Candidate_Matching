# Recruitment RAG – Phase 1: Volume Setup and Raw Document Generation

Scope: Unity Catalog Volume validation, folder structure, synthetic raw documents (initial + incremental), manifests, validation, and incremental logic that moves only newly arrived files from `recruitment_files` into `incremental_files`.
**Out of scope:** Bronze/Silver/Gold tables, embeddings, Vector Search, RAG.

## 1. Volume architecture

```text
rag_project (catalog)
└── recruitment (schema)
    ├── recruitment_files (volume)            ← landing folder: ALL raw files arrive here
    │   ├── job_descriptions/   25 initial JDs (baseline, never moved) + any newly arrived JDs (until 08 moves them)
    │   ├── resumes/            25 initial resumes (baseline, never moved) + any newly arrived resumes
    │   └── _manifests/         initial_document_manifest.csv (= the baseline), initial_validation_report.json
    └── incremental_files (volume)            ← only the NEW files, moved here by notebook 08
        ├── job_descriptions/   5 NEW (JD-1026…1030, v1) + 3 UPDATED (JD-1003/1008/1015, v2)
        ├── resumes/            5 NEW (CAND-2026…2030, v1) + 3 UPDATED (CAND-2007/2011/2019, v2)
        └── _manifests/         incremental_document_manifest.csv, incremental_validation_report.json,
                                incremental_load_log.csv  ← checkpoint: which files were already moved
```

* **Flow.** All raw files arrive in `recruitment_files`. The first 25 + 25 are the initial baseline. Every file that arrives after that is moved by notebook 08 into `incremental_files`, one run at a time, so `incremental_files` holds only new data.
* **How "new" is decided.** A file is new if its `(file_name, sha256)` is neither in the initial manifest (the baseline) nor in `incremental_load_log.csv` (already moved). A run with nothing new moves nothing.
* **Business ID vs document ID.** `business_id` (`JD-1003`, `CAND-2007`) identifies the job or person and never changes. `document_id` (`DOC-JD-1003-V2`) identifies one version of one file. An updated document keeps its business ID, gets a higher version and records `supersedes_document_id`.
* **`_manifests/` folders** start with `_`, so Spark file listing (and Auto Loader) skips them when reading the data folders.
* **Versioning lives in three places**, and validation checks that all three agree: the file name (`_v2`), the document's embedded metadata (DOCX core properties / PDF keywords: `document_version=2`) and the manifest.

## 2. Notebooks

| Notebook | Purpose | Libraries |
|---|---|---|
| `utils/recruitment_toolkit` | Shared functions: fictional data model, DOCX/PDF renderers, manifests, validators. Loaded through `00`; do not run it directly. | – |
| `00_volume_configuration` | Paths and settings; checks the catalog, schema, volumes and read/write access | – |
| `01_create_and_validate_directories` | Creates missing folders only, then probes each one | – |
| `02_generate_initial_job_descriptions` | 25 DOCX JDs, 11 roles, 16 fictional companies, 3 layouts | python-docx |
| `03_generate_initial_resumes` | 25 PDF resumes, freshers to 12+ years, 10 profile types, 4 layouts | reportlab |
| `04_validate_initial_raw_documents` | Opens every file; checks content and the manifest | python-docx, pypdf |
| `05_generate_incremental_job_descriptions` | Simulates arrivals: writes 5 new + 3 updated JDs into `recruitment_files/job_descriptions/` | python-docx |
| `06_generate_incremental_resumes` | Simulates arrivals: writes 5 new + 3 updated resumes into `recruitment_files/resumes/` | reportlab |
| `08_incremental_move_new_files` | **The incremental logic.** Moves only files that arrived since the last run from `recruitment_files` to `incremental_files` | python-docx, pypdf |
| `07_validate_incremental_documents` | Validates the new/updated documents wherever they currently are, and prints the full Phase 1 summary | python-docx, pypdf |

Each notebook's first cell lists its objective, libraries, input parameters, expected output, validation steps and error handling.

### Source-table assumption (notebooks 05/06)
Notebooks 05 and 06 run `SHOW TABLES IN rag_project.recruitment` and look for `source_job_descriptions` or `source_candidate_profiles` (the column contract is in section E of the toolkit). Your schema currently has no tables, so they print:

> No table 'rag_project.recruitment.source_job_descriptions' found (tables present: none). ASSUMPTION: synthetic source records are generated with the same data model as the initial dataset.

Updated versions are built by regenerating the original record from the fixed seed and then applying a recorded change. The notebook first checks that the record matches the initial manifest (same business ID and company). No table is ever created.

### Built-in test cases for later phases
| Record | Why it exists |
|---|---|
| CAND-2007 (v1) | Matches the overview example: 35 months, "Apache Spark" and "Databricks Lakehouse", Azure ETL work but no explicit ADF. Tests the strict 36-month minimum and the missing-ADF case. |
| CAND-2007 (v2) | Adds Azure Data Factory, backed by project evidence. The missing requirement should flip to matched. |
| CAND-2012 | Mentions Microsoft only as a client. This must not count as Azure, ADF or Fabric experience. |
| CAND-2013 | Writes "Py Spark". Tests skill standardisation. |
| Certifications without a credential ID | Unverified-claim handling. CAND-2019 v2 supplies the missing IDs. |
| JDs marked Strict vs Flexible | Strict minimum vs near-match experience logic. |
| JD-1015 v2 | Minimum experience lowered and made flexible. Tests whether matching results change between versions. |

## 3. Execution instructions

1. **Import** the `Recruitment_RAG` folder into your workspace and keep the `notebooks/utils/` subfolder. Use any one of:
   * Workspace → Import → choose the ZIP file, or
   * a Git folder that contains these files, or
   * CLI: `databricks workspace import-dir ./Recruitment_RAG /Workspace/Users/<you>/Recruitment_RAG`

   The `.py` files start with `# Databricks notebook source`, so they import as notebooks.
2. **Compute:** attach Serverless notebook compute, or a Unity Catalog-enabled cluster in Standard or Dedicated access mode. Volume paths are not available on clusters without Unity Catalog.
3. **Permissions needed:** `USE CATALOG` on `rag_project`, `USE SCHEMA` on `recruitment`, and `READ VOLUME` + `WRITE VOLUME` on both volumes. As owner you already have these.
4. **Run in order:** `00` → `01` → `02` → `03` → `04`. **Review the summary from 04**, then run `05` → `06` → `08` → `07`.
5. **From then on, only `08` is needed.** Whenever new files land in `recruitment_files/job_descriptions/` or `recruitment_files/resumes/` (uploaded or generated), run 08. It moves only those files to `incremental_files`.
   * `transfer_mode = move` (default): after a verified copy, the new file is removed from `recruitment_files`.
   * `transfer_mode = copy`: `recruitment_files` keeps a copy too; the checkpoint still stops it being moved twice.
   * `dry_run = true`: shows what would be moved and changes nothing.
6. Each notebook that needs libraries installs them itself with `%pip install "python-docx>=1.1,<2" "reportlab>=4.0" "pypdf>=4.0"` and then calls `dbutils.library.restartPython()`. On Serverless compute you can add the same three packages in the notebook's *Environment* panel instead.
7. **Re-running is safe.** Existing files are skipped (`SKIPPED_EXISTS`) and their manifest rows are kept. To regenerate files, set the widget `overwrite_existing = true` **and** type `YES` in `confirm_overwrite`.
8. **As a job (optional):** schedule notebook 08 alone, or with a file-arrival trigger on `recruitment_files`, so new arrivals are moved automatically. For the one-time setup, chain the notebooks as Lakeflow Jobs tasks with linear dependencies. Notebooks 04 and 07 raise an error on failure, so the job stops there.

Expected final output of `07`:
```text
INITIAL DATA VALIDATION
Job Description Files:  Expected: 25  Generated: 25  Valid: 25  Invalid: 0
Resume Files:           Expected: 25  Generated: 25  Valid: 25  Invalid: 0
INCREMENTAL DATA VALIDATION
New Job Descriptions: 5   Updated Job Descriptions: 3   Valid / Invalid: 8 / 0
New Resumes: 5            Updated Resumes: 3            Valid / Invalid: 8 / 0
Initial documents unchanged: YES
Unique document IDs: YES
Overall Status: SUCCESS
```

## 4. Manifest columns
`document_id, business_id, document_type, company_name (JD), candidate_id (resume), job_title, file_name, file_path, file_extension, file_size_bytes, sha256, document_version, document_status (NEW/UPDATED), supersedes_document_id, change_summary, dataset (INITIAL/INCREMENTAL), source_origin (SYNTHETIC/SOURCE_TABLE), layout_template, generation_timestamp (UTC ISO-8601)`

The manifests contain no names, e-mails or phone numbers. Bronze can use `sha256` later for duplicate detection.

## 5. Troubleshooting

| Symptom | Cause and fix |
|---|---|
| `Catalog exists … FAILED` or `Schema exists … FAILED` in 00 | Wrong workspace or metastore binding, or a missing `USE CATALOG`/`USE SCHEMA` grant. Check in Catalog Explorer that you can see `rag_project.recruitment`. |
| `Volume path accessible … path not visible to this compute` | The cluster is not Unity Catalog-enabled. Switch to Serverless or a Standard/Dedicated access mode cluster. |
| `Read/write/delete probe` fails with `PermissionError` | Missing write grant. Run: `GRANT READ VOLUME, WRITE VOLUME ON VOLUME rag_project.recruitment.recruitment_files TO \`you@company.com\`` (repeat for `incremental_files`). |
| `ModuleNotFoundError: No module named 'docx'` | Cells ran before the `%pip`/restart cells, or another package called `docx` is installed. Run from the top. The package is `python-docx`, not `docx`. |
| `%pip install` fails or hangs on Serverless | Outbound access to PyPI is blocked in your workspace. Ask an admin to allow PyPI, or point pip at your private mirror (`--index-url`). |
| `Notebook not found: ./utils/recruitment_toolkit` | The folder structure was flattened on import. `utils/` must sit next to `00_volume_configuration`, and `%run` must be alone in its cell. |
| `overwrite_existing=true but confirm_overwrite is not 'YES'` | Intended safeguard. Type `YES` to confirm, or set the overwrite widget back to `false`. |
| 04/07: `file not in manifest` | Something else put a file in a data folder (for example a manual upload). Move it out, or keep test uploads in a separate folder. |
| 04/07: `checksum differs from manifest` | A file was edited or replaced after it was generated. Regenerate it with overwrite + `YES`. |
| 04: `Generated` ≠ `Expected` after changing counts | You lowered `initial_*_count` after a larger run, so older files are still there (02/03 print a warning listing them). Delete the extra files in Catalog Explorer, or set the expected-count widget to match. |
| 05/06: `Business IDs selected for update do not exist in the initial dataset` | The initial count was set below an ID listed in `UPDATED_*_IDS`. Raise the count, or pick other IDs in notebook 00. |
| 05/06: `The initial manifest has no … rows` | Notebooks 02/03 have not run yet, or the manifest was deleted. Run 02 → 04 first. |
| `… has the same required_skills as …` | You changed `GENERATION_SEED` and two records collided. Pick another seed. |
| 08: `REJECTED` | The file has the wrong extension or signature, won't open, or has fewer than 50 words of text (for example a scanned PDF). It stays in `recruitment_files` and is retried on every run until fixed or removed. |
| 08: `CONFLICT` | `incremental_files` already has a *different* file with the same name. Nothing is overwritten. Give an updated document a new version suffix (`_v2`, `_v3`) instead of reusing the name. |
| 08 moves nothing although a file is present | The file is either part of the initial baseline or was already moved earlier with the same name and content (see the log). Change the content or the version in the name. To force a re-move, remove that file's rows from `incremental_load_log.csv`. |
| Where do I create notebook 08? | In the **Workspace** (for example `/Workspace/Users/<you>/Recruitment_RAG/notebooks/`), not in the `recruitment` schema. Unity Catalog schemas only hold tables, volumes, functions and models. The notebook reaches the volumes through their `/Volumes/...` paths. |
| Full reset needed | Delete the files (not the volumes) in Catalog Explorer, or run `dbutils.fs.rm("<folder>", True)` on each data folder and `_manifests/` (this also clears the load checkpoint). Then run 01. This removes the documents permanently. |

## 6. Data privacy note
Every person, company and institution is fictional. E-mails use the reserved `example.com` domain and phone numbers use the reserved `+1-555-01xx` range. Each document is marked as a synthetic test document in its footer and metadata.
