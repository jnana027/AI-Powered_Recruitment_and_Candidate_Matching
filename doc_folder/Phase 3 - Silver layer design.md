# Phase 3 – Silver Layer (notebook 10_silver_transformations)

## Flow
Bronze (`rag_project.bronze_layer`, processing_status = READY_FOR_SILVER)
→ Python parsers run as a Spark UDF (standard library only; no LLM) → `silver_document_parse_log`
→ 7 structured tables + skill taxonomy in `rag_project.silver_layer`.
The run is incremental: only Bronze documents not yet PARSED in the log are processed. Widget `process_mode`: new_and_failed (default) | new_only | reprocess_all.

## Tables
| Table | Grain / purpose |
|---|---|
| silver_document_parse_log | one row per Bronze document: parse_status, validation_status/issues, full parsed JSON (audit + incremental tracker) |
| silver_skill_taxonomy | ~140 standard skills with family, parent skill and aliases |
| silver_candidate_profiles | one row per resume version; is_current; contact; normalized title, seniority; stated vs calculated experience months; education; duplicate flags; clean_text; validation |
| silver_candidate_skills | one row per skill: raw, standard, family, parent, is_mapped, evidence_in_experience |
| silver_candidate_experience | one row per job: raw + normalized title/company, seniority, start/end dates, duration_months, internship flag, responsibilities |
| silver_candidate_projects | one row per project: technologies raw + standardized, description |
| silver_candidate_certifications | name, issuer, year, credential_id, credential_status; is_verified always false |
| silver_job_profiles | one row per JD version; is_current; normalized company/title, seniority, min/max experience (months), STRICT/FLEXIBLE, location, work mode, salary (LPA), certifications, validation |
| silver_job_required_skills | one row per JD skill with requirement_type REQUIRED / PREFERRED |

## Rules
- Skill standardization comes from a controlled taxonomy (e.g. Apache Spark → Spark, Py Spark → PySpark, Azure Data Factory → ADF, Databricks Lakehouse → Databricks). Related technologies keep separate names and are linked through parent_skill (PySpark → Spark). Unknown skills are kept as written with is_mapped = false.
- Experience months are the union of employment months, excluding internships. "Present" counts up to the widget `experience_as_of` (default: end of the previous month). The stated total is compared with the calculated one; a difference of more than 1 month is flagged MISMATCH.
- Versions: all versions are kept, and is_current marks the highest document_version per candidate_id / job_id.
- Duplicates: different candidate_ids sharing an email, phone or name (current versions only) are flagged with is_potential_duplicate and duplicate_group_id. They are never merged automatically.
- Validation: CRITICAL issues (missing ID or name, or ID differs from the file name) make a row INVALID; other issues give WARNING.
- Certifications are claims: credential_status records whether an ID was given, and nothing is marked verified.
- Contact fields (email, phone) are in silver_candidate_profiles; restrict access with Unity Catalog grants or column masks before sharing.

Status: parsers tested locally against the source records of 53 generated documents (all fields matched) and against empty/garbage input (marked INVALID, no crash). The Spark/Delta cells have not yet been run on Databricks.
