# AI-Powered Recruitment and Candidate Matching Platform

**Project:** AI-Powered Recruitment and Candidate Matching  
**Technology:** Databricks, PySpark, Delta Lake, RAG, LLM, Vector Search  
**Architecture:** Medallion Architecture (Bronze, Silver, Gold)

---

# Implemented Pipeline — Flow, Architecture and Notebook Run Order

This section describes the pipeline **as implemented** in this workspace (catalog `rag_project`, schemas `bronze_layer`, `silver_layer`, `gold_layer`).

## Implemented Architecture and Flow

```text
        UC VOLUMES (raw source documents)
        /Volumes/rag_project/recruitment/incremental_files/
            resumes/ (PDF, DOCX)   job_descriptions/ (PDF, DOCX)
                        |
                        v   [1] rag_bronze_document_ingestion_2
        +-----------------------------------------------+
        | BRONZE LAYER  (rag_project.bronze_layer)      |
        | Auto Loader ingestion + document parsing      |
        | bronze_candidate_documents                    |
        | bronze_job_documents                          |
        | bronze_document_metadata                      |
        +-----------------------------------------------+
                        |
                        v   [2] silver_transformations_3
        +-----------------------------------------------+
        | SILVER LAYER  (rag_project.silver_layer)      |
        | Text cleaning (AI translate + fix grammar)    |
        | LLM information extraction (ai_query)         |
        | silver_clean_documents, silver_resume_data,   |
        | silver_company_jd, silver_candidate_profiles, |
        | silver_candidate_skills / _experience /       |
        | _projects / _certifications,                  |
        | silver_job_profiles, silver_job_required_skills|
        +-----------------------------------------------+
                        |
                        v   [3] gold_layer-RAG_Pieline
        +-----------------------------------------------+
        | GOLD LAYER  (rag_project.gold)                |
        | Chunk -> Embed -> Index -> RAG                |
        | gold.document_chunks (chunks + embeddings,    |
        |   change data feed enabled)                   |
        | gold.document_chunk_index (Vector Search,     |
        |   Delta Sync, 1024-dim qwen3 embeddings)      |
        | gold.rag_answers (Q&A log with citations)     |
        +-----------------------------------------------+
                        |
                        v
        RAG QUERY FLOW: embed question -> similarity
        search top-k chunks -> LLM answers with [n]
        source citations -> answers saved to gold.rag_answers
```

## Notebook Run Order

Run the notebooks strictly in this order — each layer consumes the previous layer's tables.

| Run order | Notebook | What it does | Reads | Writes |
|---|---|---|---|---|
| 1 | `rag_bronze_document_ingestion_2` | Ingests resume and JD files from UC Volumes with Auto Loader, parses PDF/DOCX text, records metadata and parse status, retries failures and validates counts. | UC Volume files (`resumes/`, `job_descriptions/`) | `bronze_layer.bronze_candidate_documents`, `bronze_job_documents`, `bronze_document_metadata` |
| 2 | `silver_transformations_3` | Cleans extracted text, runs LLM extraction of structured resume and JD fields, builds candidate/job profile tables, detects duplicates and runs validation checks. | Bronze tables | `silver_layer.silver_clean_documents`, `silver_resume_data`, `silver_company_jd`, `silver_candidate_profiles`, `silver_candidate_skills`, `silver_candidate_experience`, `silver_candidate_projects`, `silver_candidate_certifications`, `silver_job_profiles`, `silver_job_required_skills` |
| 3 | `gold_layer-RAG_Pieline` | Chunks the resume text, embeds new/changed chunks, builds and syncs the Vector Search index, then answers questions with a RAG flow (retrieve + LLM with source citations). | `silver_layer.silver_candidate_profiles` | `gold.document_chunks`, `gold.document_chunk_index`, `gold.rag_answers` |

### Within each notebook, run cells top to bottom

- **Bronze:** configuration -> table DDL -> parsers -> ingestion (Auto Loader, availableNow) -> failed-document retry -> validation summary.
- **Silver:** cleaning -> resume extraction -> JD extraction -> batch silver tables -> validation summary. Re-run after every Bronze refresh so the silver tables pick up new documents.
- **Gold:** configuration (widgets) -> chunk the documents -> create + embed `document_chunks` -> build/sync the Vector Search index -> retrieve + generate -> optional batch Q&A. Re-run the embedding cell after new/changed documents; only new or changed chunks are embedded.

### Configuration and operational notes

- The gold notebook is widget-driven: `catalog_name` (`rag_project`), `schema_name` (`gold`), `source_table` (`silver_candidate_profiles`), `id_column` (`candidate_id`), `text_column` (`clean_text`), `vs_endpoint` (`test`). If widgets are changed, re-run the configuration cell so the session picks up new values.
- Embedding model: `databricks-qwen3-embedding-0-6b` (1024 dimensions). LLM: `databricks-meta-llama-3-3-70b-instruct`.
- The Vector Search index is a Delta Sync index (TRIGGERED) on `gold.document_chunks`; after embedding, sync the index before querying. A freshly created endpoint can take up to ~30 minutes to provision before the index becomes ready.
- `silver_ai_extraction.py` (Lakeflow Spark Declarative Pipeline) is an alternative implementation of the same silver extraction tables as the silver notebook cells — run **either** the notebook batch cells **or** the pipeline, never both against the same tables.
- Superseded experiments kept for reference only: `Rag_notebook_1` (early prototype) and `document_chunks_table` (old chunking approach, replaced by the gold notebook).
- If Bronze tables are ever reset, clear the Auto Loader checkpoint directories (`.../_checkpoints/bronze_layer/`) before re-ingesting, otherwise files are skipped as already processed.

---

# 1. Project Overview

The AI-Powered Recruitment and Candidate Matching Platform is designed to connect job seekers with employers using Artificial Intelligence, semantic search, Retrieval-Augmented Generation (RAG), and Large Language Models (LLMs).

The platform analyzes candidate resumes and employer Job Descriptions (JDs), identifies relevant candidates, evaluates matching requirements, and provides explainable matching results to recruiters.

## 1.1 Business Context

A recruitment platform connects two types of customers:

**1. Job Seekers**

People looking for job opportunities. They create profiles, upload resumes, and search for suitable job openings.

**2. Employers**

Organizations such as Cozentus, Deloitte, TCS, Infosys, Accenture, Microsoft, and Adobe that publish job openings and search for suitable candidates.

**Example:**

Suppose Cozentus has an opening for a Data Engineer. Cozentus provides the Job Description to the recruitment platform.

The platform searches its candidate database, identifies profiles matching the job requirements, evaluates their skills and experience, and presents relevant candidate profiles to the employer for further recruitment.

---

# 2. Problem Statement

Traditional recruitment systems primarily depend on keyword-based matching techniques such as SQL LIKE conditions and Python regular expressions.

These approaches have limitations:

- They depend heavily on exact keyword matching.
- They may miss semantically equivalent skills.
- They cannot reliably understand the context of candidate experience.
- They may not distinguish between similar technologies.
- They provide limited explanations for why a candidate matches a JD.

**Example:**

A Job Description requires:

- Python
- PySpark
- Databricks
- Azure Data Factory
- 3 years of data engineering experience

A candidate resume mentions:

- Python development
- Apache Spark
- Databricks Lakehouse
- Azure-based ETL pipelines
- 2 years and 11 months of experience

Traditional keyword matching may miss some relevant skills.

The proposed solution uses semantic matching and structured validation to identify relevant experience while clearly highlighting missing or unverified requirements.

---

# 3. Project Objectives

1. Automate resume and Job Description processing.
2. Extract structured information from PDF and DOCX documents.
3. Build standardized candidate and job profiles.
4. Implement semantic search using embeddings.
5. Use Databricks Vector Search for retrieving relevant candidates.
6. Apply RAG and LLMs for contextual evaluation.
7. Generate candidate matching scores.
8. Identify matched and missing requirements.
9. Provide evidence-based explanations.
10. Support two-way matching:
    - Job Description to Candidate.
    - Candidate to Job Description.
11. Provide recruiters with transparent matching results.

---

# 4. Functional Requirements

## 4.1 Candidate Management

- Upload candidate resumes.
- Support PDF and DOCX formats.
- Extract candidate name and professional details.
- Extract technical skills and tools.
- Extract work experience and employment history.
- Extract projects and responsibilities.
- Extract certifications and educational qualifications.
- Create structured candidate profiles.
- Maintain candidate profile information.
- Support resume updates and duplicate detection.

## 4.2 Job Description Management

- Upload employer Job Descriptions.
- Extract job title and job role.
- Extract required technical skills.
- Extract responsibilities.
- Extract required certifications.
- Extract minimum years of experience.
- Extract preferred qualifications.
- Extract employer and job-location information.
- Create structured Job Description profiles.

## 4.3 Candidate Matching

- Match candidate profiles against Job Descriptions.
- Identify exact and semantically related skills.
- Evaluate work experience.
- Evaluate project relevance.
- Evaluate certification requirements.
- Calculate matching scores.
- Identify matched requirements.
- Identify missing requirements.
- Identify partially matched requirements.
- Generate explanations with supporting resume evidence.

## 4.4 Recruiter Dashboard

- Display ranked candidate profiles.
- Display candidate matching scores.
- Show matched and missing skills.
- Show experience comparisons.
- Show certification verification status.
- Provide matching explanations.
- Allow recruiters to review and shortlist candidates.

## 4.5 Two-Way Matching

**JD-to-Candidate Matching**

An employer submits a JD, and the platform identifies relevant candidates.

**Candidate-to-JD Matching**

A candidate uploads a resume, and the platform identifies suitable job opportunities.

---

# 5. Non-Functional Requirements

- Scalability for increasing resume and JD volumes.
- Reliable document processing.
- Secure storage of candidate information.
- Role-based access control.
- Data privacy and consent management.
- Monitoring and logging.
- Reusable data-processing components.
- Fault tolerance and retry mechanisms.
- Performance optimization.
- Explainable AI results.
- Human review before recruitment decisions.

---

# 6. Proposed Technology Stack

| Component | Technology |
|---|---|
| Data Platform | Databricks |
| Programming | Python |
| Data Processing | PySpark |
| Storage | Delta Lake |
| Architecture | Medallion Architecture |
| Governance | Unity Catalog |
| Document Storage | Unity Catalog Volumes |
| File Ingestion | Auto Loader / Databricks Workflows |
| Document Parsing | Docling / OCR |
| Embeddings | Embedding Models |
| Vector Database | Databricks Vector Search |
| AI Model | LLM |
| AI Architecture | RAG |
| Experiment Tracking | MLflow |
| Orchestration | Lakeflow Jobs |
| Reporting | Databricks SQL / Dashboards |

---

# 7. High-Level Architecture

```text
              SOURCE DOCUMENTS
                     |
          +----------+----------+
          |                     |
     Candidate Resumes      Job Descriptions
       PDF / DOCX             PDF / DOCX
          |                     |
          +----------+----------+
                     |
               DATA INGESTION
                     |
              BRONZE LAYER
          Raw extracted documents
                     |
              SILVER LAYER
       Cleaning and standardization
                     |
               GOLD LAYER
       Structured candidate and JD
                profiles
                     |
              EMBEDDING MODEL
                     |
             VECTOR SEARCH
                     |
                RETRIEVAL
                     |
               RAG PIPELINE
                     |
                LLM ENGINE
                     |
          CANDIDATE MATCHING ENGINE
                     |
          +----------+----------+
          |                     |
     Match Scores          Explanations
          |                     |
          +----------+----------+
                     |
             RECRUITER DASHBOARD
```

---

# 8. Databricks Medallion Architecture

## 8.1 Bronze Layer

Purpose: Store raw source documents and extracted information.

Responsibilities:

- Ingest resume files.
- Ingest Job Description files.
- Preserve source document references.
- Extract raw document text.
- Store file metadata.
- Capture ingestion timestamps.
- Track processing status.
- Handle failed document parsing.

Suggested tables:

- bronze_candidate_documents
- bronze_job_documents
- bronze_document_metadata

## 8.2 Silver Layer

Purpose: Clean, validate, standardize, and structure extracted information.

Responsibilities:

- Standardize technical skill names.
- Clean extracted text.
- Validate candidate information.
- Normalize company and job titles.
- Calculate work experience in months.
- Identify duplicate candidate records.
- Separate required and preferred JD skills.
- Validate missing and inconsistent fields.

Suggested tables:

- silver_candidate_profiles
- silver_candidate_skills
- silver_candidate_experience
- silver_candidate_projects
- silver_candidate_certifications
- silver_job_profiles
- silver_job_required_skills

## 8.3 Gold Layer

Purpose: Store business-ready candidate and job matching results.

Responsibilities:

- Generate candidate embeddings.
- Generate JD embeddings.
- Perform semantic retrieval.
- Evaluate candidate requirements.
- Calculate matching scores.
- Store matched and missing requirements.
- Generate matching explanations.

Suggested tables:

- gold_candidate_embeddings_metadata
- gold_job_embeddings_metadata
- gold_candidate_job_matches
- gold_candidate_match_explanations

---

# 9. Document Processing Pipeline

## Step 1: Document Ingestion

Accept candidate resumes and employer Job Descriptions.

Supported formats:

- PDF
- DOCX

Store documents in Unity Catalog Volumes.

## Step 2: Document Parsing

Extract text and relevant information using document parsing tools.

For scanned PDFs, use OCR where required.

## Step 3: Information Extraction

Use an LLM or structured extraction logic to identify:

Candidate information:
- Name
- Skills
- Experience
- Companies
- Projects
- Certifications
- Education

Job Description information:
- Job title
- Required skills
- Preferred skills
- Responsibilities
- Experience requirements
- Certifications

## Step 4: Data Standardization

Normalize skill names and other extracted fields.

Example:

| Extracted Skill | Standardized Skill |
|---|---|
| Apache Spark | Spark |
| Py Spark | PySpark |
| Azure Data Factory | ADF |
| Databricks Lakehouse | Databricks |

Maintain a controlled skill taxonomy. Do not treat related technologies as identical without evidence.

---

# 10. Semantic Search and Embeddings

Traditional keyword search checks whether words exist in the source documents.

Semantic search compares the meaning of text using vector embeddings.

Example:

JD requirement:

"Experience in distributed data processing using Apache Spark."

Resume:

"Developed large-scale ETL pipelines using PySpark."

The two descriptions are contextually related even though their wording differs.

The embedding model converts text into numerical vectors.

These vectors are stored and indexed using Databricks Vector Search.

Vector Search retrieves relevant candidate profiles based on semantic similarity.

---

# 11. RAG Architecture

RAG stands for Retrieval-Augmented Generation.

It combines information retrieval with Large Language Models.

## RAG Workflow

1. Receive a Job Description.
2. Extract required skills and experience.
3. Generate an embedding for the JD.
4. Search the candidate vector index.
5. Retrieve relevant candidate profiles.
6. Fetch detailed candidate information from Delta tables.
7. Provide the JD and retrieved candidate evidence to the LLM.
8. Evaluate requirements and identify gaps.
9. Generate an explanation.
10. Store matching results in Gold tables.

**Important:** The LLM should evaluate retrieved evidence rather than invent candidate experience or qualifications.

---

# 12. Candidate Matching Logic

The matching engine evaluates multiple dimensions.

| Matching Dimension | Evaluation |
|---|---|
| Technical Skills | Required versus demonstrated skills |
| Experience | Required versus verified duration |
| Projects | Relevance of project responsibilities |
| Certifications | Required certification and verification status |
| Responsibilities | Similarity of previous work |
| Education | Required educational qualifications |

## 12.1 Matching Score

An illustrative scoring model:

```text
Overall Score =
    (Skill Score * 0.40)
  + (Experience Score * 0.25)
  + (Project Score * 0.15)
  + (Certification Score * 0.10)
  + (Responsibility Score * 0.10)
```

Weights should be configurable by the employer and validated during the POC.

## 12.2 Experience Validation

Experience should be calculated in months.

Example:

- Required experience: 36 months.
- Candidate experience: 35 months.

If the employer specifies a strict minimum of 36 months, the candidate does not satisfy that requirement.

The platform may show the candidate as a near-match if the employer allows flexibility.

## 12.3 Evidence-Based Matching

The system must distinguish between:

- Exact match.
- Semantically related match.
- Partial match.
- Missing requirement.
- Unverified claim.

For example, mentioning Microsoft in a resume does not prove experience with Azure Data Factory or Microsoft Fabric.

Similarly, a certification mentioned in a resume should not automatically be considered verified.

---

# 13. Sample Matching Output

**Job Description:** Data Engineer

**Required Skills:**
- Python
- PySpark
- Databricks
- Azure Data Factory
- 3 years of experience

**Illustrative Candidate Evaluation:**

| Requirement | Candidate Evidence | Status |
|---|---|---|
| Python | Python ETL development | Matched |
| PySpark | Apache Spark projects | Matched |
| Databricks | Databricks Lakehouse projects | Matched |
| ADF | No supporting evidence | Missing |
| 3 years experience | 35 months | Below strict minimum |

Expected output:

- Overall matching score.
- Matched skills.
- Missing skills.
- Experience comparison.
- Supporting resume evidence.
- Certification verification status.
- Recruiter explanation.

The score and status are illustrative and must be generated from validated project data.

---

# 14. Databricks Vector Search Design

Create separate vector indexes for candidate and job profiles.

## Candidate Index

Contains:
- Candidate ID
- Candidate profile text
- Skills
- Experience summary
- Project summary
- Embedding vector

## Job Index

Contains:
- Job ID
- Job title
- Required skills
- Responsibilities
- Experience requirements
- Embedding vector

Use the candidate index for JD-to-candidate retrieval and the job index for candidate-to-JD retrieval.

Store detailed profile information in governed Delta tables and use the vector index primarily for retrieval.

---

# 15. Suggested Project Folder Structure

```text
AI-Powered_Recruitment_and_Candidate_Matching/
│
├── README.md
│
├── config/
│   ├── dev_config.yml
│   └── prod_config.yml
│
├── notebooks/
│   ├── 01_document_ingestion.py
│   ├── 02_document_parsing.py
│   ├── 03_candidate_extraction.py
│   ├── 04_jd_extraction.py
│   ├── 05_silver_transformations.py
│   ├── 06_embedding_generation.py
│   ├── 07_vector_search_setup.py
│   ├── 08_candidate_matching.py
│   └── 09_rag_matching_explanations.py
│
├── src/
│   ├── ingestion/
│   ├── document_parser/
│   ├── extraction/
│   ├── transformations/
│   ├── embeddings/
│   ├── vector_search/
│   ├── matching/
│   └── rag/
│
├── utils/
│   ├── spark_utils.py
│   ├── validation_utils.py
│   ├── text_utils.py
│   └── logging_utils.py
│
├── tests/
│   ├── test_ingestion.py
│   ├── test_extraction.py
│   ├── test_matching.py
│   └── test_validations.py
│
├── resources/
│   ├── sample_resumes/
│   └── sample_job_descriptions/
│
├── requirements.txt
└── databricks.yml
```

---

# 16. Orchestration

Use Databricks Lakeflow Jobs to orchestrate the end-to-end workflow.

Suggested tasks:

1. Document ingestion.
2. Document parsing.
3. Candidate information extraction.
4. JD information extraction.
5. Silver transformations.
6. Embedding generation.
7. Vector Search index synchronization.
8. Candidate matching.
9. RAG explanation generation.
10. Gold table updates.

Configure task dependencies, retries, parameters, and notifications.

---

# 17. Data Quality and Validation

Implement reusable validation functions.

Required validations:

- Mandatory field validation.
- Null checks.
- Duplicate detection.
- Document format validation.
- Experience validation.
- Skill standardization validation.
- Candidate ID uniqueness.
- JD ID uniqueness.
- Embedding generation status.
- Matching result validation.

Store validation results and processing errors for monitoring.

---

# 18. Security and Data Privacy

Candidate resumes contain personal information. The platform must:

- Process only authorized candidate information.
- Apply Unity Catalog access controls.
- Use least-privilege permissions.
- Obtain consent before sharing candidate profiles with employers.
- Restrict access to personal contact information.
- Define data retention and deletion policies.
- Maintain audit logs.
- Avoid using protected characteristics in matching.
- Keep human recruiters responsible for final decisions.

---

# 19. Testing Strategy

## Unit Testing
- Test document parsing.
- Test skill extraction.
- Test experience calculations.
- Test matching score calculations.
- Test data validation utilities.

## Integration Testing
- Test document ingestion to Bronze.
- Test Bronze-to-Silver transformations.
- Test embedding generation.
- Test Vector Search retrieval.
- Test RAG integration.

## Functional Testing
- Test JD-to-candidate matching.
- Test candidate-to-JD matching.
- Test matched and missing requirements.
- Test explanation generation.

## Performance Testing
- Measure document processing time.
- Measure retrieval latency.
- Measure matching latency.
- Measure model usage and cost.
- Test increasing document volumes.

Use synthetic or consented resumes and sample JDs during the initial POC.

---

# 20. Deployment Strategy

Use separate environments:

- Development
- QA
- Production

Use Databricks Asset Bundles for deployment and environment-specific configuration.

Recommended deployment flow:

```text
Developer Branch
       |
       v
Development
       |
       v
Testing and Validation
       |
       v
QA Environment
       |
       v
Approval
       |
       v
Production
```

Keep secrets in an approved secrets-management solution and do not commit credentials or tokens to GitHub.

---

# 21. Implementation Roadmap

| Phase | Activity |
|---|---|
| Phase 1 | Project setup and source document ingestion |
| Phase 2 | Resume and JD parsing |
| Phase 3 | Structured data extraction |
| Phase 4 | Bronze, Silver, and Gold implementation |
| Phase 5 | Embedding generation |
| Phase 6 | Databricks Vector Search |
| Phase 7 | RAG pipeline implementation |
| Phase 8 | Candidate matching engine |
| Phase 9 | Recruiter dashboard |
| Phase 10 | Testing, optimization, and deployment |

---

# 22. Success Criteria

The POC will be evaluated using:

- Document extraction accuracy.
- Skill extraction accuracy.
- Retrieval relevance.
- Matching explanation quality.
- Experience validation correctness.
- Processing latency.
- Model and infrastructure cost.
- Recruiter usefulness and feedback.

Matching scores should be evaluated against a reviewed sample dataset rather than treated as proof of hiring suitability.

---

# 23. Future Enhancements

- Multi-language resume processing.
- Advanced conversational recruiter assistant.
- Candidate profile enrichment with consent.
- Interview question recommendations.
- Candidate-job recommendation engine.
- Feedback-driven matching improvements.
- Automated recruitment workflow integration.
- Advanced analytics and reporting.

---

# 24. Conclusion

This project aims to build an AI-powered recruitment platform using Databricks, Delta Lake, RAG, LLMs, embeddings, and Vector Search.

By combining structured data validation with semantic retrieval and evidence-based LLM evaluation, the platform will help recruiters discover relevant candidates and understand why a candidate matches a particular Job Description.

The platform will support recruitment decisions while keeping human review, data privacy, and transparency at the center of the process.