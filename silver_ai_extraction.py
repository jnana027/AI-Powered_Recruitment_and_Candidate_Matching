# Silver LLM-extraction transformations - Spark Declarative Pipeline source.
# Adapted from the reference company_jd.py pattern to this project's bronze tables:
#   - resumes  : bronze_layer.bronze_candidate_documents.raw_text
#   - job docs : bronze_layer.bronze_job_documents.raw_text
# Targets (SCD Type 1, keyed by document_key, sequenced by ingestion_timestamp):
#   - silver_layer.silver_resume_data
#   - silver_layer.silver_company_jd
# Set the pipeline configuration key `catalog_name` (e.g. rag_project).

from pyspark.sql import functions as F
from pyspark import pipelines as dp

catalog_name = spark.conf.get("catalog_name")
primary_key = "document_key"

# ============================ Resumes =============================

resume_schema = """
struct<
  name:string,
  title:string,
  experience:int,
  email:string,
  country:string,
  phone_number:string,
  skills:string,
  tools:string,
  past_companies:string
>
"""


@dp.temporary_view(name="silver_resume_data")
@dp.expect_or_drop("valid_skills", "skills IS NOT NULL")
def resume_extract():
    df = spark.readStream.table(f"{catalog_name}.bronze_layer.bronze_candidate_documents")
    df = df.filter("raw_text IS NOT NULL")
    df = df.selectExpr(
        """ai_query('databricks-meta-llama-3-3-70b-instruct', CONCAT('You are an information extraction engine. Extract the following fields from the resume text below:\n- name\n- title\n- experience (total years as a single integer; take the maximum from a range like "5-8" or "12+")\n- email\n- country\n- phone_number\n- skills\n- tools\n- past_companies\n\nRules:\n1. Return ONLY a valid JSON object.\n2. Do NOT include markdown, explanations, or the word "json".\n3. If a field is missing, return null.\n4. experience must be a single integer of years only.\n5. skills and tools must be strings without brackets.\n6. past_companies must be a string of company names only. If there is no company name return null.\n7. Do not infer data that is not explicitly present.\n\nResume text:\n---', raw_text, '\n---\nJSON output:')) as data""",
        "document_key",
        "candidate_id",
        "file_name",
        "ingestion_timestamp",
    )
    df = df.withColumn("data", F.from_json(F.col("data"), resume_schema))
    df = df.selectExpr("data.*", "document_key", "candidate_id", "file_name", "ingestion_timestamp")
    return df


dp.create_streaming_table(
    name=f"{catalog_name}.silver_layer.silver_resume_data",
    comment="SCD1 Silver target: resume fields extracted with ai_query",
)

dp.create_auto_cdc_flow(
    target=f"{catalog_name}.silver_layer.silver_resume_data",
    source="silver_resume_data",
    keys=[primary_key],
    sequence_by="ingestion_timestamp",
    stored_as_scd_type=1,
)

# ========================= Job descriptions =========================

jd_schema = """
struct<
  title:string,
  company:string,
  experience:int,
  required_skills:string,
  preferred_skills:string,
  location:string,
  work_mode:string
>
"""


@dp.temporary_view(name="silver_company_jd")
@dp.expect_or_drop("valid_title", "title IS NOT NULL")
def jd_extract():
    df = spark.readStream.table(f"{catalog_name}.bronze_layer.bronze_job_documents")
    df = df.filter("raw_text IS NOT NULL")
    df = df.selectExpr(
        """ai_query('databricks-meta-llama-3-3-70b-instruct', CONCAT('You are a data extraction engine. Extract the following fields from the job description text below:\n- title\n- company\n- experience (single integer; maximum years from a range like "5-8" take 8; if only one number, use it)\n- required_skills\n- preferred_skills\n- location\n- work_mode\n\nRules:\n1. Return ONLY a valid JSON object, nothing else.\n2. No markdown, no code blocks, no explanations.\n3. Experience MUST be a single integer of years and the maximum from any range.\n4. required_skills and preferred_skills must be strings without brackets.\n5. If a field is missing, return null for that field.\n\nOutput format example:\n{"title": "Data Engineer", "company": "Acme", "experience": 5, "required_skills": "Python,SQL", "preferred_skills": "AWS,Kafka", "location": "Hyderabad", "work_mode": "Hybrid"}\n\nJob description text:\n---', raw_text, '\n---\nJSON output:')) as data""",
        "document_key",
        "job_id",
        "file_name",
        "ingestion_timestamp",
    )
    df = df.withColumn("data", F.from_json(F.col("data"), jd_schema))
    df = df.selectExpr("data.*", "document_key", "job_id", "file_name", "ingestion_timestamp")
    return df


dp.create_streaming_table(
    name=f"{catalog_name}.silver_layer.silver_company_jd",
    comment="SCD1 Silver target: job description fields extracted with ai_query",
)

dp.create_auto_cdc_flow(
    target=f"{catalog_name}.silver_layer.silver_company_jd",
    source="silver_company_jd",
    keys=[primary_key],
    sequence_by="ingestion_timestamp",
    stored_as_scd_type=1,
)
