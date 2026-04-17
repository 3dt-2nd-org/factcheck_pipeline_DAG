# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3A: 전처리 결과 적재 (분기 B-1)
# MAGIC staging_preprocessed + raw_collections 데이터를 결합하여 preprocessed_transcripts Silver 테이블에 저장합니다.

# COMMAND ----------

# ==========================================
# Step 3A: 전처리 결과 적재 (분기 B-1)
# staging_preprocessed + raw_collections → preprocessed_transcripts
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step2b_preprocess", key="video_id")
    except:
        raise ValueError("video_id를 가져올 수 없습니다.")

RAW_TABLE = "acv_adb.bronze.raw_collections"
STAGING_TABLE = "acv_adb.staging.staging_preprocessed"
TRANSCRIPT_TABLE = "acv_adb.silver.preprocessed_transcripts"

print(f"🎬 Video ID: {VIDEO_ID}")
print(f"📥 입력: {STAGING_TABLE} + {RAW_TABLE}")
print(f"📤 출력: {TRANSCRIPT_TABLE}")

# COMMAND ----------

# ==========================================
# 메타데이터 + 전처리 결과 결합 후 최종 테이블 적재
# ==========================================
import json
from pyspark.sql import Row
from delta.tables import DeltaTable
from datetime import datetime

print("="*60)
print(f"💾 [Step 3A] 전처리 결과 최종 적재: {VIDEO_ID}")
print("="*60)

# raw_collections에서 메타데이터 읽기
df_raw = spark.sql(f"SELECT * FROM {RAW_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
raw_rows = df_raw.collect()
if not raw_rows:
    raise Exception(f"❌ {RAW_TABLE}에 {VIDEO_ID} 데이터가 없습니다.")
raw_row = raw_rows[0]

# staging에서 전처리 결과 읽기
df_staging = spark.sql(f"SELECT * FROM {STAGING_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
staging_rows = df_staging.collect()
if not staging_rows:
    raise Exception(f"❌ {STAGING_TABLE}에 {VIDEO_ID} 데이터가 없습니다. step2b를 확인하세요.")
staging_row = staging_rows[0]

run_ts = datetime.now()

# 최종 테이블 스키마 (원본 Step 4-A 기준)
transcript_row = [Row(
    video_id=raw_row["video_id"],
    title=raw_row["title"],
    channel_title=raw_row["channel_title"],
    channel_id=raw_row["channel_id"],
    source_url=raw_row["source_url"],
    language=staging_row["detected_lang"],
    published_at=raw_row["published_at"],
    view_count=raw_row["view_count"],
    duration=raw_row["duration"],
    tags=raw_row["tags"],
    description=raw_row["description"][:5000] if raw_row["description"] else "",
    refined_transcript=staging_row["formatted_transcript"][:50000],
    run_timestamp=run_ts
)]

df_transcript = spark.createDataFrame(transcript_row)

# MERGE (테이블 없으면 신규 생성)
if spark.catalog.tableExists(TRANSCRIPT_TABLE):
    dt = DeltaTable.forName(spark, TRANSCRIPT_TABLE)
    dt.alias("t").merge(
        df_transcript.alias("s"),
        "t.video_id = s.video_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print(f"✅ MERGE 완료 → {TRANSCRIPT_TABLE}")
else:
    df_transcript.write.format("delta").saveAsTable(TRANSCRIPT_TABLE)
    print(f"✅ 신규 생성 → {TRANSCRIPT_TABLE}")

print(f"\n📊 언어: {staging_row['detected_lang']}")
print(f"📝 정제 스크립트 길이: {len(staging_row['formatted_transcript']):,} 문자")
display(spark.sql(f"SELECT video_id, title, language, length(refined_transcript) as transcript_length, run_timestamp FROM {TRANSCRIPT_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))
