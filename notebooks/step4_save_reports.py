# Databricks notebook source
# MAGIC %md
# MAGIC # Step 4: 분석 리포트 최종 적재
# MAGIC staging_factcheck + raw_collections 데이터를 결합하여 fact_check_reports Silver 테이블에 저장합니다.

# COMMAND ----------

# ==========================================
# Step 4: 분석 리포트 최종 적재
# staging_factcheck + raw_collections → fact_check_reports
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step3b_factcheck", key="video_id")
    except:
        raise ValueError("video_id를 가져올 수 없습니다.")

RAW_TABLE = "acv_adb.bronze.raw_collections"
STAGING_TABLE = "acv_adb.staging.staging_factcheck"
REPORT_TABLE = "acv_adb.silver.fact_check_reports"

print(f"🎬 Video ID: {VIDEO_ID}")
print(f"📥 입력: {STAGING_TABLE} + {RAW_TABLE}")
print(f"📤 출력: {REPORT_TABLE}")

# COMMAND ----------

# ==========================================
# 스테이징 + 메타데이터 결합 후 최종 리포트 적재
# ==========================================
import json
from pyspark.sql import Row
from delta.tables import DeltaTable
from datetime import datetime

print("=" * 60)
print(f"📊 [Step 4] 분석 리포트 최종 적재: {VIDEO_ID}")
print("=" * 60)

# 데이터 읽기
df_raw = spark.sql(f"SELECT * FROM {RAW_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
raw_rows = df_raw.collect()
if not raw_rows:
    raise Exception(f"❌ {RAW_TABLE}에 {VIDEO_ID} 데이터가 없습니다.")
raw_row = raw_rows[0]

df_staging = spark.sql(f"SELECT * FROM {STAGING_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
staging_rows = df_staging.collect()
if not staging_rows:
    raise Exception(f"❌ {STAGING_TABLE}에 {VIDEO_ID} 데이터가 없습니다. step3b를 확인하세요.")
staging_row = staging_rows[0]

# 언어 감지 결과 조회 (인라인 쿼리 → 별도 변수로 분리)
df_lang = spark.sql("SELECT detected_lang FROM acv_adb.staging.staging_preprocessed WHERE video_id = :video_id", {"video_id": VIDEO_ID})
lang_rows = df_lang.collect()
detected_lang = lang_rows[0][0] if lang_rows else "UNKNOWN"

run_ts = datetime.now()

# 최종 리포트 Row 생성 (원본 Step 4-B 스키마)
report_row = [Row(
    video_id=raw_row["video_id"],
    title=raw_row["title"],
    language=detected_lang,
    final_trust_score=staging_row["final_trust_score"],
    trust_level_indicator=staging_row["trust_level_indicator"],
    conclusion=staging_row["conclusion"],
    claim_analysis=staging_row["claim_analysis_json"],
    extracted_claims=staging_row["extracted_claims_json"],
    search_results=staging_row["search_results_json"],
    run_timestamp=run_ts
)]

df_report = spark.createDataFrame(report_row)

# MERGE (테이블 없으면 신규 생성)
if spark.catalog.tableExists(REPORT_TABLE):
    dt = DeltaTable.forName(spark, REPORT_TABLE)
    dt.alias("t").merge(
        df_report.alias("s"),
        "t.video_id = s.video_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print(f"✅ MERGE 완료 → {REPORT_TABLE}")
else:
    df_report.write.format("delta").saveAsTable(REPORT_TABLE)
    print(f"✅ 신규 생성 → {REPORT_TABLE}")

# 최종 결과 출력
print(f"\n" + "=" * 60)
print(f"🎉 YouTube 팩트체크 파이프라인 완료!")
print(f"=" * 60)
print(f"   🎯 신뢰도: {staging_row['final_trust_score']}점 {staging_row['trust_level_indicator']}")
print(f"   📝 결론: {staging_row['conclusion']}")

display(spark.sql(f"SELECT * FROM {REPORT_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))
