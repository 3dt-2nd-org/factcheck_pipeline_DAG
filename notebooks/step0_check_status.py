# Databricks notebook source
# MAGIC %md
# MAGIC # Step 0: 파이프라인 상태 확인 (라우터)
# MAGIC video_id 기준으로 각 테이블 존재 여부를 확인하여 파이프라인 상태를 판별합니다.

# COMMAND ----------

# ==========================================
# Step 0: 파이프라인 상태 확인 (라우터)
# video_id 기준으로 각 테이블 존재 여부 확인
# ==========================================
dbutils.widgets.text("video_id", "", "YouTube Video ID")
VIDEO_ID = dbutils.widgets.get("video_id")

if not VIDEO_ID:
    raise ValueError("video_id 파라미터가 필요합니다.")

print(f"🔍 상태 확인 시작: {VIDEO_ID}")

# 확인할 테이블 목록 (메달리온 아키텍처)
TABLES = {
    "raw_collections": "acv_adb.bronze.raw_collections",
    "staging_preprocessed": "acv_adb.staging.staging_preprocessed",
    "fact_check_reports": "acv_adb.silver.fact_check_reports",
}

# COMMAND ----------

# ==========================================
# 각 테이블에서 video_id 존재 여부 확인 (단일 쿼리 최적화)
# ==========================================
tables_to_check = {
    "raw_collections": "acv_adb.bronze.raw_collections",
    "staging_preprocessed": "acv_adb.staging.staging_preprocessed",
    "fact_check_reports": "acv_adb.silver.fact_check_reports",
}

# 단일 SQL로 3개 테이블 동시 확인 (EXISTS → 첫 행 발견 시 즉시 중단)
check_parts = []
for key, table_name in tables_to_check.items():
    check_parts.append(
        f"(SELECT '{key}' AS tbl WHERE EXISTS (SELECT 1 FROM {table_name} WHERE video_id = :video_id))"
    )

check_sql = " UNION ALL ".join(check_parts)

status = {k: False for k in tables_to_check}
try:
    result_rows = spark.sql(check_sql, {"video_id": VIDEO_ID}).collect()
    for row in result_rows:
        status[row["tbl"]] = True
except Exception as e:
    print(f"⚠️ 일부 테이블 확인 실패, 개별 확인 시도: {e}")
    for key, table_name in tables_to_check.items():
        try:
            cnt = spark.sql(f"SELECT 1 FROM {table_name} WHERE video_id = :video_id LIMIT 1", {"video_id": VIDEO_ID}).count()
            status[key] = cnt > 0
        except Exception:
            status[key] = False

# 상태 판별
is_completed = status.get("fact_check_reports", False)
is_preprocessed = status.get("staging_preprocessed", False)
is_collected = status.get("raw_collections", False)

if is_completed:
    pipeline_status = "completed"
elif is_preprocessed:
    pipeline_status = "preprocessed"
elif is_collected:
    pipeline_status = "collected"
else:
    pipeline_status = "new"

print("=" * 60)
print(f"📊 파이프라인 상태: {VIDEO_ID}")
print("=" * 60)
for key, exists in status.items():
    icon = "✅" if exists else "❌"
    print(f"   {icon} {key}: {'존재' if exists else '없음'}")
print(f"\n🎯 판정: {pipeline_status}")

# taskValues 설정 (다운스트림 태스크에서 사용)
dbutils.jobs.taskValues.set(key="video_id", value=VIDEO_ID)
dbutils.jobs.taskValues.set(key="pipeline_status", value=pipeline_status)
dbutils.jobs.taskValues.set(key="is_completed", value=str(is_completed).lower())
dbutils.jobs.taskValues.set(key="is_collected", value=str(is_collected).lower())
dbutils.jobs.taskValues.set(key="is_preprocessed", value=str(is_preprocessed).lower())

dbutils.notebook.exit(pipeline_status)
