# Databricks notebook source
# MAGIC %md
# MAGIC # Step 2A: 메타데이터 저장 (분기 A)
# MAGIC raw_collections → video_metadata Silver 테이블로 MERGE합니다.

# COMMAND ----------

# ==========================================
# Step 2A: 메타데이터 저장 (분기 A)
# raw_collections → video_metadata
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step1_collect", key="video_id")
    except:
        raise ValueError("video_id를 가져올 수 없습니다.")

RAW_TABLE = "acv_adb.bronze.raw_collections"
METADATA_TABLE = "acv_adb.silver.video_metadata"

print(f"🎬 Video ID: {VIDEO_ID}")
print(f"📥 입력: {RAW_TABLE}")
print(f"📤 출력: {METADATA_TABLE}")

# COMMAND ----------

# ==========================================
# raw_collections에서 메타데이터 추출 후 video_metadata에 MERGE
# ==========================================
from pyspark.sql import Row
from delta.tables import DeltaTable
from datetime import datetime

# raw_collections에서 데이터 읽기
df_raw = spark.sql(f"SELECT * FROM {RAW_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
raw_rows = df_raw.collect()
if not raw_rows:
    raise Exception(f"❌ {RAW_TABLE}에 {VIDEO_ID} 데이터가 없습니다. step1_collect를 확인하세요.")
raw_row = raw_rows[0]

# 메타데이터 Row 생성
metadata_row = [Row(
    video_id=raw_row["video_id"],
    title=raw_row["title"],
    channel_id=raw_row["channel_id"],
    channel_title=raw_row["channel_title"],
    published_at=raw_row["published_at"],
    description=raw_row["description"],
    tags=raw_row["tags"],
    view_count=raw_row["view_count"],
    duration=raw_row["duration"],
    source_url=raw_row["source_url"],
    thumbnail=raw_row["thumbnail"],
    saved_at=datetime.now()
)]

df_metadata = spark.createDataFrame(metadata_row)

# MERGE (테이블 없으면 신규 생성)
if spark.catalog.tableExists(METADATA_TABLE):
    dt = DeltaTable.forName(spark, METADATA_TABLE)
    dt.alias("t").merge(
        df_metadata.alias("s"),
        "t.video_id = s.video_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print(f"✅ MERGE 완료 → {METADATA_TABLE}")
else:
    df_metadata.write.format("delta").saveAsTable(METADATA_TABLE)
    print(f"✅ 신규 생성 → {METADATA_TABLE}")

# 결과 확인
print(f"\n📊 제목: {raw_row['title']}")
print(f"📺 채널: {raw_row['channel_title']}")
print(f"👁️ 조회수: {raw_row['view_count']:,}회")
display(spark.sql(f"SELECT * FROM {METADATA_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))
