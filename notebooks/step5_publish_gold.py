# Databricks notebook source
# MAGIC %md
# MAGIC # Step 5: Gold 테이블 발행 (Publish)
# MAGIC Silver 리포트 데이터를 Gold 계층의 video_analysis_summary와 video_analysis_details 테이블로 발행하고, 완료 웹훅을 전송합니다.

# COMMAND ----------

# ==========================================
# Step 5: Gold 테이블 발행 (Publish)
# silver.fact_check_reports → gold.video_analysis_summary
#                            → gold.video_analysis_details
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step4_save_reports", key="video_id")
    except:
        dbutils.widgets.text("video_id", "", "YouTube Video ID")
        VIDEO_ID = dbutils.widgets.get("video_id")

if not VIDEO_ID:
    raise ValueError("video_id 파라미터가 필요합니다.")

# 입력 테이블 (메달리온 아키텍처)
REPORT_TABLE = "acv_adb.silver.fact_check_reports"
METADATA_TABLE = "acv_adb.silver.video_metadata"

# 출력 테이블 (Gold)
GOLD_SUMMARY_TABLE = "acv_adb.gold.video_analysis_summary"
GOLD_DETAILS_TABLE = "acv_adb.gold.video_analysis_details"

print(f"🎬 Video ID: {VIDEO_ID}")
print(f"📥 입력: {REPORT_TABLE} + {METADATA_TABLE}")
print(f"📤 출력: {GOLD_SUMMARY_TABLE}")
print(f"📤 출력: {GOLD_DETAILS_TABLE}")

# COMMAND ----------

# ==========================================
# Silver → Gold 변환 및 적재
# ==========================================
import json
from datetime import datetime
from pyspark.sql.functions import col, lit, current_timestamp

print("=" * 60)
print(f"🏆 [Step 5] Gold 테이블 발행: {VIDEO_ID}")
print("=" * 60)

# ==========================================
# 1. 리포트 데이터 읽기
# ==========================================
df_report = spark.sql(f"""
    SELECT * FROM {REPORT_TABLE} 
    WHERE video_id = :video_id 
    ORDER BY run_timestamp DESC LIMIT 1
""", {"video_id": VIDEO_ID})

if df_report.count() == 0:
    raise Exception(f"❌ {REPORT_TABLE}에 {VIDEO_ID} 데이터가 없습니다.")

report = df_report.collect()[0]

# 메타데이터 읽기 (채널명 보완)
channel_name = ""
published_at = None
if spark.catalog.tableExists(METADATA_TABLE):
    df_meta = spark.sql(f"SELECT channel_title, published_at FROM {METADATA_TABLE} WHERE video_id = :video_id LIMIT 1", {"video_id": VIDEO_ID})
    if df_meta.count() > 0:
        meta_row = df_meta.collect()[0]
        channel_name = meta_row["channel_title"] or ""
        published_at = meta_row["published_at"]

print(f"   🎯 신뢰도: {report['final_trust_score']}점 {report['trust_level_indicator']}")
print(f"   📺 채널: {channel_name}")

# ==========================================
# 2. Gold Summary MERGE (UPSERT) - 파라미터 바인딩 적용
# ==========================================
print(f"\n📝 video_analysis_summary 적재 중...")

spark.sql(f"""
    MERGE INTO {GOLD_SUMMARY_TABLE} AS t
    USING (
        SELECT
            :video_id AS video_id,
            :title AS title,
            :channel_name AS channel_name,
            :published_at AS published_at,
            :overall_trust_score AS overall_trust_score,
            :trust_level AS trust_level,
            :overall_summary AS overall_summary,
            current_timestamp() AS analyzed_at
    ) AS s
    ON t.video_id = s.video_id
    WHEN MATCHED THEN UPDATE SET
        t.title = s.title,
        t.channel_name = s.channel_name,
        t.published_at = s.published_at,
        t.overall_trust_score = s.overall_trust_score,
        t.trust_level = s.trust_level,
        t.overall_summary = s.overall_summary,
        t.analyzed_at = s.analyzed_at
    WHEN NOT MATCHED THEN INSERT *
""", {
    "video_id": VIDEO_ID,
    "title": report["title"] or "",
    "channel_name": channel_name,
    "published_at": published_at,
    "overall_trust_score": float(report["final_trust_score"]),
    "trust_level": report["trust_level_indicator"] or "",
    "overall_summary": (report["conclusion"] or "")[:2000],
})
print(f"   ✅ MERGE 완료 → {GOLD_SUMMARY_TABLE}")

# ==========================================
# 3. Gold Details 적재
#    extracted_claims (claim_text) + claim_analysis (분석결과) JOIN
#    claim_id는 GENERATED ALWAYS AS IDENTITY → 자동 생성
# ==========================================
print(f"\n📝 video_analysis_details 적재 중...")

# 해당 video_id 기존 데이터 삭제 (재적재)
spark.sql(f"DELETE FROM {GOLD_DETAILS_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})

# JSON 파싱: extracted_claims (주장 텍스트) + claim_analysis (분석 결과)
try:
    extracted_claims = json.loads(report["extracted_claims"]) if isinstance(report["extracted_claims"], str) else report["extracted_claims"] or []
except:
    extracted_claims = []

try:
    claim_analysis = json.loads(report["claim_analysis"]) if isinstance(report["claim_analysis"], str) else report["claim_analysis"] or []
except:
    claim_analysis = []

# claim_id 기준으로 매핑 (extracted_claims + claim_analysis JOIN)
analysis_map = {a.get("claim_id", ""): a for a in claim_analysis} if claim_analysis else {}

if extracted_claims and isinstance(extracted_claims, list):
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType, ArrayType

    details_rows = []
    for idx, claim in enumerate(extracted_claims):
        cid = claim.get("claim_id", f"C{idx+1:02d}")
        analysis = analysis_map.get(cid, {})

        # claim_text: extracted_claims에서
        claim_text = claim.get("claim_text", "")

        # verification_status, individual_score: claim_analysis에서
        verification_status = analysis.get("verification_status", "")
        try:
            individual_score = float(analysis.get("individual_score", 0))
        except (ValueError, TypeError):
            individual_score = 0.0

        # reason: logical_argumentation 우선, 없으면 scientific_evidence
        reason = analysis.get("logical_argumentation", "") or analysis.get("scientific_evidence", "") or analysis.get("reason", "")

        # source_links: reference_url 및 search_queries
        source_links = []
        ref_url = analysis.get("reference_url", "")
        if ref_url:
            source_links.append(ref_url)

        details_rows.append({
            "video_id": VIDEO_ID,
            "chunk_index": idx + 1,
            "claim_text": str(claim_text)[:2000],
            "verification_status": str(verification_status),
            "individual_score": individual_score,
            "reason": str(reason)[:5000],
            "source_links": source_links
        })

    schema = StructType([
        StructField("video_id", StringType(), False),
        StructField("chunk_index", IntegerType(), True),
        StructField("claim_text", StringType(), True),
        StructField("verification_status", StringType(), True),
        StructField("individual_score", DoubleType(), True),
        StructField("reason", StringType(), True),
        StructField("source_links", ArrayType(StringType()), True)
    ])

    df_details = spark.createDataFrame(details_rows, schema)

    # IDENTITY 열(claim_id) 제외하고 명시적 열 지정 INSERT
    df_details.createOrReplaceTempView("_tmp_gold_details")
    spark.sql(f"""
        INSERT INTO {GOLD_DETAILS_TABLE} 
            (video_id, chunk_index, claim_text, verification_status, individual_score, reason, source_links)
        SELECT video_id, chunk_index, claim_text, verification_status, individual_score, reason, source_links
        FROM _tmp_gold_details
    """)
    print(f"   ✅ {len(details_rows)}개 claim 적재 완료 → {GOLD_DETAILS_TABLE}")
else:
    print(f"   ⚠️ extracted_claims 데이터가 없거나 파싱 실패")

# ==========================================
# 4. 결과 확인
# ==========================================
print(f"\n" + "=" * 60)
print(f"🌟 Gold 테이블 발행 완료!")
print("=" * 60)

print(f"\n📊 Summary:")
display(spark.sql(f"SELECT * FROM {GOLD_SUMMARY_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))

print(f"\n📊 Details:")
display(spark.sql(f"SELECT * FROM {GOLD_DETAILS_TABLE} WHERE video_id = :video_id ORDER BY chunk_index", {"video_id": VIDEO_ID}))

# COMMAND ----------

# ==========================================
# 5. 웹훅 알림 (파이프라인 완료 신호)
#    - retry 3회 (1s, 2s, 4s backoff)
#    - timeout 10s
#    - 실패해도 파이프라인은 정상 종료
# ==========================================
import requests as req
import json
import time

DEFAULT_WEBHOOK_URL = "https://acv-project.koreacentral.cloudapp.azure.com"
try:
    WEBHOOK_URL = dbutils.widgets.get("webhook_url") or DEFAULT_WEBHOOK_URL
except:
    WEBHOOK_URL = DEFAULT_WEBHOOK_URL

def send_webhook(video_id: str, event_type: str, data: dict, max_retries: int = 3):
    """웹훅 전송 (retry + backoff)"""
    payload = {
        "video_id": video_id,
        "event_type": event_type,
        "data": data
    }
    url = f"{WEBHOOK_URL}/api/webhook/databricks"
    headers = {"Content-Type": "application/json"}

    for attempt in range(1, max_retries + 1):
        try:
            print(f"  [{attempt}/{max_retries}] POST {url}")
            resp = req.post(url, headers=headers, json=payload, timeout=10)
            print(f"  [{attempt}/{max_retries}] Status: {resp.status_code} | Body: {resp.text[:200]}")
            resp.raise_for_status()
            print(f"  [Webhook OK] {event_type} for {video_id}")
            return True
        except req.exceptions.RequestException as e:
            print(f"  [{attempt}/{max_retries}] FAILED: {type(e).__name__}: {str(e)[:150]}")
            if attempt < max_retries:
                wait = 2 ** (attempt - 1)  # 1s, 2s, 4s
                print(f"  ... {wait}s 후 재시도")
                time.sleep(wait)

    print(f"  [Webhook FAILED] {max_retries}회 모두 실패 - 파이프라인은 계속 진행")
    return False

# ==========================================
# Gold 데이터 조회 → 웹훅 페이로드 구성
# ==========================================
print(f"\n📡 웹훅 전송 준비 ({VIDEO_ID})")

try:
    summary_row = spark.sql(f"""
        SELECT video_id, title, channel_name,
               CAST(published_at AS STRING) AS published_at,
               overall_trust_score, trust_level, overall_summary,
               CAST(analyzed_at AS STRING) AS analyzed_at
        FROM {GOLD_SUMMARY_TABLE}
        WHERE video_id = :video_id
        ORDER BY analyzed_at DESC LIMIT 1
    """, {"video_id": VIDEO_ID}).collect()

    if not summary_row:
        print(f"  ⚠️ Gold Summary에 {VIDEO_ID} 데이터 없음 - 웹훅 스킵")
    else:
        s = summary_row[0]

        detail_rows = spark.sql(f"""
            SELECT claim_id, chunk_index, claim_text, verification_status,
                   individual_score, reason, source_links
            FROM {GOLD_DETAILS_TABLE}
            WHERE video_id = :video_id
            ORDER BY chunk_index
        """, {"video_id": VIDEO_ID}).collect()

        final_report_data = {
            "score": float(s["overall_trust_score"]) if s["overall_trust_score"] else 0.0,
            "status": s["trust_level"] or "",
            "details": s["overall_summary"] or "",
            "title": s["title"] or "",
            "channel_name": s["channel_name"] or "",
            "published_at": s["published_at"] or "",
            "analyzed_at": s["analyzed_at"] or "",
            "claims": [
                {
                    "claim_id": int(d["claim_id"]) if d["claim_id"] else None,
                    "chunk_index": int(d["chunk_index"]) if d["chunk_index"] else None,
                    "claim_text": d["claim_text"],
                    "verification_status": d["verification_status"],
                    "individual_score": float(d["individual_score"]) if d["individual_score"] else None,
                    "reason": d["reason"],
                    "source_links": list(d["source_links"]) if d["source_links"] else []
                }
                for d in detail_rows
            ]
        }

        send_webhook(video_id=VIDEO_ID, event_type="complete", data=final_report_data)

except Exception as e:
    print(f"  [Webhook Error] {type(e).__name__}: {str(e)[:200]}")
    print(f"  파이프라인은 정상 종료합니다.")

# ==========================================
# 파이프라인 종료 (항상 실행)
# ==========================================
dbutils.jobs.taskValues.set(key="video_id", value=VIDEO_ID)
dbutils.notebook.exit("gold_published")
