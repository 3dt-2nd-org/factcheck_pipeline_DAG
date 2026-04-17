# Databricks notebook source
# MAGIC %md
# MAGIC # 캐시된 리포트 반환
# MAGIC 이미 분석 완료된 video_id의 기존 리포트를 반환하고 웹훅으로 알림을 전송합니다.

# COMMAND ----------

# ==========================================
# 이미 완료된 video_id: 기존 리포트 반환 + 웹훅 알림
# ==========================================
import requests as req
import json
import time

VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")

REPORT_TABLE = "acv_adb.silver.fact_check_reports"
METADATA_TABLE = "acv_adb.silver.video_metadata"
GOLD_SUMMARY_TABLE = "acv_adb.gold.video_analysis_summary"
GOLD_DETAILS_TABLE = "acv_adb.gold.video_analysis_details"

print(f"📦 캐시된 리포트 반환: {VIDEO_ID}")
print("=" * 60)

# 리포트 조회
df_report = spark.sql(f"SELECT * FROM {REPORT_TABLE} WHERE video_id = :video_id ORDER BY run_timestamp DESC LIMIT 1", {"video_id": VIDEO_ID})

if df_report.count() > 0:
    row = df_report.collect()[0]
    print(f"🎯 신뢰도: {row['final_trust_score']}점 {row['trust_level_indicator']}")
    print(f"📝 결론: {row['conclusion']}")
    print(f"⏰ 분석 시각: {row['run_timestamp']}")

    if spark.catalog.tableExists(METADATA_TABLE):
        df_meta = spark.sql(f"SELECT title, channel_title, view_count FROM {METADATA_TABLE} WHERE video_id = :video_id LIMIT 1", {"video_id": VIDEO_ID})
        if df_meta.count() > 0:
            meta = df_meta.collect()[0]
            print(f"\n🎬 제목: {meta['title']}")
            print(f"📺 채널: {meta['channel_title']}")
            print(f"👁️ 조회수: {meta['view_count']:,}회")

    display(df_report)
else:
    print("⚠️ 리포트를 찾을 수 없습니다.")

print("\n✅ 이미 분석 완료된 영상입니다. 재실행 없이 캐시 결과를 반환합니다.")

# ==========================================
# 웹훅 알림 (담당자 포맷)
#   - retry 3회 (1s, 2s, 4s backoff)
#   - timeout 10s
#   - 실패해도 파이프라인은 정상 종료
# ==========================================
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
                wait = 2 ** (attempt - 1)
                print(f"  ... {wait}s 후 재시도")
                time.sleep(wait)

    print(f"  [Webhook FAILED] {max_retries}회 모두 실패 - 파이프라인은 계속 진행")
    return False

print(f"\n📡 웹훅 전송 준비 ({VIDEO_ID})")

try:
    summary_row = spark.sql(f"""
        SELECT overall_trust_score, trust_level, overall_summary,
               title, channel_name,
               CAST(published_at AS STRING) AS published_at,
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
dbutils.notebook.exit("cached")
