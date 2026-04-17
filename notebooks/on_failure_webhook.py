# Databricks notebook source
# MAGIC %md
# MAGIC # 파이프라인 실패 알림 웹훅
# MAGIC 어떤 태스크라도 실패 시 (run_if: AT_LEAST_ONE_FAILED) 실행되어 실패 알림 웹훅을 전송합니다.

# COMMAND ----------

# ==========================================
# 파이프라인 실패 알림 웹훅
# run_if: AT_LEAST_ONE_FAILED 로 실행됨
# ==========================================
import requests as req
import json
import time

# video_id 가져오기 (taskValues → widget 폴백)
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        dbutils.widgets.text("video_id", "", "YouTube Video ID")
        VIDEO_ID = dbutils.widgets.get("video_id")
    except:
        VIDEO_ID = "UNKNOWN"

DEFAULT_WEBHOOK_URL = "https://acv-project.koreacentral.cloudapp.azure.com"
try:
    WEBHOOK_URL = dbutils.widgets.get("webhook_url") or DEFAULT_WEBHOOK_URL
except:
    WEBHOOK_URL = DEFAULT_WEBHOOK_URL

print(f"🚨 파이프라인 실패 감지: {VIDEO_ID}")

# COMMAND ----------

# ==========================================
# 실패 웹훅 전송 (retry 3회, backoff)
# ==========================================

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

    print(f"  [Webhook FAILED] {max_retries}회 모두 실패")
    return False

# 실패 상태 정보 수집
pipeline_status = "UNKNOWN"
try:
    pipeline_status = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="pipeline_status")
except:
    pass

# 실패 웹훅 전송
print(f"\n📡 실패 웹훅 전송 ({VIDEO_ID})")
send_webhook(
    video_id=VIDEO_ID,
    event_type="failed",
    data={
        "score": 0.0,
        "status": "PIPELINE_FAILED",
        "details": f"FactCheck 파이프라인 실패 (video_id: {VIDEO_ID}, pipeline_status: {pipeline_status})",
        "title": "",
        "channel_name": "",
        "published_at": "",
        "analyzed_at": "",
        "claims": []
    }
)

print(f"\n🚨 실패 알림 전송 완료")
dbutils.notebook.exit("failure_notified")
