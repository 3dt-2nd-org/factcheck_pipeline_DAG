# Databricks notebook source
# MAGIC %md
# MAGIC # Step 1: 데이터 수집
# MAGIC Volume JSON → YouTube API → 수동 테이블 순서로 폴백하며 YouTube 데이터를 수집합니다.

# COMMAND ----------

%pip install youtube-transcript-api google-api-python-client requests
dbutils.library.restartPython()

# COMMAND ----------

# ==========================================
# 파라미터 설정 (DAG 모드 / 단독 실행 모드 자동 감지)
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    dbutils.widgets.text("video_id", "", "YouTube Video ID")
    VIDEO_ID = dbutils.widgets.get("video_id")

if not VIDEO_ID:
    raise ValueError("video_id 파라미터가 필요합니다.")

print(f"🎬 처리할 YouTube Video ID: {VIDEO_ID}")

# ==========================================
# 스마트 스킵: 이미 수집된 경우 수집 건너뛰기
# ==========================================
try:
    is_collected = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="is_collected")
    SKIP_COLLECTION = (is_collected == "true")
except:
    SKIP_COLLECTION = False

if SKIP_COLLECTION:
    print(f"⏭️ 이미 수집됨 - 수집 단계 스킵: {VIDEO_ID}")

# ==========================================
# API 키 설정 (Databricks Secrets)
# ==========================================
import os
DEVELOPER_KEY = dbutils.secrets.get(scope="factcheck-pipeline", key="google-api-key")
os.environ["GOOGLE_API_KEY"] = DEVELOPER_KEY

# ==========================================
# 프록시 설정 (Databricks Secrets)
# ==========================================
PROXY_URL = dbutils.secrets.get(scope="factcheck-pipeline", key="proxy-url")

# ==========================================
# Volume 경로 (API 서버가 JSON 적재하는 위치 — 1차 폴백)
# ==========================================
VOLUME_PATH = "/Volumes/acv_adb/schema_raw_transcpript/db_raw_transcpript"

# ==========================================
# 출력 테이블 설정 (메달리온 아키텍처)
# ==========================================
RAW_TABLE = "acv_adb.bronze.raw_collections"

# ==========================================
# 수동 적재 테이블 (YouTube API 밴 시 폴백)
# ==========================================
MANUAL_METADATA_TABLE = "acv_adb.schema_raw_transcpript.video_metadata"
MANUAL_TRANSCRIPT_TABLE = "acv_adb.schema_raw_transcpript.video_transcript"

print(f"📦 수집 결과 테이블: {RAW_TABLE}")
print(f"📂 Volume 경로: {VOLUME_PATH}")
print(f"🔄 폴백 테이블: {MANUAL_METADATA_TABLE} / {MANUAL_TRANSCRIPT_TABLE}")

# COMMAND ----------

# ==========================================
# Step 1: 데이터 수집 함수
# ==========================================
import json
import datetime
import re
import time
import requests
from googleapiclient.discovery import build
from youtube_transcript_api import YouTubeTranscriptApi, NoTranscriptFound

YOUTUBE_API_SERVICE_NAME = "youtube"
YOUTUBE_API_VERSION = "v3"

# ==========================================
# 빈 메타데이터 템플릿 (YouTube API + Volume JSON 모두 실패 시 사용)
# ==========================================
def _empty_metadata(video_id: str, source: str = "empty_fallback"):
    return {
        "video_id": video_id,
        "title": "",
        "channel_id": "",
        "channel_title": "",
        "category_id": "",
        "published_at": "",
        "description": "",
        "tags": [],
        "thumbnail": "",
        "view_count": 0,
        "duration": "",
        "source_url": f"https://www.youtube.com/watch?v={video_id}",
        "extracted_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "_metadata_source": source,
    }

def get_video_metadata(video_id: str):
    youtube = build(YOUTUBE_API_SERVICE_NAME, YOUTUBE_API_VERSION, developerKey=DEVELOPER_KEY)
    response = youtube.videos().list(
        part="snippet,statistics,contentDetails", id=video_id
    ).execute()

    if not response['items']:
        raise Exception("영상을 찾을 수 없거나 API 할당량을 초과했습니다.")

    item = response['items'][0]
    snippet = item['snippet']
    stats = item['statistics']
    content = item['contentDetails']

    return {
        "video_id": item['id'],
        "title": snippet['title'],
        "channel_id": snippet['channelId'],
        "channel_title": snippet['channelTitle'],
        "category_id": snippet['categoryId'],
        "published_at": snippet['publishedAt'],
        "description": snippet['description'],
        "tags": snippet.get('tags', []),
        "thumbnail": snippet.get('thumbnails', {}).get('high', {}).get('url', ''),
        "view_count": int(stats.get('viewCount', 0)),
        "duration": content['duration'],
        "source_url": f"https://www.youtube.com/watch?v={video_id}",
        "extracted_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "_metadata_source": "youtube_api",
    }

def extract_transcript(video_id: str):
    try:
        session = requests.Session()
        session.proxies.update({"http": PROXY_URL, "https": PROXY_URL})

        ytt_api = YouTubeTranscriptApi(http_client=session)
        transcript_list = ytt_api.list(video_id)

        try:
            transcript = transcript_list.find_transcript(['ko', 'en'])
            label = f"'{transcript.language_code}' 수동 자막"
        except NoTranscriptFound:
            transcript = transcript_list.find_generated_transcript(['ko', 'en'])
            label = f"'{transcript.language_code}' 자동 생성 자막"

        raw_data = transcript.fetch()
        print(f"✅ [{video_id}] {label} 추출 성공 (프록시 적용)")

        return [
            {"text": i.text, "start": round(i.start, 3), "duration": round(i.duration, 3)}
            for i in raw_data
        ]

    except Exception as e:
        reason = str(e)
        print(f"⚠️ [{video_id}] 자막 수집 불가: {reason[:100]}...")
        raise


def load_from_volume_json(video_id: str, max_retries: int = 6, retry_delay: float = 10.0):
    """
    Volume JSON에서 transcript 추출 + 메타데이터는 YouTube API 우선, 실패 시 Volume JSON 폴백

    Race Condition 방어 (서버 적재 완료 대기):
      Phase 1 — 파일 미존재: 파일이 나타날 때까지 대기
      Phase 2 — 파일 존재하지만 불완전: JSON 파싱 + 검증 재시도
      최대 6회 × 10초 = 60초 대기
    """
    import json, os
    file_path = f"{VOLUME_PATH}/{video_id}.json"

    data = None
    for attempt in range(1, max_retries + 1):
        # Phase 1: 파일 존재 확인
        if not os.path.exists(file_path):
            if attempt < max_retries:
                print(f"   ⏳ Volume JSON 파일 없음 (attempt {attempt}/{max_retries}): {file_path}")
                print(f"      서버 적재 완료 대기 중... ({retry_delay}초)")
                time.sleep(retry_delay)
                continue
            else:
                raise FileNotFoundError(
                    f"Volume JSON {max_retries}회({int(max_retries * retry_delay)}초) 대기 후에도 파일 없음: {file_path}"
                )

        # Phase 2: JSON 파싱 + 필수 필드 검증 (불완전 적재 감지)
        try:
            with open(file_path, 'r', encoding='utf-8') as f:
                data = json.load(f)

            if "subtitle_data" not in data or not data.get("subtitle_data", {}).get("events"):
                raise ValueError("불완전한 JSON: subtitle_data 또는 events 누락")
            break  # ✅ 성공

        except (json.JSONDecodeError, ValueError) as e:
            if attempt < max_retries:
                print(f"   ⏳ Volume JSON 읽기 실패 (attempt {attempt}/{max_retries}): {str(e)[:80]}")
                print(f"      서버 적재 완료 대기 중... ({retry_delay}초)")
                time.sleep(retry_delay)
            else:
                raise type(e)(
                    f"Volume JSON {max_retries}회 재시도 후에도 실패: {e}"
                ) from e

    # [A] video_id 검증
    json_video_id = data.get("metadata", {}).get("video_id", "")
    if json_video_id and json_video_id != video_id:
        raise ValueError(f"video_id 불일치! 요청: {video_id}, JSON: {json_video_id}")

    # subtitle_data (YouTube json3) → [{text, start, duration}] 변환
    sd = data.get("subtitle_data", {})
    events = sd.get("events", [])
    raw_transcript = []
    for e in events:
        if "segs" not in e or e.get("aAppend"):
            continue
        text = "".join(seg.get("utf8", "") for seg in e["segs"]).strip()
        if text and text != "\n":
            raw_transcript.append({
                "text": text,
                "start": round(e.get("tStartMs", 0) / 1000, 3),
                "duration": round(e.get("dDurationMs", 0) / 1000, 3)
            })

    if not raw_transcript:
        raise ValueError(f"subtitle_data에서 자막 추출 실패: {file_path}")

    # [B] 메타데이터: YouTube API 우선, 실패 시 Volume JSON 폴백
    metadata = None
    try:
        metadata = get_video_metadata(video_id)
        print(f"   ✅ 메타데이터: YouTube API에서 보완 완료 (source: youtube_api)")
    except Exception as api_err:
        print(f"   ⚠️ YouTube API 메타데이터 실패, Volume JSON 메타데이터 사용")
        print(f"      사유: {str(api_err)[:80]}")
        meta_raw = data.get("metadata", {})
        metadata = {
            "video_id": video_id,
            "title": meta_raw.get("title", ""),
            "channel_id": meta_raw.get("channel_id", ""),
            "channel_title": meta_raw.get("channel_title", ""),
            "category_id": "",
            "published_at": meta_raw.get("published_at", ""),
            "description": meta_raw.get("description", ""),
            "tags": meta_raw.get("tags", []),
            "thumbnail": "",
            "view_count": 0,
            "duration": "",
            "source_url": f"https://www.youtube.com/watch?v={video_id}",
            "extracted_at": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "_metadata_source": "volume_json",
        }

    return metadata, raw_transcript


print("✅ Step 1 함수 정의 완료 (Volume JSON [파일대기 + retry + metadata fallback] / YouTube API / 수동 테이블)")

# COMMAND ----------

# ==========================================
# 수집 실행: Volume JSON → YouTube API → 수동 테이블 폴백 → Delta 적재
# ==========================================
import json
from pyspark.sql import Row
from delta.tables import DeltaTable

run_ts = datetime.datetime.now()

if not SKIP_COLLECTION:
    print("="*60)
    print(f"📥 [Step 1] YouTube 데이터 수집 시작: {VIDEO_ID}")
    print("="*60)

    collected = False

    # ==========================================
    # 1차 시도: Volume JSON (API 서버 적재 데이터)
    # ==========================================
    try:
        metadata, raw_transcript = load_from_volume_json(VIDEO_ID)
        print(f"   ✅ Volume JSON 수집 성공")
        print(f"   ✅ 제목: {metadata['title']}")
        print(f"   ✅ 자막 세그먼트: {len(raw_transcript)}개")
        collected = True
    except Exception as vol_error:
        print(f"   ⚠️ Volume JSON 실패: {str(vol_error)[:200]}")

    # ==========================================
    # 2차 시도: YouTube API (프록시 경유)
    # ==========================================
    if not collected:
        try:
            metadata = get_video_metadata(VIDEO_ID)
            raw_transcript = extract_transcript(VIDEO_ID)
            print(f"   ✅ YouTube API 수집 성공")
            print(f"   ✅ 제목: {metadata['title']}")
            print(f"   ✅ 자막 세그먼트: {len(raw_transcript)}개")
            collected = True
        except Exception as api_error:
            print(f"   ⚠️ YouTube API 실패: {str(api_error)[:200]}")

    # ==========================================
    # 3차 시도: 수동 적재 테이블 폴백
    # ==========================================
    if not collected:
        print(f"\n🔄 수동 적재 테이블에서 폴백 시도...")
        has_manual_meta = False
        has_manual_transcript = False

        if spark.catalog.tableExists(MANUAL_METADATA_TABLE):
            df_manual_meta = spark.sql(f"SELECT * FROM {MANUAL_METADATA_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
            has_manual_meta = df_manual_meta.count() > 0

        if spark.catalog.tableExists(MANUAL_TRANSCRIPT_TABLE):
            df_manual_transcript = spark.sql(f"SELECT * FROM {MANUAL_TRANSCRIPT_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
            has_manual_transcript = df_manual_transcript.count() > 0

        if has_manual_meta and has_manual_transcript:
            meta_row = df_manual_meta.collect()[0]
            transcript_rows = df_manual_transcript.collect()

            # published_at: TIMESTAMP → str 변환
            published_at_val = meta_row["published_at"]
            if hasattr(published_at_val, 'isoformat'):
                published_at_str = published_at_val.isoformat()
            else:
                published_at_str = str(published_at_val) if published_at_val else ""

            # tags: ARRAY<STRING> → list 변환
            tags_val = meta_row["tags"]
            tags_list = list(tags_val) if tags_val else []

            metadata = {
                "video_id": meta_row["video_id"],
                "title": meta_row["title"],
                "channel_id": meta_row["channel_id"] or "",
                "channel_title": meta_row["channel_title"] or "",
                "published_at": published_at_str,
                "description": meta_row["description"] or "",
                "tags": tags_list,
                "thumbnail": meta_row["thumbnail"] or "",
                "view_count": int(meta_row["view_count"] or 0),
                "duration": meta_row["duration"] or "",
                "source_url": meta_row["source_url"] or f"https://www.youtube.com/watch?v={VIDEO_ID}",
            }

            # transcript: FLOAT start/duration → round
            raw_transcript = [
                {"text": r["text"], "start": round(float(r["start"]), 3), "duration": round(float(r["duration"]), 3)}
                for r in transcript_rows
            ]

            print(f"   ✅ 수동 테이블 폴백 성공!")
            print(f"   ✅ 제목: {metadata['title']}")
            print(f"   ✅ 자막 세그먼트: {len(raw_transcript)}개")
            collected = True
        elif has_manual_meta:
            raise Exception(f"Volume JSON + YouTube API + 수동 테이블 모두 실패: 메타데이터는 있지만 자막이 없음 ({VIDEO_ID})")
        elif has_manual_transcript:
            raise Exception(f"Volume JSON + YouTube API + 수동 테이블 모두 실패: 자막은 있지만 메타데이터가 없음 ({VIDEO_ID})")
        else:
            raise Exception(f"모든 수집 경로 실패 (Volume JSON / YouTube API / 수동 테이블): {VIDEO_ID}")

    # ==========================================
    # Delta 테이블 적재 (MERGE)
    # ==========================================
    tags_json = json.dumps(metadata.get("tags", []), ensure_ascii=False) if isinstance(metadata.get("tags"), list) else json.dumps([], ensure_ascii=False)

    raw_row = [Row(
        video_id=metadata["video_id"],
        title=metadata["title"],
        channel_id=metadata.get("channel_id", ""),
        channel_title=metadata.get("channel_title", ""),
        published_at=metadata.get("published_at", ""),
        description=metadata.get("description", ""),
        tags=tags_json,
        view_count=metadata.get("view_count", 0),
        duration=metadata.get("duration", ""),
        source_url=metadata.get("source_url", ""),
        thumbnail=metadata.get("thumbnail", ""),
        raw_transcript_json=json.dumps(raw_transcript, ensure_ascii=False),
        extracted_at=run_ts
    )]

    df_raw = spark.createDataFrame(raw_row)

    if spark.catalog.tableExists(RAW_TABLE):
        delta_table = DeltaTable.forName(spark, RAW_TABLE)
        delta_table.alias("t").merge(
            df_raw.alias("s"),
            "t.video_id = s.video_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        print(f"\n💾 MERGE 완료 → {RAW_TABLE}")
    else:
        df_raw.write.format("delta").mode("overwrite").saveAsTable(RAW_TABLE)
        print(f"\n💾 신규 테이블 생성 → {RAW_TABLE}")

    print(f"\n✅ Step 1 완료! video_id='{VIDEO_ID}' → {RAW_TABLE}")
    display(spark.sql(f"SELECT * FROM {RAW_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))
else:
    print(f"⏭️ [Step 1] 수집 스킵 → {RAW_TABLE}에 이미 존재: {VIDEO_ID}")

# 항상 taskValues 설정
dbutils.jobs.taskValues.set(key="video_id", value=VIDEO_ID)
