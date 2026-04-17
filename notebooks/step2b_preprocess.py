# Databricks notebook source
# MAGIC %md
# MAGIC # Step 2B: 전처리 (분기 B)
# MAGIC raw_collections에서 자막을 읽어 노이즈 제거 + 스마트 청킹 후 staging_preprocessed에 저장합니다.

# COMMAND ----------

# ==========================================
# Step 2B: 전처리 (분기 B)
# raw_collections → staging_preprocessed
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step1_collect", key="video_id")
    except:
        raise ValueError("video_id를 가져올 수 없습니다.")

RAW_TABLE = "acv_adb.bronze.raw_collections"
STAGING_TABLE = "acv_adb.staging.staging_preprocessed"

# ==========================================
# 스마트 스킵: 이미 전처리된 경우 건너뛰기
# ==========================================
try:
    is_preprocessed = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="is_preprocessed")
    SKIP_PREPROCESS = (is_preprocessed == "true")
except:
    SKIP_PREPROCESS = False

print(f"🎬 Video ID: {VIDEO_ID}")
print(f"📥 입력: {RAW_TABLE}")
print(f"📤 출력: {STAGING_TABLE}")
if SKIP_PREPROCESS:
    print(f"⏭️ 이미 전처리됨 - 전처리 단계 스킵: {VIDEO_ID}")

# COMMAND ----------

# ==========================================
# 전처리 함수 (노이즈 제거 + 스마트 청킹)
# ==========================================
import re

def ultimate_noise_cutter(text):
    """통합 노이즈 제거"""
    if not isinstance(text, str): return None
    text = re.sub(r'\[.*?\]|\(.*?\)|<.*?>', '', text)
    text = re.sub(r'http[s]?://(?:[a-zA-Z]|[0-9]|[$-_@.&+]|[!*\(\),]|(?:%[0-9a-fA-F][0-9a-fA-F]))+', '', text)
    text = re.sub(r'www\.[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+', '', text)
    text = re.sub(r'[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+', '', text)
    text = text.strip()

    spam_phrases = [
        "구독과", "좋아요", "알림 설정", "시청해주셔서", "시청해 주셔서", "안녕하세요",
        "채널에 오신", "후원 계좌", "후원계좌", "링크를 확인", "댓글로 남겨", "문의는", "클릭해",
        "subscribe", "hit the bell", "thanks for watching", "welcome back",
        "link in the description", "leave a comment", "smash that like"
    ]
    if any(spam in text.lower() for spam in spam_phrases): return None
    if len(re.sub(r'[\W_]+', '', text)) <= 2: return None
    return text

def korean_smart_chunking(cleaned_items, target_sentences=2, max_length=200, gap_threshold=3.0):
    """한국어 스마트 청킹"""
    connecting_pattern = re.compile(r'(은|는|이|가|고|며|는데|서|니까|지만|을|를|에|에게|에서|로|으로|의|수|것|때|줄|데|바|할|될|텐|같|지|면|보다)\s*$')
    ending_pattern = re.compile(r'(다|요|죠|까|네)[.?!]*(\s+|$)')
    transition_pattern = re.compile(r'^(그리고|그래서|그러나|하지만|그런데|그러므로|또한|즉)\b')

    chunks, current_text, chunk_start_time, last_end_time, sentence_count = [], "", None, 0.0, 0

    for item in cleaned_items:
        start_time, duration, text = item['start'], item.get('duration', 2.0), item['text'].strip()
        if chunk_start_time is None: chunk_start_time = start_time

        if current_text and (transition_pattern.match(text) or (start_time - last_end_time) > gap_threshold):
            chunks.append({"time_range": f"{chunk_start_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
            current_text, chunk_start_time, sentence_count = "", start_time, 0

        current_text += text + " "
        last_end_time = start_time + duration
        found_endings = ending_pattern.findall(text)
        if found_endings: sentence_count += len(found_endings)
        is_connecting = connecting_pattern.search(text)

        if (sentence_count >= target_sentences or len(current_text) >= max_length) and not is_connecting:
            chunks.append({"time_range": f"{chunk_start_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
            current_text, chunk_start_time, sentence_count = "", None, 0

    if current_text.strip():
        s_time = chunk_start_time if chunk_start_time is not None else start_time
        chunks.append({"time_range": f"{s_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
    return chunks

def english_smart_chunking(cleaned_items, target_sentences=2, min_length=120, max_length=250, gap_threshold=3.0):
    """영어 스마트 청킹"""
    connecting_pattern = re.compile(r'\b(and|or|but|because|if|since|that|which|who|with|to|in|on|at|by|for|of|the|a|an|is|are|was|were|will|would|can|could|should|be|as|than)\s*$', re.IGNORECASE)
    ending_pattern = re.compile(r'[.?!]+(\s+|$)')
    transition_pattern = re.compile(r'^(however|therefore|moreover|thus|meanwhile|additionally|furthermore|nevertheless)\b', re.IGNORECASE)
    clause_starter_pattern = re.compile(r'^(i|you|he|she|we|they|it|this|that|there|here|so|now|well|then|anyway)\b', re.IGNORECASE)

    chunks, current_text, chunk_start_time, last_end_time, sentence_count = [], "", None, 0.0, 0

    for item in cleaned_items:
        start_time, duration, text = item['start'], item.get('duration', 2.0), item['text'].strip()
        if chunk_start_time is None: chunk_start_time = start_time

        if current_text and (transition_pattern.match(text) or (start_time - last_end_time) > gap_threshold):
            chunks.append({"time_range": f"{chunk_start_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
            current_text, chunk_start_time, sentence_count = "", start_time, 0

        if len(current_text) >= min_length and clause_starter_pattern.match(text) and not connecting_pattern.search(current_text):
            chunks.append({"time_range": f"{chunk_start_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
            current_text, chunk_start_time, sentence_count = "", start_time, 0

        current_text += text + " "
        last_end_time = start_time + duration
        if ending_pattern.findall(text): sentence_count += 1
        is_connecting = connecting_pattern.search(text)

        if (sentence_count >= target_sentences or len(current_text) >= max_length) and not is_connecting:
            chunks.append({"time_range": f"{chunk_start_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
            current_text, chunk_start_time, sentence_count = "", None, 0

    if current_text.strip():
        s_time = chunk_start_time if chunk_start_time is not None else start_time
        chunks.append({"time_range": f"{s_time:.1f} - {last_end_time:.1f}", "text_chunk": current_text.strip()})
    return chunks

def detect_language(raw_transcript):
    """언어 감지 (한국어/영어)"""
    if not raw_transcript: return "EN"
    sample_text = "".join([item.get("text", "") for item in raw_transcript[:20]])
    return "KO" if len(re.findall(r'[가-힣]', sample_text)) >= 5 else "EN"

def preprocess_transcript(raw_transcript, metadata):
    """전처리 통합 함수: 노이즈 제거 → 언어 감지 → 스마트 청킹 → 포매팅"""
    detected_lang = detect_language(raw_transcript)

    cleaned_items = []
    for item in raw_transcript:
        clean_text = ultimate_noise_cutter(item.get("text", ""))
        if clean_text:
            cleaned_items.append({"text": clean_text, "start": item["start"], "duration": item.get("duration", 2.0)})

    if cleaned_items:
        final_chunks = korean_smart_chunking(cleaned_items) if detected_lang == "KO" else english_smart_chunking(cleaned_items)
    else:
        final_chunks = []

    merged_script = "\n\n".join([chunk["text_chunk"] for chunk in final_chunks])
    formatted_content = f"""---
title: \"{metadata.get('title')}\"
source: \"{metadata.get('source_url', '')}\"
language: \"{detected_lang}\"
---

{merged_script}"""

    return formatted_content, detected_lang

print("✅ 전처리 함수 정의 완료")

# COMMAND ----------

# ==========================================
# 전처리 실행 및 스테이징 테이블 저장 (스마트 스킵 적용)
# ==========================================
import json
from pyspark.sql import Row
from delta.tables import DeltaTable
from datetime import datetime

if not SKIP_PREPROCESS:
    print("="*60)
    print(f"🔧 [Step 2B] 전처리 시작: {VIDEO_ID}")
    print("="*60)

    # raw_collections에서 데이터 읽기
    df_raw = spark.sql(f"SELECT * FROM {RAW_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
    raw_rows = df_raw.collect()
    if not raw_rows:
        raise Exception(f"❌ {RAW_TABLE}에 {VIDEO_ID} 데이터가 없습니다. step1_collect를 확인하세요.")
    raw_row = raw_rows[0]

    raw_transcript = json.loads(raw_row["raw_transcript_json"])
    metadata = {"title": raw_row["title"], "source_url": raw_row["source_url"]}

    # 전처리 실행
    formatted_transcript, detected_lang = preprocess_transcript(raw_transcript, metadata)

    print(f"   ✅ 감지된 언어: {detected_lang}")
    print(f"   ✅ 정제된 스크립트 길이: {len(formatted_transcript):,} 문자")

    # 스테이징 테이블 저장
    staging_row = [Row(
        video_id=VIDEO_ID,
        formatted_transcript=formatted_transcript,
        detected_lang=detected_lang,
        processed_at=datetime.now()
    )]

    df_staging = spark.createDataFrame(staging_row)

    if spark.catalog.tableExists(STAGING_TABLE):
        dt = DeltaTable.forName(spark, STAGING_TABLE)
        dt.alias("t").merge(
            df_staging.alias("s"),
            "t.video_id = s.video_id"
        ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
        print(f"\n💾 MERGE 완료 → {STAGING_TABLE}")
    else:
        df_staging.write.format("delta").saveAsTable(STAGING_TABLE)
        print(f"\n💾 신규 생성 → {STAGING_TABLE}")

    display(spark.sql(f"SELECT video_id, detected_lang, length(formatted_transcript) as transcript_length, processed_at FROM {STAGING_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))
else:
    print(f"⏭️ [Step 2B] 전처리 스킵 → {STAGING_TABLE}에 이미 존재: {VIDEO_ID}")

# 항상 taskValues 설정
dbutils.jobs.taskValues.set(key="video_id", value=VIDEO_ID)
