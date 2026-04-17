# 🔍 FactCheck Pipeline DAG

YouTube 영상의 팩트체크를 자동화하는 **Databricks Multi-Task Job** 파이프라인입니다.
LangGraph 기반 AI 에이전트가 영상 자막에서 주장을 추출하고, 웹 검색을 통해 과학적 근거를 교차 검증합니다.

## 📐 Architecture

```
                        ┌─────────────────────┐
                        │  step0_check_status  │  ← video_id 파라미터
                        │  (파이프라인 라우터)    │
                        └──────────┬──────────┘
                                   │
                          ┌────────▼────────┐
                          │   if_completed   │  ← Condition Task
                          │  (완료 여부 분기)  │
                          └───┬──────────┬───┘
                     true ◀───┘          └───▶ false
                  ┌───────────────┐    ┌───────────────┐
                  │ return_cached  │    │ step1_collect  │
                  │ (캐시 반환+웹훅) │    │ (데이터 수집)   │
                  └───────────────┘    └───────┬───────┘
                                          ┌────┴────┐
                                          │         │
                                 ┌────────▼──┐  ┌──▼────────┐
                                 │step2a_save│  │step2b_     │
                                 │_metadata  │  │preprocess  │
                                 │(메타 저장) │  │(전처리)     │
                                 └───────────┘  └──┬─────┬──┘
                                                   │     │
                                          ┌────────▼┐  ┌▼────────┐
                                          │step3a_   │  │step3b_   │
                                          │save_pre  │  │factcheck │
                                          │processed │  │(AI 검증)  │
                                          └──────────┘  └────┬────┘
                                                             │
                                                    ┌────────▼────────┐
                                                    │ step4_save_     │
                                                    │ reports         │
                                                    │ (리포트 저장)     │
                                                    └────────┬────────┘
                                                             │
                                                    ┌────────▼────────┐
                                                    │ step5_publish_  │
                                                    │ gold            │
                                                    │ (Gold 발행+웹훅)  │
                                                    └─────────────────┘

                  ※ on_failure_webhook: 어떤 태스크라도 실패 시 실행 (run_if: AT_LEAST_ONE_FAILED)
```

## 🗂 프로젝트 구조

```
FactCheck_Pipeline_GitHub/
├── README.md                          # 프로젝트 문서 (본 파일)
├── requirements.txt                   # Python 의존성
├── .env.example                       # 환경변수 템플릿 (Databricks Secrets 매핑)
├── notebooks/                         # Databricks 노트북 (Python)
│   ├── step0_check_status.py          # 파이프라인 라우터 — 테이블 존재 여부 확인
│   ├── step1_collect.py               # 데이터 수집 (Volume JSON → YouTube API → 수동 테이블)
│   ├── step2a_save_metadata.py        # 메타데이터 Silver 테이블 저장
│   ├── step2b_preprocess.py           # 자막 전처리 (노이즈 제거 + 스마트 청킹)
│   ├── step3a_save_preprocessed.py    # 전처리 결과 Silver 테이블 저장
│   ├── step3b_factcheck.py            # LangGraph 팩트체크 AI 에이전트
│   ├── step4_save_reports.py          # 분석 리포트 Silver 테이블 저장
│   ├── step5_publish_gold.py          # Gold 테이블 발행 + 완료 웹훅
│   ├── return_cached.py               # 캐시된 리포트 반환 + 웹훅
│   └── on_failure_webhook.py          # 실패 알림 웹훅
├── docs/
│   └── architecture.md                # 메달리온 아키텍처 & 테이블 스키마 상세
└── job_config/
    └── job_definition.json            # Databricks Job 정의 (API 호환)
```

## 🏗 메달리온 아키텍처 (Medallion Architecture)

| 계층 | 테이블 | 설명 |
|------|--------|------|
| **Bronze** | `acv_adb.bronze.raw_collections` | YouTube 원본 데이터 (메타데이터 + 자막 JSON) |
| **Staging** | `acv_adb.staging.staging_preprocessed` | 전처리된 자막 텍스트 |
| **Staging** | `acv_adb.staging.staging_factcheck` | AI 팩트체크 중간 결과 |
| **Silver** | `acv_adb.silver.video_metadata` | 정제된 비디오 메타데이터 |
| **Silver** | `acv_adb.silver.preprocessed_transcripts` | 최종 전처리 스크립트 |
| **Silver** | `acv_adb.silver.fact_check_reports` | 팩트체크 분석 리포트 |
| **Gold** | `acv_adb.gold.video_analysis_summary` | 영상별 요약 (점수, 등급, 결론) |
| **Gold** | `acv_adb.gold.video_analysis_details` | 주장별 상세 검증 결과 |

## ⚙️ 핵심 기술 스택

| 기술 | 용도 |
|------|------|
| **Databricks Jobs** | Multi-Task DAG 오케스트레이션 |
| **Delta Lake** | ACID 트랜잭션 + MERGE (UPSERT) |
| **LangGraph** | 팩트체크 에이전트 워크플로우 (추출→검색→분석) |
| **Groq (Llama 4 Scout)** | LLM 추론 (주장 추출 + 최종 분석) |
| **Tavily Search** | 실시간 웹 검색 (과학적 근거 수집) |
| **YouTube Data API v3** | 비디오 메타데이터 수집 |
| **youtube-transcript-api** | 자막 추출 (프록시 지원) |
| **Webhook** | 파이프라인 상태 알림 (score_update, complete, failed) |

## 🚀 시작하기

### 1. Databricks Secrets 설정

```bash
databricks secrets create-scope factcheck-pipeline

databricks secrets put-secret factcheck-pipeline google-api-key --string-value "YOUR_GOOGLE_API_KEY"
databricks secrets put-secret factcheck-pipeline groq-api-key --string-value "YOUR_GROQ_API_KEY"
databricks secrets put-secret factcheck-pipeline tavily-api-key --string-value "YOUR_TAVILY_API_KEY"
databricks secrets put-secret factcheck-pipeline proxy-url --string-value "YOUR_PROXY_URL"
```

### 2. Unity Catalog 테이블 생성

```sql
CREATE CATALOG IF NOT EXISTS acv_adb;
CREATE SCHEMA IF NOT EXISTS acv_adb.bronze;
CREATE SCHEMA IF NOT EXISTS acv_adb.staging;
CREATE SCHEMA IF NOT EXISTS acv_adb.silver;
CREATE SCHEMA IF NOT EXISTS acv_adb.gold;

CREATE TABLE IF NOT EXISTS acv_adb.gold.video_analysis_summary (
    video_id STRING NOT NULL,
    title STRING,
    channel_name STRING,
    published_at STRING,
    overall_trust_score DOUBLE,
    trust_level STRING,
    overall_summary STRING,
    analyzed_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS acv_adb.gold.video_analysis_details (
    claim_id BIGINT GENERATED ALWAYS AS IDENTITY,
    video_id STRING NOT NULL,
    chunk_index INT,
    claim_text STRING,
    verification_status STRING,
    individual_score DOUBLE,
    reason STRING,
    source_links ARRAY<STRING>
);
```

### 3. Job 실행

```bash
databricks jobs run-now JOB_ID --params '{"video_id": "dQw4w9WgXcQ"}'
```

## 📊 파이프라인 흐름 상세

1. **Step 0 — 상태 확인**: video_id 기준으로 Bronze/Staging/Silver 테이블 존재 여부를 확인하여 파이프라인 상태를 판별 (new / collected / preprocessed / completed)
2. **Condition 분기**: 이미 완료된 영상이면 캐시 반환, 아니면 수집부터 시작
3. **Step 1 — 수집**: Volume JSON → YouTube API → 수동 테이블 순서로 폴백하며 데이터 수집
4. **Step 2A/2B — 병렬 처리**: 메타데이터 저장과 자막 전처리를 동시 실행
5. **Step 3A/3B — 병렬 처리**: 전처리 결과 저장과 LangGraph 팩트체크를 동시 실행
6. **Step 4 — 리포트**: 팩트체크 결과 + 메타데이터를 결합하여 Silver 리포트 생성
7. **Step 5 — Gold 발행**: 서비스 레이어용 Summary/Details 테이블 발행 + 완료 웹훅 전송

## 🔔 웹훅 이벤트

| 이벤트 | 발생 시점 | 페이로드 |
|--------|----------|----------|
| `score_update` | Step 3B 완료 직후 | 점수, 등급, 결론 요약 |
| `complete` | Step 5 / return_cached 완료 | 전체 분석 결과 + claims |
| `failed` | 어떤 태스크든 실패 시 | 에러 상태 정보 |

## 📝 License

이 프로젝트는 학습 목적으로 제작되었습니다.
