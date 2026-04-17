# FactCheck Pipeline — 아키텍처 상세 문서

## 메달리온 아키텍처 (Medallion Architecture)

본 파이프라인은 Databricks Delta Lake 기반의 4계층 메달리온 아키텍처를 사용합니다.

```
┌─────────────────────────────────────────────────────────────────────┐
│  External Sources                                                   │
│  (YouTube API, Volume JSON, Manual Tables)                         │
└──────────────────────────┬──────────────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────┐
│  Bronze Layer (Raw)                                          │
│  ┌────────────────────────────────────────────────────┐     │
│  │  acv_adb.bronze.raw_collections                     │     │
│  │  - 원본 메타데이터 + 자막 JSON 그대로 저장            │     │
│  │  - MERGE(UPSERT) by video_id                        │     │
│  └────────────────────────────────────────────────────┘     │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────┐
│  Staging Layer (Intermediate)                                │
│  ┌──────────────────────────────┐  ┌──────────────────────┐ │
│  │  staging.staging_preprocessed │  │ staging.staging_     │ │
│  │  - 노이즈 제거 + 스마트 청킹    │  │ factcheck            │ │
│  │  - 언어 감지 결과              │  │ - LLM 분석 결과 JSON  │ │
│  └──────────────────────────────┘  └──────────────────────┘ │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────┐
│  Silver Layer (Refined)                                      │
│  ┌──────────────────────┐  ┌────────────────────────────┐   │
│  │  silver.video_metadata│  │ silver.preprocessed_       │   │
│  │  - 정제된 메타데이터    │  │ transcripts                │   │
│  └──────────────────────┘  │ - 최종 전처리 스크립트        │   │
│  ┌──────────────────────────┤                             │   │
│  │  silver.fact_check_reports│                             │   │
│  │  - 팩트체크 분석 리포트   └────────────────────────────┘   │
│  └──────────────────────────┘                                │
└──────────────────────────┬──────────────────────────────────┘
                           │
                           ▼
┌──────────────────────────────────────────────────────────────┐
│  Gold Layer (Serving)                                        │
│  ┌───────────────────────────┐  ┌──────────────────────────┐│
│  │ gold.video_analysis_      │  │ gold.video_analysis_     ││
│  │ summary                   │  │ details                  ││
│  │ - 영상별 종합 점수/등급    │  │ - 주장별 상세 검증 결과   ││
│  └───────────────────────────┘  └──────────────────────────┘│
└─────────────────────────────────────────────────────────────┘
```

## 테이블 스키마

### Bronze: `acv_adb.bronze.raw_collections`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| video_id | STRING | YouTube 비디오 ID (PK) |
| title | STRING | 영상 제목 |
| channel_id | STRING | 채널 ID |
| channel_title | STRING | 채널명 |
| published_at | STRING | 게시일 |
| description | STRING | 영상 설명 |
| tags | STRING (JSON) | 태그 배열 |
| view_count | BIGINT | 조회수 |
| duration | STRING | 재생시간 |
| source_url | STRING | YouTube URL |
| thumbnail | STRING | 썸네일 URL |
| raw_transcript_json | STRING | 원본 자막 JSON |
| extracted_at | TIMESTAMP | 수집 시각 |

### Staging: `acv_adb.staging.staging_preprocessed`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| video_id | STRING | YouTube 비디오 ID (PK) |
| formatted_transcript | STRING | 전처리 완료된 스크립트 (Markdown) |
| detected_lang | STRING | 감지된 언어 (KO/EN) |
| processed_at | TIMESTAMP | 전처리 시각 |

### Staging: `acv_adb.staging.staging_factcheck`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| video_id | STRING | YouTube 비디오 ID (PK) |
| final_trust_score | DOUBLE | 최종 신뢰도 점수 (0-100) |
| trust_level_indicator | STRING | 등급 표시 |
| conclusion | STRING | 결론 요약 |
| claim_analysis_json | STRING | 주장별 분석 결과 JSON |
| extracted_claims_json | STRING | 추출된 주장 JSON |
| search_results_json | STRING | 웹 검색 결과 JSON |
| processed_at | TIMESTAMP | 처리 시각 |

### Silver: `acv_adb.silver.video_metadata`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| video_id | STRING | YouTube 비디오 ID (PK) |
| title | STRING | 영상 제목 |
| channel_id | STRING | 채널 ID |
| channel_title | STRING | 채널명 |
| published_at | STRING | 게시일 |
| description | STRING | 영상 설명 |
| tags | STRING (JSON) | 태그 배열 |
| view_count | BIGINT | 조회수 |
| duration | STRING | 재생시간 |
| source_url | STRING | YouTube URL |
| thumbnail | STRING | 썸네일 URL |
| saved_at | TIMESTAMP | 저장 시각 |

### Silver: `acv_adb.silver.fact_check_reports`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| video_id | STRING | YouTube 비디오 ID (PK) |
| title | STRING | 영상 제목 |
| language | STRING | 감지된 언어 |
| final_trust_score | DOUBLE | 최종 신뢰도 점수 |
| trust_level_indicator | STRING | 등급 표시 |
| conclusion | STRING | 결론 요약 |
| claim_analysis | STRING | 주장별 분석 JSON |
| extracted_claims | STRING | 추출된 주장 JSON |
| search_results | STRING | 검색 결과 JSON |
| run_timestamp | TIMESTAMP | 실행 시각 |

### Gold: `acv_adb.gold.video_analysis_summary`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| video_id | STRING | YouTube 비디오 ID (PK) |
| title | STRING | 영상 제목 |
| channel_name | STRING | 채널명 |
| published_at | STRING | 게시일 |
| overall_trust_score | DOUBLE | 종합 신뢰도 점수 |
| trust_level | STRING | 등급 (안전/주의/위험) |
| overall_summary | STRING | 전체 요약 |
| analyzed_at | TIMESTAMP | 분석 시각 |

### Gold: `acv_adb.gold.video_analysis_details`
| 컬럼 | 타입 | 설명 |
|------|------|------|
| claim_id | BIGINT | 주장 ID (IDENTITY 자동생성) |
| video_id | STRING | YouTube 비디오 ID |
| chunk_index | INT | 주장 순번 |
| claim_text | STRING | 주장 텍스트 |
| verification_status | STRING | 검증 상태 (Fact/Pseudoscience/Unverified) |
| individual_score | DOUBLE | 개별 점수 |
| reason | STRING | 판단 근거 |
| source_links | ARRAY<STRING> | 근거 URL 목록 |

## 데이터 적재 전략

모든 테이블은 **Delta Lake MERGE (UPSERT)** 패턴을 사용합니다:
- `video_id`를 기준으로 기존 데이터가 있으면 UPDATE, 없으면 INSERT
- Gold Details 테이블은 `claim_id`가 IDENTITY 컬럼이므로 DELETE → INSERT 패턴 사용
- 테이블이 존재하지 않을 경우 `saveAsTable`로 자동 생성

## 스마트 스킵 (Smart Skip)

Step 0에서 각 계층의 데이터 존재 여부를 미리 확인하여, 이미 처리된 단계는 건너뛰는 최적화를 적용합니다:
- `is_collected = true` → Step 1 수집 스킵
- `is_preprocessed = true` → Step 2B 전처리 스킵
- `is_completed = true` → 전체 파이프라인 스킵 → 캐시 반환
