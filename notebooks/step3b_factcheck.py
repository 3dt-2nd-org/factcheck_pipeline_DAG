# Databricks notebook source
# MAGIC %md
# MAGIC # Step 3B: LangGraph 팩트체크 (분기 B-2)
# MAGIC LangGraph 기반 AI 에이전트가 자막에서 주장을 추출하고, Tavily 웹 검색으로 과학적 근거를 수집한 뒤, 최종 신뢰도 분석을 수행합니다.

# COMMAND ----------

import importlib
_missing = []
for _mod, _pkg in [("langgraph", "langgraph"), ("langchain_groq", "langchain-groq"), ("langchain_community", "langchain-community"), ("tavily", "tavily-python"), ("langchain", "langchain")]:
    try:
        importlib.import_module(_mod)
    except ImportError:
        _missing.append(_pkg)
if _missing:
    import subprocess
    subprocess.check_call(["pip", "install", "-q"] + _missing)
    dbutils.library.restartPython()
else:
    print("✅ 패키지 이미 설치됨 - pip install 스킵")

# COMMAND ----------

# ==========================================
# Step 3B: LangGraph 팩트체크 (분기 B-2)
# staging_preprocessed → staging_factcheck
# ==========================================
try:
    VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step0_check_status", key="video_id")
except:
    try:
        VIDEO_ID = dbutils.jobs.taskValues.get(taskKey="step2b_preprocess", key="video_id")
    except:
        raise ValueError("video_id를 가져올 수 없습니다.")

import os
os.environ["GROQ_API_KEY"] = dbutils.secrets.get(scope="factcheck-pipeline", key="groq-api-key")
os.environ["TAVILY_API_KEY"] = dbutils.secrets.get(scope="factcheck-pipeline", key="tavily-api-key")

STAGING_PREPROCESS_TABLE = "acv_adb.staging.staging_preprocessed"
STAGING_FACTCHECK_TABLE = "acv_adb.staging.staging_factcheck"

print(f"🎬 Video ID: {VIDEO_ID}")
print(f"📥 입력: {STAGING_PREPROCESS_TABLE}")
print(f"📤 출력: {STAGING_FACTCHECK_TABLE}")

# COMMAND ----------

# ==========================================
# LangGraph 팩트체크 에이전트 정의
# ==========================================
import os
import asyncio
import operator
from typing import TypedDict, List, Dict, Annotated
from langchain_groq import ChatGroq
from langchain_core.prompts import ChatPromptTemplate
from langchain_core.output_parsers import JsonOutputParser
from langchain_community.tools.tavily_search import TavilySearchResults
from langgraph.graph import StateGraph, START, END
from langgraph.types import Send

# 상태 정의
class AgentState(TypedDict):
    transcript: str
    search_results: Annotated[List[str], operator.add]
    extracted_claims: List[dict]
    final_analysis: dict
    loop_count: int

class ClaimSearchState(TypedDict):
    claim: dict

# LLM 및 도구 설정
llm = ChatGroq(model_name="meta-llama/llama-4-scout-17b-16e-instruct")
tavily_tool = TavilySearchResults(
    k=3,
    search_depth="basic",
    exclude_domains=["wikipedia.org", "ko.wikipedia.org", "namu.wiki", "kin.naver.com", "blog.naver.com", "tistory.com"]
)

# ==========================================
# 노드 함수들
# ==========================================
def extraction_node(state: AgentState):
    """주장 추출 노드"""
    prompt = ChatPromptTemplate.from_template("""[System Prompt]
당신은 텍스트에서 검증 가능한 과학적, 의학적 명제를 추출하는 '데이터 분석가'입니다.
제공된 유튜브 스크립트에서 단순히 언급된 키워드를 뜻지 말고, '화자(유튜버)가 최종적으로 도달한 결론'을 중심으로 주장을 추출하십시오. 화자의 발화 맥락을 훼손하지 마십시오. 인용된 주장이 아닌 화자의 결론적 입장을 명확히 구분하여 추출하십시오. 모든 주장을 추출할 때, 문장의 주어를 반드시 '화자(유튜버)'로 고정하십시오.

[추출 개수 제한]
    영상에서 가장 핵심적이고 검증이 시급한 주장을 **최대 4개**까지만 엄선하여 추출하십시오.
    중요도가 낮은 부차적 설명은 제외하십시오.

[주장 추출 규칙]
1. 문장 형태 유지: "A는 B이다" 또는 "A가 B라고 주장한다"와 같이 화자의 입장이 드러나는 완전한 문장으로 추출하십시오.
2. 스탠스(Stance) 명시: 단순 언급 여부보다도, 각 주장마다 화자가 이 내용을 '긍정(옹호)'하는지, '부정(비판/반박)'하는지 반드시 구분하십시오.
각 주장마다 C01, C02 등 고유한 claim_id를 부여하십시오.
인사말, 배경 설명, 감정적 호소 등 불필요한 서술어구는 철저히 배제하십시오.

[추출 및 분석 규칙]
1. 인과관계 분리: 화자가 주장하는 '작동 원리 및 기전(Cause)'과 그로 인해 발생한다고 주장하는 '결과 및 효능(Effect)'을 분리하여 명시하십시오.
2. 검증 가능성: 과학 논문, 의학 데이터베이스 등을 통해 참/거짓 여부를 판별할 수 있는 구체적인 명제만 추출하십시오.
3. JSON 형식으로 출력하십시오.
[출력 형식 (JSON)]
{{
  "extracted_claims": [
    {{
      "claim_id": "C01",
      "claim_text": "화자의 입장이 반영된 구체적인 주장 문장",
      "is_rebuttal": "Yes / No (화자가 이 내용을 비판/반박하고 있는가?)",
      "video_overall_stance": "비판 / 옹호 / 중립",
      "cause_and_mechanism": "스크립트에서 주장하는 원인 또는 물리화학적 기전",
      "claimed_effect": "해당 기전으로 인해 발생한다고 주장하는 생물학적/의학적 결과",
      "search_queries": [
        "해당 주장의 과학적 근거 존재 여부를 확인할 수 있는 검색어",
        "해당 기전의 논리적 오류를 확인할 수 있는 검색어"
      ]
    }}
  ]
}}
 유튜브 스크립트: {transcript}""")
    chain = prompt | llm | JsonOutputParser()
    result = chain.invoke({"transcript": state["transcript"]})
    return {"extracted_claims": result.get("extracted_claims", [])}

def map_claims(state: AgentState):
    """주장별 병렬 검색을 위한 Send 매핑"""
    return [Send("searcher", {"claim": c}) for c in state["extracted_claims"]]

async def searcher_node(state: ClaimSearchState):
    """웹 검색 노드 (병렬 실행)"""
    claim = state.get("claim")
    if not claim:
        return {"search_results": []}

    semaphore = asyncio.Semaphore(3)

    async with semaphore:
        query = claim["search_queries"][0]
        search_data = await tavily_tool.ainvoke({"query": query})

        strict_results = [
            res for res in search_data
            if res.get('score', 0) >= 0.95
        ]

        if not strict_results:
            result_text = f"Claim ID: {claim['claim_id']} - [신뢰도 95점 이상 결과 없음]"
        else:
            result_text = f"Claim ID: {claim['claim_id']}\nResults: {strict_results}"

        return {"search_results": [result_text]}

def analysis_node(state: AgentState):
    """최종 분석 노드"""
    prompt = ChatPromptTemplate.from_template("""[System Prompt]
당신은 과학적 검증 및 의학적 인과관계 분석 전문가입니다. 반드시 한국어로, 지정된 JSON 형식으로 응답하십시오.
제공된 [추출된 주장]의 기전(Cause)과 효능(Effect)을 [웹 검색 근거]와 대조하여, 현대 주류 과학계의 일반적인 상식과 일치하는지, 혹은 논리적 비약이 있는지 분석하십시오.

[출처 신뢰도 평가 규칙]
1. 최우선(High): .gov(정부), .edu(교육기관), Nature/Science 등 저명 학술지, 공신력 있는 의학 데이터베이스(PubMed 등).
2. 참고(Medium): 주요 언론사 뉴스 보도.
3. 배제(Low): 위키피디아 형식, 개인 블로그, 카페, Q&A 커뮤니티 정보.

[중요: 뉴앙스 파악 및 역전 로직]
1. 화자가 특정 가설을 언급하더라도, 'is_rebuttal'이 'Yes'이거나 문맥상 이를 '비판'하고 있다면:
   - 해당 주장이 검색 결과와 일치하지 않는 것이 곧 '진실(Fact)'을 말하고 있는 것입니다.
   - 이 경우 verification_status를 'Fact'로 분류하고 100점을 부여하십시오.
2. 위해성 페널티(-15점)는 유사과학을 '권장'할 때만 적용하며, 유사과학의 위험성을 '고발'하는 경우에는 절대 적용하지 마십시오.

[분석 및 데이터 활용 규칙]
1. 근거 중심 분석: 모든 판별은 제공된 [웹 검색 근거] 내의 과학적 사실과 교차 검증되어야 합니다.
2. 인과관계 정밀 검증: 물리화학적 현상(원인)이 사실이더라도, 그것이 주장하는 의학적 효능(결과)으로 이어지는 기전이 과학적으로 입증되지 않았다면 '논리적 비약'으로 처리하십시오.
3. 유사과학 판별 기준: 임상적 근거 없이 '확신'을 주는 표현, 과학적 용어를 오용한 기만적 설명이 포함된 경우 'Pseudoscience'로 분류하십시오.

[스코어링 산출 공식]
1. 각 주장별 개별 점수 (최대 100점):
   - [기본점수]: Fact(70) / Unverified(40) / Pseudoscience(10)
   - [가산점]: 저명 학술지/공식 기관 근거 존재 시(+20), 논리적 인과관계 명확 시(+10)
   - [감점]: 개인적 실험이나 주관적 경험에만 의존 시(-15), 감정적 호소나 자극적 표현 사용 시(-5)
2. 위해성 페널티: 해당 주장이 신체적, 재산상 위해를 끼칠 가능성이 있다면 해당 주장의 점수를 15점 감점하십시오.

[출력 형식 가이드]
{{
  "conclusion": "영상 전체의 유사과학 위험도 및 신뢰성에 대한 요약",
  "claim_analysis": [
      {{
        "claim_id": "C01",
        "is_core_claim": "Yes / No",
        "verification_status": "Fact / Pseudoscience / Unverified",
        "individual_score": "해당 주장의 개별 점수",
        "is_harmful": "위해성 여부 (Yes/No)",
        "scientific_evidence": "판단의 결정적 근거 요약",
        "reference_url": "가장 신뢰도 높은 근거 URL",
        "causality_evaluation": "기전과 효능의 논리적 연결성 분석",
        "logical_argumentation": "핵심 논리 오류 및 왔곡 지점 기술",
        "deceptive_check": "기만적 표현 및 임상 근거 부재 확인"
      }}
    ]
}}

추출된 주장: {claims}
[웹 검색 근거]: {search_results}""")

    chain = prompt | llm | JsonOutputParser()
    raw_analysis = chain.invoke({
        "claims": state["extracted_claims"],
        "search_results": state.get("search_results", "검색 결과 없음")
    })

    # Python 산술 계산
    claims_list = raw_analysis.get("claim_analysis", [])
    if not claims_list:
        return {"final_analysis": raw_analysis}

    def to_float(val):
        try: return float(val)
        except: return 0.0

    core_scores = [to_float(c['individual_score']) for c in claims_list if c.get('is_core_claim') == 'Yes']
    other_scores = [to_float(c['individual_score']) for c in claims_list if c.get('is_core_claim') != 'Yes']

    if not core_scores and not other_scores:
        avg_core = avg_others = 0
    elif not core_scores:
        avg_others = sum(other_scores) / len(other_scores)
        avg_core = avg_others
    elif not other_scores:
        avg_core = sum(core_scores) / len(core_scores)
        avg_others = avg_core
    else:
        avg_core = sum(core_scores) / len(core_scores)
        avg_others = sum(other_scores) / len(other_scores)

    final_score = round((avg_core * 0.5) + (avg_others * 0.4) + 10, 2)
    final_score = min(100.0, final_score)

    if final_score >= 80:
        indicator = "🟢(안전)"
    elif final_score >= 50:
        indicator = "🟡(주의)"
    else:
        indicator = "🔴(위험)"

    ordered_result = {
        "final_trust_score": final_score,
        "trust_level_indicator": indicator,
        "conclusion": raw_analysis.get("conclusion"),
        "claim_analysis": claims_list
    }

    return {"final_analysis": ordered_result}

# ==========================================
# 그래프 빌드 및 컴파일
# ==========================================
workflow = StateGraph(AgentState)

workflow.add_node("extractor", extraction_node)
workflow.add_node("searcher", searcher_node)
workflow.add_node("analyzer", analysis_node)

workflow.set_entry_point("extractor")
workflow.add_conditional_edges("extractor", map_claims)
workflow.add_edge("searcher", "analyzer")
workflow.add_edge("analyzer", END)

factcheck_app = workflow.compile()

print("✅ LangGraph 팩트체크 에이전트 컴파일 완료")

# COMMAND ----------

# ==========================================
# 팩트체크 실행 및 스테이징 저장
# ==========================================
import json
import requests as req
from pyspark.sql import Row
from delta.tables import DeltaTable
from datetime import datetime

print("="*60)
print(f"🤖 [Step 3B] LangGraph 팩트체크 시작: {VIDEO_ID}")
print("="*60)

# 전처리된 텍스트 읽기
df_staging = spark.sql(f"SELECT * FROM {STAGING_PREPROCESS_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID})
staging_rows = df_staging.collect()
if not staging_rows:
    raise Exception(f"❌ {STAGING_PREPROCESS_TABLE}에 {VIDEO_ID} 데이터가 없습니다. step2b를 확인하세요.")
staging_row = staging_rows[0]
formatted_transcript = staging_row["formatted_transcript"]

print(f"   📝 입력 텍스트 길이: {len(formatted_transcript):,} 문자")

# LangGraph 실행
initial_input = {
    "transcript": formatted_transcript,
    "search_results": [],
    "extracted_claims": [],
    "final_analysis": {},
    "loop_count": 0
}

final_state = await factcheck_app.ainvoke(initial_input)

print(f"   ✅ 추출된 주장 수: {len(final_state.get('extracted_claims', []))}개")
print(f"   ✅ 검색 결과 수: {len(final_state.get('search_results', []))}개")

analysis = final_state.get("final_analysis", {})
print(f"   🎯 최종 신뢰도 점수: {analysis.get('final_trust_score', 'N/A')}점")
print(f"   🚦 신뢰도 등급: {analysis.get('trust_level_indicator', 'N/A')}")

# ==========================================
# 중간 웹훅: score_update (점수 산출 즉시 전송)
# ==========================================
DEFAULT_WEBHOOK_URL = "https://acv-project.koreacentral.cloudapp.azure.com"
try:
    WEBHOOK_URL = dbutils.widgets.get("webhook_url") or DEFAULT_WEBHOOK_URL
except:
    WEBHOOK_URL = DEFAULT_WEBHOOK_URL

def send_webhook(video_id: str, event_type: str, data: dict):
    payload = {
        "video_id": video_id,
        "event_type": event_type,
        "data": data
    }
    try:
        resp = req.post(f"{WEBHOOK_URL}/api/webhook/databricks", headers={"Content-Type": "application/json"}, json=payload, timeout=5)
        resp.raise_for_status()
        print(f"[Webhook Success] {event_type} event sent for {video_id}")
    except req.exceptions.RequestException as e:
        print(f"[Webhook Failed] {e}")

send_webhook(
    video_id=VIDEO_ID,
    event_type="score_update",
    data={
        "score": float(analysis.get("final_trust_score", 0)),
        "status": analysis.get("trust_level_indicator", ""),
        "details": analysis.get("conclusion", "")[:200],
        "title": "",
        "channel_name": "",
        "published_at": "",
        "analyzed_at": "",
        "claims": []
    }
)

# ==========================================
# 스테이징 테이블 저장
# ==========================================
run_ts = datetime.now()

factcheck_row = [Row(
    video_id=VIDEO_ID,
    final_trust_score=float(analysis.get("final_trust_score", 0.0)),
    trust_level_indicator=analysis.get("trust_level_indicator", ""),
    conclusion=analysis.get("conclusion", ""),
    claim_analysis_json=json.dumps(analysis.get("claim_analysis", []), ensure_ascii=False),
    extracted_claims_json=json.dumps(final_state.get("extracted_claims", []), ensure_ascii=False),
    search_results_json=json.dumps(final_state.get("search_results", []), ensure_ascii=False),
    processed_at=run_ts
)]

df_factcheck = spark.createDataFrame(factcheck_row)

if spark.catalog.tableExists(STAGING_FACTCHECK_TABLE):
    dt = DeltaTable.forName(spark, STAGING_FACTCHECK_TABLE)
    dt.alias("t").merge(
        df_factcheck.alias("s"),
        "t.video_id = s.video_id"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()
    print(f"\n💾 MERGE 완료 → {STAGING_FACTCHECK_TABLE}")
else:
    df_factcheck.write.format("delta").saveAsTable(STAGING_FACTCHECK_TABLE)
    print(f"\n💾 신규 생성 → {STAGING_FACTCHECK_TABLE}")

# 다음 Task에 video_id 전달
dbutils.jobs.taskValues.set(key="video_id", value=VIDEO_ID)

display(spark.sql(f"SELECT video_id, final_trust_score, trust_level_indicator, conclusion, processed_at FROM {STAGING_FACTCHECK_TABLE} WHERE video_id = :video_id", {"video_id": VIDEO_ID}))
