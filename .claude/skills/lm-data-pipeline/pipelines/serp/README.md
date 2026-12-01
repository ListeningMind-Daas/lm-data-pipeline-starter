# SERP·AI 개요 수집 파이프라인 (`serp`)

적재된 run(MI 또는 트렌드)의 키워드 마스터로 `/serp` 를 키워드당 1회 부르고, 응답을 bronze → silver 로 남긴다.
MI·트렌드 엔진과 분리된 파이프라인이다. 엔진은 표준 라이브러리만 쓴다.

## 왜 따로 두나

- AIO 전용 엔드포인트 `/ai_overview/analyze` 는 2026-10-13 명세에서 삭제됐다. AIO 는 `/serp` 로만 받는다
- `/serp` 는 키워드당 30크레딧(명세 v1.0.15 · 출력 과금 없음). `features=["ai_overview"]` 로 좁혀도 30이 그대로 나간다(2026-10-30 실측 1건) —
  그래서 **전체 블록을 한 번 받아** SERP 블록과 AIO 를 함께 쓴다. 따로 부르면 두 배다
- `/serp` 는 호출 시점이 아니라 **저장된 스냅샷**을 돌려준다(2026-10-30 호출에 10-10 수집본). 모든 표에 `collected_at` 을 남긴다.
  `collected_at` 이 없는 응답은 빈칸으로 두고 `request_at` 으로 채우지 않는다

## 흐름

```
plan     원본 run 키워드 마스터 → 대상 고르기 → targets/serp_targets.csv · 견적 targets/quote.json   (0크레딧)
collect  견적 번호로 승인 → /serp 키워드당 1회 → raw/*.json · bronze/serp_raw.csv · cost/api_call_log.csv
build    bronze → silver 4표                                                              (0크레딧)
```

```bash
python3 .claude/skills/lm-data-pipeline/pipelines/serp/scripts/serp_pipeline.py plan --source <MI·트렌드 run 폴더> --out <serp run 폴더> --top 50
python3 .claude/skills/lm-data-pipeline/pipelines/serp/scripts/serp_pipeline.py collect --out <serp run 폴더> --approve <견적 번호>
python3 .claude/skills/lm-data-pipeline/pipelines/serp/scripts/serp_pipeline.py build --out <serp run 폴더>
```

적재기(lmdp)로 쓰면 `lmdp init <프로젝트> --pipeline serp --category <품목> --source-run <run 폴더>` →
`lmdp run <프로젝트> --run-date … --phases plan|collect|build` (`collect` 는 `-- --approve <견적 번호>`) → `lmdp load`.

### 대상 고르기

- 기본: 대표 행만(`is_variant` 제외) · 노이즈 판정 행 제외 · 검색량(`volume_total`) 내림차순
- `--top N` 상위 N개 · `--aio-only` 는 `keyword_info(all)` 피처의 `f_ai_overview`≥1 인 키워드만
  - `f_ai_overview` 는 월 그레인, `/serp` 는 스냅샷이라 둘이 어긋날 수 있다. 거른 대상의 AIO 노출 비율을 전체 노출 비율로 쓰지 않는다
- 원본 위치: MI `tables/02_silver_master/keywords_master.csv`(+`keyword_features.csv`) · 트렌드 `silver/KEYWORDS_MASTER.csv`(+`KEYWORDS_FEATURES.csv`)

### 견적·승인·원장

- 단가는 코드에 두지 않는다 — 운영 `/openapi.json`(공개·무과금)의 `SerpCost` 기본값을 읽는다. `--spec` 으로 명세 파일, `--unit-cost` 로 직접 줄 수 있다
- 견적 번호 = 대상 키워드 목록·시장·단가의 해시. 대상이 바뀌면 번호가 맞지 않아 수집이 멈춘다(크레딧을 쓰지 않는다)
- 상한은 기본 견적액(`--max-credits` 로 바꾼다). 이미 받은 키워드는 다시 부르지 않는다(이어 받기)
- 원장 `cost/api_call_log.csv` 는 응답의 `cost_detail` 을 그대로 적는다. `used_credits_month` 는 **월간 누적**(잔여 아님)
- 401·402·403 이면 남은 키워드를 부르지 않고 멈춘다

## 표 (정본: `loader/design/schema_design.*`)

| 층 | 표 | 1행 |
|---|---|---|
| `serp_targets` | `serp_targets` | 대상 키워드 |
| `serp_bronze` | `serp_raw` | 응답 1개(무변형 `payload` + `collected_at`) |
| `serp_silver` | `serp_blocks` | SERP 블록 1개(화면 순서 `sequence`) |
| | `aio_text` | AIO 본문 조각 1개 — 문단·목록 항목, 중첩 목록까지 화면 순서(`text_order`·`path`·`depth`), 문장 안 링크는 `links` |
| | `aio_references` | AIO 블록 단위 인용 출처 1개(`title`·`url`·`source`·`origin_url`) |
| | `serp_summary` | 키워드 1개 — 블록 수·AIO 유무·본문/인용 수. `has_aio=false` 는 "그 스냅샷에 AIO 없음"(오류 아님) |
| `serp_cost` | `api_call_log` | 호출 1건(견적 번호·비용·상태) |

AIO 본문은 중첩 목록까지 화면 순서대로 읽는다(`scripts/serp_parse.py`).
