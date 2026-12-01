#!/usr/bin/env python3
"""SERP·AI 개요(AIO) 수집 파이프라인 — 적재된 run 의 키워드로 /serp 를 부르고 bronze → silver 로 남긴다.

MI·트렌드 엔진과 분리된 파이프라인이다. 입력은 이미 적재된 run(MI 또는 트렌드)의 키워드 마스터뿐이다.

  plan    --source <run 폴더> --out <serp run 폴더> [--top N] [--aio-only] [--unit-cost N | --spec 파일]
          대상 고르기 → targets/serp_targets.csv · 견적 → targets/quote.json (0크레딧 · 명세 /openapi.json 은 무과금)
  collect --out <serp run 폴더> --approve <견적 번호> [--max-credits N]
          견적 번호가 맞을 때만 /serp 를 키워드당 1회(전체 블록) 부른다 → raw/ · bronze/serp_raw.csv · cost/api_call_log.csv
          이미 받은 키워드는 다시 부르지 않는다(이어 받기 · 두 번 과금하지 않는다)
  build   --out <serp run 폴더>     raw/ → silver 4표 (0크레딧)

왜 전체 블록인가: features=["ai_overview"] 로 좁혀도 키워드당 30크레딧이 그대로 나간다(2026-10-30 실측).
AIO 와 다른 블록을 따로 부르면 두 배를 낸다 — 한 번 받아 나눠 쓴다.
/serp 는 호출 시점이 아니라 저장된 스냅샷을 돌려준다(2026-10-30 호출에 10-10 수집본). 모든 표에 collected_at 을 남긴다.

키: LM_API_KEY → 00_Context/.lm-api-key · 주소: LM_API_BASE(또는 LM_BASE_URL) → 00_Context/.lm-api-base → 운영 기본값.
키 값은 출력·기록하지 않는다.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import serp_parse as sp  # noqa: E402

for _s in (sys.stdout, sys.stderr):
    if hasattr(_s, "reconfigure"):
        _s.reconfigure(encoding="utf-8", errors="replace")

SCHEMA = json.loads((HERE.parent / "schema.json").read_text(encoding="utf-8"))
COLUMNS = {t["name"]: [c for c, _ in t["columns"]] for t in SCHEMA["tables"]}
SOURCES = {t["name"]: t["source"] for t in SCHEMA["tables"]}
PROD_BASE = "https://listeningmind-data-api.ascentlab.io"
ENDPOINT = "/serp"
NUM, DEVICE = 20, "mobile"          # 명세 v1.0.15: device 는 mobile 고정 · num 은 10|20(과금 무관)

# 원본 run 의 키워드 마스터·피처 위치 — MI(tables/02_silver_master/) · 트렌드(silver/)
MASTER_PATHS = {"mi": ("tables/02_silver_master/keywords_master.csv", "tables/02_silver_master/keyword_features.csv"),
                "trend": ("silver/KEYWORDS_MASTER.csv", "silver/KEYWORDS_FEATURES.csv")}


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


# ── 설정 찾기 (값은 출력하지 않는다) ──────────────────────────────────────
def _walk_up(rel: str) -> str:
    for d in (Path.cwd(), *Path.cwd().parents, *HERE.parents):
        f = d / rel
        if f.is_file():
            v = f.read_text(encoding="utf-8").strip()
            if v:
                return v
    return ""


def api_key() -> str:
    k = os.environ.get("LM_API_KEY", "").strip() or _walk_up("00_Context/.lm-api-key")
    if not k:
        raise SystemExit("ListeningMind DaaS API 키가 없습니다 — LM_API_KEY 또는 00_Context/.lm-api-key")
    return k


def api_base() -> str:
    return (os.environ.get("LM_API_BASE", "").strip() or os.environ.get("LM_BASE_URL", "").strip()
            or _walk_up("00_Context/.lm-api-base") or PROD_BASE).rstrip("/")


# ── CSV ────────────────────────────────────────────────────────────────
def _cell(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return v


def write_table(out: Path, name: str, rows: list[dict]) -> Path:
    p = out / SOURCES[name]
    p.parent.mkdir(parents=True, exist_ok=True)
    with open(p, "w", encoding="utf-8", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLUMNS[name], extrasaction="raise")
        w.writeheader()
        w.writerows({c: _cell(r.get(c)) for c in COLUMNS[name]} for r in rows)
    return p


def read_table(out: Path, name: str) -> list[dict]:
    p = out / SOURCES[name]
    if not p.exists():
        return []
    csv.field_size_limit(1 << 30)      # payload 칸이 기본 한도(131,072자)를 넘을 수 있다
    with open(p, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def _read_csv(p: Path) -> list[dict]:
    with open(p, encoding="utf-8-sig", newline="") as f:
        return [{k.lower(): v for k, v in r.items()} for r in csv.DictReader(f)]


def _num(v) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


def _truthy(v) -> bool:
    return str(v or "").strip().lower() in ("true", "1", "t", "y", "yes")


# ── 대상 고르기 ──────────────────────────────────────────────────────────
def source_layout(src: Path) -> str:
    for kind, (master, _) in MASTER_PATHS.items():
        if (src / master).exists():
            return kind
    raise SystemExit(f"키워드 마스터를 찾지 못했습니다: {src} — MI({MASTER_PATHS['mi'][0]}) 또는 트렌드({MASTER_PATHS['trend'][0]})")


def select_targets(src: Path, top: int | None = None, aio_only: bool = False, include_variants: bool = False,
                   include_noise: bool = False, gl: str | None = None) -> tuple[list[dict], dict]:
    """키워드 마스터에서 대상을 고른다 — 검색량 내림차순. 돌려주는 두 번째 값은 거른 사유별 개수."""
    kind = source_layout(src)
    master_rel, feat_rel = MASTER_PATHS[kind]
    master = _read_csv(src / master_rel)
    aio = {}
    if aio_only:
        if not (src / feat_rel).exists():
            raise SystemExit(f"--aio-only 에는 keyword_info(all) 피처가 필요합니다: {feat_rel} 없음")
        aio = {r.get("keyword"): int(_num(r.get("f_ai_overview"))) for r in _read_csv(src / feat_rel)}
    dropped = {"variant": 0, "noise": 0, "no_aio": 0, "duplicate": 0, "other_gl": 0}
    rows, seen = [], set()
    for r in master:
        kw = (r.get("keyword") or "").strip()
        if not kw:
            continue
        if gl and r.get("gl") and r["gl"] != gl:
            dropped["other_gl"] += 1
            continue
        if not include_variants and _truthy(r.get("is_variant")):
            dropped["variant"] += 1
            continue
        if not include_noise and _truthy(r.get("is_noise")):
            dropped["noise"] += 1
            continue
        if aio_only and aio.get(kw, 0) < 1:
            dropped["no_aio"] += 1
            continue
        if kw in seen:
            dropped["duplicate"] += 1
            continue
        seen.add(kw)
        rows.append({"keyword": kw, "gl": r.get("gl") or gl, "volume_total": int(_num(r.get("volume_total"))),
                     "f_ai_overview": aio.get(kw) if aio_only else None})
    rows.sort(key=lambda x: (-x["volume_total"], x["keyword"]))
    if top:
        rows = rows[:top]
    sel = "+".join(x for x in (f"top{top}" if top else "all", "aio_only" if aio_only else "") if x)
    for i, x in enumerate(rows, 1):
        x.update(rank=i, selection=sel, source_pipeline=kind, source_run=src.name)
    return rows, dropped


# ── 견적 ────────────────────────────────────────────────────────────────
def unit_cost_from_spec(spec: dict) -> tuple[int, int]:
    """명세에서 /serp 단가(입력, 출력). 원본 OpenAPI 와 축약한 고정 사본 둘 다 읽는다."""
    p = (spec.get("paths") or {}).get(ENDPOINT) or {}
    if "costs" in p:                                                # 축약 고정 사본
        c = p["costs"].get("*") or next(iter(p["costs"].values()))
        return int(c["input_cost"]), int(c.get("output_cost") or 0)
    comps = (spec.get("components") or {}).get("schemas") or {}
    schema = (((p.get("post") or {}).get("responses") or {}).get("200") or {}).get("content", {}) \
        .get("application/json", {}).get("schema") or {}
    for _ in range(5):
        if "$ref" not in schema:
            break
        schema = comps.get(schema["$ref"].rsplit("/", 1)[-1]) or {}
    cd = (schema.get("properties") or {}).get("cost_detail") or {}
    for ref in cd.get("anyOf") or cd.get("oneOf") or [cd]:
        props = (comps.get((ref.get("$ref") or "").rsplit("/", 1)[-1]) or {}).get("properties") or {}
        if (props.get("input_cost") or {}).get("default") is not None:
            return int(props["input_cost"]["default"]), int((props.get("output_cost") or {}).get("default") or 0)
    raise SystemExit("명세에서 /serp 단가를 찾지 못했습니다 — --unit-cost 로 직접 준다")


def fetch_spec() -> dict:
    with urllib.request.urlopen(PROD_BASE + "/openapi.json", timeout=30) as r:     # 공개·무과금
        return json.loads(r.read().decode("utf-8"))


def quote_id(keywords: list[str], gl: str, unit: int) -> str:
    h = hashlib.sha256(json.dumps({"k": keywords, "gl": gl, "u": unit, "e": ENDPOINT, "n": NUM, "d": DEVICE},
                                  ensure_ascii=False).encode("utf-8"))
    return h.hexdigest()[:12]


def cmd_plan(a) -> int:
    src, out = Path(a.source).resolve(), Path(a.out).resolve()
    rows, dropped = select_targets(src, a.top, a.aio_only, a.include_variants, a.include_noise, a.gl)
    if not rows:
        raise SystemExit("고른 키워드가 0개입니다 — 조건을 확인한다(크레딧을 쓰지 않았다)")
    gls = {r["gl"] for r in rows}
    if len(gls) != 1 or None in gls:
        raise SystemExit(f"한 run 에는 시장 하나만 — 고른 키워드의 gl: {sorted(map(str, gls))} (--gl 로 고른다)")
    gl = gls.pop()
    if a.unit_cost is not None:
        unit, out_unit, src_label = int(a.unit_cost), 0, "manual(--unit-cost)"
    else:
        spec = json.loads(Path(a.spec).read_text(encoding="utf-8")) if a.spec else fetch_spec()
        unit, out_unit = unit_cost_from_spec(spec)
        src_label = f"openapi {(spec.get('info') or {}).get('version')} ({a.spec or PROD_BASE + '/openapi.json'})"
    kws = [r["keyword"] for r in rows]
    have = {r["keyword"] for r in read_table(out, "serp_raw")}
    todo = [k for k in kws if k not in have]
    q = {"quote_id": quote_id(kws, gl, unit), "created_at": now_iso(), "endpoint": ENDPOINT, "gl": gl, "num": NUM,
         "device": DEVICE, "features": None, "n_keywords": len(kws), "n_already_collected": len(kws) - len(todo),
         "unit_cost": unit, "output_unit_cost": out_unit, "unit_source": src_label,
         "estimate_total": unit * len(todo), "source_run": str(src), "source_pipeline": rows[0]["source_pipeline"],
         "selection": rows[0]["selection"], "dropped": dropped, "approved_at": None}
    write_table(out, "serp_targets", rows)
    (out / "targets").mkdir(parents=True, exist_ok=True)
    (out / "targets" / "quote.json").write_text(json.dumps(q, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    print(f"대상 {len(kws):,}개 ({q['selection']} · 원본 {q['source_pipeline']} run {src.name}) · 거름 {dropped}")
    print(f"견적 {q['estimate_total']:,}크레딧 = {unit}/키워드 × {len(todo):,}개(이미 받은 {q['n_already_collected']}개 제외)"
          f" · 단가 출처 {src_label}" + (f" · ⚠ 출력 단가 {out_unit} 는 견적에 넣지 않았다" if out_unit else ""))
    print(f"견적 번호 {q['quote_id']} — 승인 후: collect --out {out} --approve {q['quote_id']}")
    return 0


# ── 수집 ────────────────────────────────────────────────────────────────
def post(base: str, key: str, body: dict, retries: int = 2) -> dict:
    data = json.dumps(body).encode("utf-8")
    for i in range(retries + 1):
        try:
            req = urllib.request.Request(base + ENDPOINT, data=data, method="POST",
                                         headers={"Content-Type": "application/json", "LM-API-KEY": key})
            with urllib.request.urlopen(req, timeout=180) as r:
                return json.loads(r.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.code in (429, 500, 502, 503, 504) and i < retries:
                time.sleep(2 ** (i + 1))
                continue
            raise
        except urllib.error.URLError:
            if i < retries:
                time.sleep(2 ** (i + 1))
                continue
            raise
    raise RuntimeError("unreachable")


def raw_name(keyword: str) -> str:
    slug = "".join(ch if ch.isalnum() else "_" for ch in keyword.strip())[:60]
    return f"raw/{slug}__{hashlib.sha1(keyword.encode('utf-8')).hexdigest()[:8]}.json"


def bronze_row(keyword: str, gl: str, rel: str, text: str, resp: dict) -> dict:
    rd = resp.get("request_detail") or {}
    return {"keyword": keyword, "gl": gl, "device": rd.get("device") or DEVICE, "num": rd.get("num") or NUM,
            "request_at": resp.get("request_at"), "collected_at": resp.get("collected_at"), "api_version": resp.get("version"),
            "result": resp.get("result"), "total_cost": (resp.get("cost_detail") or {}).get("total_cost"),
            "source_file": rel, "source_file_hash": hashlib.sha256(text.encode("utf-8")).hexdigest(), "payload": text}


def cmd_collect(a, poster=None) -> int:
    out = Path(a.out).resolve()
    qp = out / "targets" / "quote.json"
    if not qp.exists():
        raise SystemExit("견적이 없습니다 — 먼저 plan (크레딧을 쓰지 않았다)")
    q = json.loads(qp.read_text(encoding="utf-8"))
    targets = read_table(out, "serp_targets")
    kws = [r["keyword"] for r in targets]
    if a.approve != q["quote_id"] or quote_id(kws, q["gl"], q["unit_cost"]) != q["quote_id"]:
        raise SystemExit(f"승인 번호가 견적과 다르거나 대상이 바뀌었습니다(견적 {q['quote_id']}) — plan 을 다시 하고 승인받는다. 크레딧을 쓰지 않았다")
    bronze = {r["keyword"]: r for r in read_table(out, "serp_raw")}
    todo = [k for k in kws if k not in bronze]
    cap = a.max_credits if a.max_credits is not None else q["estimate_total"]
    if q["unit_cost"] * len(todo) > cap:
        raise SystemExit(f"남은 {len(todo)}개 × {q['unit_cost']} = {q['unit_cost'] * len(todo):,} > 상한 {cap:,} — 멈춤(크레딧을 쓰지 않았다)")
    q["approved_at"] = q.get("approved_at") or now_iso()
    qp.write_text(json.dumps(q, ensure_ascii=False, indent=1) + "\n", encoding="utf-8")
    poster = poster or (lambda body, _b=api_base(), _k=api_key(): post(_b, _k, body))
    ledger = read_table(out, "api_call_log")
    spent = 0
    print(f"수집 {len(todo):,}개 (이미 {len(kws) - len(todo)}개) · 견적 {q['quote_id']} · 상한 {cap:,}크레딧")
    for i, kw in enumerate(todo, 1):
        body = {"keyword": kw, "gl": q["gl"], "num": q["num"], "device": q["device"]}
        rec = {"call_no": len(ledger) + 1, "quote_id": q["quote_id"], "endpoint": ENDPOINT, "keyword": kw, "gl": q["gl"],
               "request_at": now_iso()}
        try:
            resp = poster(body)
        except Exception as e:                       # 실패도 원장에 남긴다 — 과금 여부는 응답이 없으니 0 으로 둔다
            code = getattr(e, "code", None)
            ledger.append({**rec, "status": "error", "total_cost": 0, "error": f"{type(e).__name__} {code or ''} {str(e)[:160]}".strip()})
            write_table(out, "api_call_log", ledger)
            print(f"  ✗ {kw}: {type(e).__name__} {code or ''}")
            if code in (401, 402, 403):
                print("멈춤 — 키·크레딧·권한 문제(남은 키워드를 부르지 않았다)")
                return 2
            continue
        cd = resp.get("cost_detail") or {}
        text = json.dumps(resp, ensure_ascii=False)
        rel = raw_name(kw)
        (out / rel).parent.mkdir(parents=True, exist_ok=True)
        (out / rel).write_text(text, encoding="utf-8")
        bronze[kw] = bronze_row(kw, q["gl"], rel, text, resp)
        spent += int(cd.get("total_cost") or 0)
        ledger.append({**rec, "request_at": resp.get("request_at") or rec["request_at"], "collected_at": resp.get("collected_at"),
                       "status": "ok" if resp.get("result") == "OK" else f"result:{resp.get('result')}",
                       "input_cost": cd.get("input_total_cost", cd.get("input_cost")), "output_cost": cd.get("output_total_cost", cd.get("output_cost")),
                       "total_cost": cd.get("total_cost"), "used_credits_month": resp.get("used_credits")})
        write_table(out, "serp_raw", [bronze[k] for k in kws if k in bronze])      # 매 호출마다 저장 — 끊겨도 이어 받는다
        write_table(out, "api_call_log", ledger)
        if i % 10 == 0 or i == len(todo):
            print(f"  {i}/{len(todo)} · 이번 소진 {spent:,}")
    est = q["unit_cost"] * len(todo)
    print(f"이번 소진 {spent:,}크레딧(응답 cost_detail.total_cost 합) · 견적 {est:,}" + ("" if spent == est else " · ⚠ 견적과 다르다"))
    return 0


# ── silver ──────────────────────────────────────────────────────────────
def cmd_build(a) -> int:
    out = Path(a.out).resolve()
    bronze = read_table(out, "serp_raw")
    if not bronze:
        raise SystemExit("bronze 가 비었습니다 — 먼저 collect")
    t = {"serp_blocks": [], "aio_text": [], "aio_references": [], "serp_summary": []}
    for b in bronze:
        resp = json.loads(b["payload"])
        key = {"keyword": b["keyword"], "gl": b["gl"], "device": b["device"], "collected_at": b["collected_at"]}
        t["serp_blocks"] += [{**key, **r} for r in sp.block_rows(resp)]
        t["aio_text"] += [{**key, **r} for r in sp.aio_text(resp)]
        t["aio_references"] += [{**key, **r} for r in sp.aio_references(resp)]
        t["serp_summary"].append({**key, "request_at": b["request_at"], **sp.summary(resp)})
    for name, rows in t.items():
        write_table(out, name, rows)
    n = len(t["serp_summary"])
    aio = sum(1 for r in t["serp_summary"] if r["has_aio"])
    cs = sorted({r["collected_at"][:10] for r in t["serp_summary"] if r["collected_at"]})
    print(f"silver · 키워드 {n} · 블록 {len(t['serp_blocks']):,} · AIO 본문 {len(t['aio_text']):,}행 · 인용 {len(t['aio_references']):,}행")
    print(f"AIO 노출 {aio}/{n} (이 대상·이 스냅샷 기준) · 스냅샷 수집일 {cs[0] + '~' + cs[-1] if cs else '없음'}")
    return 0


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="serp_pipeline", description=__doc__.split("\n")[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("plan")
    p.add_argument("--source", required=True, help="적재된 run 폴더(MI 또는 트렌드)")
    p.add_argument("--out", required=True)
    p.add_argument("--top", type=int, help="검색량 상위 N개")
    p.add_argument("--aio-only", action="store_true", help="keyword_info(all) features.f_ai_overview=1 인 키워드만")
    p.add_argument("--include-variants", action="store_true", help="표기 변형 행도 부른다(기본: 대표 행만)")
    p.add_argument("--include-noise", action="store_true", help="노이즈 판정 행도 부른다")
    p.add_argument("--gl", choices=["kr", "us", "jp"])
    p.add_argument("--unit-cost", type=int, help="단가를 직접 준다(명세를 읽지 않음)")
    p.add_argument("--spec", help="OpenAPI 명세 파일(원본 또는 고정 사본) — 없으면 운영 /openapi.json")
    c = sub.add_parser("collect")
    c.add_argument("--out", required=True)
    c.add_argument("--approve", required=True, help="plan 이 낸 견적 번호")
    c.add_argument("--max-credits", type=int, help="이번 수집 상한(기본: 견적액)")
    b = sub.add_parser("build")
    b.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    return {"plan": cmd_plan, "collect": cmd_collect, "build": cmd_build}[a.cmd](a)


if __name__ == "__main__":
    sys.exit(main())
