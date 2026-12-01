#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
rebuild_demography.py — 저장된 bronze/raw 에서 silver KEYWORDS_MASTER 의 gender_*_ratio 두 열만 다시 채운다 (0크레딧 · 보수 도구).

언제: 2026-09-30 이전 05 로 만든 silver — 성별 열에 원본의 0/1 표시값(m_m_gender_ratio·m_f_gender_ratio)이 들어갔다.
05 를 다시 돌리면 MASTER·FEATURES·MONTHLY 가 새로 써지고 07·06 을 다시 거쳐야 하며, 합본 silver(t6)는 05 로 만들 수 없다.
이 도구는 두 열만 바꾸고 다른 열·행 순서·행 수·BOM 유무·줄바꿈은 그대로 둔다.

규칙:
  - 원본 항목 선택은 05 와 같다 — 원천 run 의 bronze/raw keyword_info L3 파일을 파일명 순으로 읽어 키워드별 첫 항목.
  - 원천 run = 행의 source_run_id(합본 silver) · 없으면 CSV 가 들어 있는 run 폴더.
  - 같은 항목에서 온 값인지 확인한다: 원본 연령 비율이 silver age_*_ratio 와 모두 같아야 한다. 어긋나거나 원본에 없는 행이 있으면 쓰지 않고 멈춘다.
  - 값 변환은 05 와 같은 demography.py (원본 demography 가 비면 0.0).

사용:
    python3 rebuild_demography.py <silver/KEYWORDS_MASTER.csv> [...] [--projects-root <trend/projects>] [--dry-run]
이어서 gold 가 있는 run 은 08 을 다시 돌려 KEYWORD_SCORECARD 의 GENDER_*_WAVG 를 새 값으로 집계한다.
"""
import argparse, csv, os, sys
from pathlib import Path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import demography
import monthly

GENDER = list(demography.GENDER_SRC)


def first_items(raw_dir):
    """05 와 같은 선택 — keyword → 첫 원본 항목의 silver 성·연령 열."""
    out = {}
    for _, item in monthly.iter_l3_items(raw_dir):
        kw = item["keyword"].strip()
        if kw not in out:
            out[kw] = demography.silver_demography(item.get("demography"))
    return out


def same(a, b):
    try:
        return abs(float(a) - float(b)) < 1e-9
    except (TypeError, ValueError):
        return str(a) == str(b)


def rebuild(path, projects_root, dry_run=False):
    path = Path(path)
    home_run = path.parent.parent.name
    head = path.read_bytes()[:65536]
    enc = "utf-8-sig" if head.startswith(b"\xef\xbb\xbf") else "utf-8"   # 원본 BOM 유무 보존 (적재 해시 대사)
    eol = "\r\n" if b"\r\n" in head else "\n"
    with open(path, encoding="utf-8-sig", newline="") as f:
        rd = csv.DictReader(f)
        cols, rows = rd.fieldnames, list(rd)
    cache, missing, age_mismatch, changed = {}, [], [], 0
    for r in rows:
        run = (r.get("source_run_id") or "").strip() or home_run
        if run not in cache:
            raw = projects_root / run / "bronze" / "raw"
            if not raw.is_dir():
                sys.exit(f"✗ {path}: 원천 run bronze/raw 없음 — {raw}")
            cache[run] = first_items(raw)
        d = cache[run].get(r["keyword"].strip())
        if d is None:
            missing.append((run, r["keyword"]))
            continue
        bad = [c for c in demography.AGE_SRC if not same(r.get(c), d[c])]
        if bad:
            age_mismatch.append((run, r["keyword"], bad))
            continue
        new = {c: str(d[c]) for c in GENDER}
        if any(r[c] != new[c] for c in GENDER):
            changed += 1
        r.update(new)
    print(f"[{path.parent.parent.name}] 행 {len(rows):,} · 원천 run {sorted(cache)} · 성 열 변경 {changed:,} · "
          f"원본 없음 {len(missing)} · 연령 불일치 {len(age_mismatch)}")
    if missing or age_mismatch:
        for x in (missing + age_mismatch)[:10]:
            print("   ", x)
        sys.exit("✗ 원본과 짝이 맞지 않는 행이 있어 쓰지 않았다")
    problem = demography.gender_scale_problem(rows)
    if problem:
        sys.exit(f"✗ 다시 채운 뒤에도 {problem}")
    if dry_run:
        return changed
    tmp = path.with_suffix(".csv.tmp")
    with open(tmp, "w", encoding=enc, newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, lineterminator=eol)
        w.writeheader()
        w.writerows(rows)
    os.replace(tmp, path)
    return changed


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[1])
    ap.add_argument("csv", nargs="+")
    ap.add_argument("--projects-root", default=None, help="trend run 폴더 루트 (기본: CSV 두 단계 위)")
    ap.add_argument("--dry-run", action="store_true")
    a = ap.parse_args(argv)
    for p in a.csv:
        root = Path(a.projects_root) if a.projects_root else Path(p).resolve().parent.parent.parent
        rebuild(p, root, a.dry_run)


if __name__ == "__main__":
    main()
