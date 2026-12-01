#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
demography.py — keyword_info 원본 demography → silver 성·연령 열 (05·rebuild_demography 공용)

원본 demography 한 건에는 두 종류의 키가 섞여 있다 (kr_trend_fashion_2026-07-22 bronze/raw 실측, 2026-09-30):
  - 비율(%, 성 합 100 · 연령 합 100):  m_gender_ratio · f_gender_ratio · a0_ratio … a50_ratio
      예) 로저 비비에 뮬  m_gender_ratio 4.38 · f_gender_ratio 95.61
  - 0/1 표시값(비율 아님):            m_m_gender_ratio · m_f_gender_ratio · m_a0 … m_a50 · m_avg_volume
      예) 로저 비비에 뮬  m_m_gender_ratio 0 · m_f_gender_ratio 1

silver 의 gender_*_ratio · age_*_ratio 는 비율(%) 열이다 — mi 파이프라인(local_engine.py)과 같은 키를 읽는다.
2026-09-30 이전 05 는 성별에 m_m_/m_f_ 표시값을 읽어 gender 열이 0/1 만 담겼다(연령은 맞게 읽었음).
원본 demography 가 비어 있으면 기존 05 와 같이 0.0 으로 둔다.
"""

GENDER_SRC = {"gender_m_ratio": "m_gender_ratio", "gender_f_ratio": "f_gender_ratio"}
AGE_SRC = {f"age_{a}_ratio": f"a{a}_ratio" for a in (0, 13, 20, 25, 30, 40, 50)}
SILVER_COLS = list(GENDER_SRC) + list(AGE_SRC)
# 비율 열에 들어가면 안 되는 0/1 표시값 키
FLAG_KEYS = ("m_m_gender_ratio", "m_f_gender_ratio", "m_a0", "m_a13", "m_a20", "m_a25", "m_a30", "m_a40", "m_a50")


def silver_demography(demo):
    """원본 demography dict → silver 성·연령 열 dict (비율 %)."""
    demo = demo if isinstance(demo, dict) else {}
    return {col: demo.get(src, 0.0) for col, src in {**GENDER_SRC, **AGE_SRC}.items()}


def _f(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def gender_scale_problem(rows):
    """성 비율 열이 0/1 표시값뿐이면 사유 문자열, 아니면 None.

    값이 있는 행(성 합 > 0)이 있는데 그 값이 전부 0 또는 1 이고 합이 1 이면 표시값을 읽은 것이다.
    비율(%)이면 성 합이 100 근처에 온다.
    """
    have = flags = 0
    for r in rows:
        m, f = _f(r.get("gender_m_ratio")), _f(r.get("gender_f_ratio"))
        if m is None or f is None or m + f <= 0:
            continue
        have += 1
        if m in (0.0, 1.0) and f in (0.0, 1.0):
            flags += 1
    if have and flags == have:
        return f"gender_*_ratio 가 0/1 표시값뿐이다 ({have:,}행) — m_m_/m_f_ 키가 아니라 m_gender_ratio·f_gender_ratio 를 읽어야 한다"
    return None
