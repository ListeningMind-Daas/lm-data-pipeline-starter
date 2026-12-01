"""/serp 응답 해석 — 블록 · AI 개요 본문 · AI 개요 인용 출처 (표준 라이브러리만 · 0크레딧).

AI 개요 본문·인용 출처를 응답에서 읽는다.

AI 개요 text_blocks 는 type 이 paragraph(자기 snippet) · list(list[] 안에 snippet, 다시 list[] 가 중첩될 수 있음)로 섞여 온다.
2026-10-25 실측 2건: list 1단계만 읽으면 5/13 · 8/14 를 놓쳤다 — 끝까지 내려가며 화면 순서대로 읽는다.
references[](title·url·source·origin_url, 때로 snippet)는 블록 단위 인용 출처다. 문장 안 링크 조각 snippet_links(text·url)는
출처 목록이 아니라 그 문장에 붙은 링크라서 본문 행의 links 로만 남긴다.
"""
from __future__ import annotations

ITEM_KEYS = ("items", "grid", "cards", "text_blocks", "list")


def blocks(response: dict, block_type: str | None = None) -> list[dict]:
    """응답의 SERP 블록(화면 순서 sequence) · block_type 을 주면 그 타입만."""
    data = [b for b in (response.get("data") or []) if isinstance(b, dict)]
    data.sort(key=lambda b: (b.get("sequence") is None, b.get("sequence") or 0))
    return [b for b in data if b.get("type") == block_type] if block_type else data


def item_count(block: dict) -> int | None:
    for k in ITEM_KEYS:
        v = block.get(k)
        if isinstance(v, list):
            return len(v)
    return None


def aio_text(response: dict) -> list[dict]:
    """AI 개요 본문 — 화면 순서대로 snippet 이 있는 노드마다 1행.

    path 는 text_blocks 안 위치(1 · 3.2 · 3.2.1), depth 는 중첩 깊이(0 = text_blocks 바로 아래),
    kind 는 노드의 type(paragraph · list …) 또는 목록 항목이면 list_item.
    """
    out: list[dict] = []

    def walk(node: dict, seq, path: str, depth: int) -> None:
        s = (node.get("snippet") or "").strip()
        if s:
            out.append({"block_sequence": seq, "text_order": len(out) + 1, "path": path, "depth": depth,
                        "kind": node.get("type") or ("list_item" if depth else "paragraph"), "snippet": s,
                        "links": node.get("snippet_links") or []})
        for j, child in enumerate(node.get("list") or [], 1):
            if isinstance(child, dict):
                walk(child, seq, f"{path}.{j}", depth + 1)

    for b in blocks(response, "ai_overview"):
        for i, tb in enumerate(b.get("text_blocks") or [], 1):
            if isinstance(tb, dict):
                walk(tb, b.get("sequence"), str(i), 0)
    return out


def ai_overview_snippets(response: dict) -> list[str]:
    """AI 개요 본문 스니펫만(화면 순서) — 빈 목록 = 그 스냅샷에 AI 개요 없음."""
    return [r["snippet"] for r in aio_text(response)]


def aio_references(response: dict) -> list[dict]:
    """AI 개요 블록 단위 인용 출처 — 블록 순서 · 출처 순서대로."""
    out: list[dict] = []
    for b in blocks(response, "ai_overview"):
        for k, ref in enumerate(b.get("references") or [], 1):
            if isinstance(ref, dict):
                out.append({"block_sequence": b.get("sequence"), "ref_order": k,
                            **{f: ref.get(f) for f in ("title", "url", "source", "origin_url", "snippet")}})
    return out


def ai_overview_references(response: dict) -> list[dict]:
    """AI 개요 인용 출처(원본 dict 그대로)."""
    return [ref for b in blocks(response, "ai_overview") for ref in (b.get("references") or [])]


def block_rows(response: dict) -> list[dict]:
    """SERP 블록 1개 = 1행. 대표 필드는 블록에 있을 때만 채우고, 블록 원문은 block 에 그대로 둔다."""
    return [{"sequence": b.get("sequence"), "type": b.get("type"), "position": b.get("position"),
             **{f: b.get(f) for f in ("title", "url", "site_name", "snippet", "origin_url")},
             "item_count": item_count(b), "block": b} for b in blocks(response)]


def summary(response: dict) -> dict:
    bs = blocks(response)
    types: dict[str, int] = {}
    for b in bs:
        types[b.get("type") or "unknown"] = types.get(b.get("type") or "unknown", 0) + 1
    return {"n_blocks": len(bs), "n_organic": types.get("organic_results", 0), "has_aio": "ai_overview" in types,
            "n_aio_text": len(aio_text(response)), "n_aio_references": len(aio_references(response)), "block_types": types}
