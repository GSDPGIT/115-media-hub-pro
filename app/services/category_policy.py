"""二级智能分类策略引擎 (Multi-Condition Category Policy Engine — Compatible with category.yaml).

支持按顺序匹配规则，将识别后的电影 (`movie`)、剧集 (`tv`)、音乐 (`music`) 自动路由到多级分类目录：
- 支持多值逗号或匹配：`origin_country: 'HK,TW,MO'`
- 支持 `!` 排除语法：`origin_country: '!CN,!HK,!TW'`
- 支持年份区间与单年混写：`release_year: '2015-2024,2026'`
- 支持评分范围匹配：`vote_average: '7.5-10'`
- 支持漫威/厂牌关键词匹配：`keywords: 'marvel,漫威'`
- 末尾空条件规则作为当前大类的安全兜底（绝不将纯中文未匹配剧集误塞入外语电影库）。
"""

from __future__ import annotations

import re
from typing import Any, Dict, List, Optional, Sequence, Tuple


DEFAULT_CATEGORY_POLICY: Dict[str, List[Tuple[str, Dict[str, str]]]] = {
    "movie": [
        ("漫威电影", {"keywords": "marvel,marvel studios,漫威,复仇者联盟,蜘蛛侠,钢铁侠,美国队长,雷神,死侍,毒液,x战警,金刚狼,奇异博士,银河护卫队"}),
        ("港台华语电影", {"origin_country": "HK,TW,MO,!US,!GB,!FR"}),
        ("内地华语电影", {"origin_country": "CN"}),
        ("内地华语电影", {"original_language": "zh,cn,bo,za", "origin_country": "!HK,!TW,!MO"}),
        ("国外高分电影", {}),
    ],
    "tv": [
        ("华语剧集", {"origin_country": "CN,HK,TW,MO"}),
        ("华语剧集", {"original_language": "zh,cn,yue"}),
        ("国外高分剧集", {}),
    ],
    "music": [
        ("华语音乐", {"original_language": "zh,zho,chi,cmn,yue"}),
        ("外语音乐", {}),
    ],
}

_CJK_RE = re.compile(r"[\u4e00-\u9fff]")
_TV_EPISODE_MARKER_RE = re.compile(
    r"(?:^|[\s._\-\[\(【])(?:S\d{1,2}\s*E\d{1,3}|S\d{1,2}(?:[\s._\-\]\)]|$)|EP?\s*\d{1,3}|第\s*[0-9一二三四五六七八九十百]+\s*[集话期季]|全\s*\d+\s*集|Season\s*\d+)",
    re.I,
)


def detect_media_kind(title_or_filenames: Sequence[str]) -> str:
    """优先通过文件名特征区分 `tv` 与 `movie`，杜绝单集更新因文件数少于 3 被误判为电影。"""
    for txt in title_or_filenames:
        if _TV_EPISODE_MARKER_RE.search(str(txt or "")):
            return "tv"
    return "movie"


def _match_numeric_expr(expr: str, value: Optional[float]) -> bool:
    if value is None:
        return False
    tokens = [t.strip() for t in expr.split(",") if t.strip()]
    for tok in tokens:
        neg = tok.startswith("!")
        raw = tok[1:].strip() if neg else tok
        matched = False
        if "-" in raw:
            parts = raw.split("-", 1)
            try:
                lo, hi = float(parts[0]), float(parts[1])
                matched = lo <= float(value) <= hi
            except ValueError:
                matched = False
        else:
            try:
                matched = abs(float(value) - float(raw)) < 1e-6
            except ValueError:
                matched = False
        if neg and matched:
            return False
        if not neg and matched:
            return True
    return all(t.startswith("!") for t in tokens) if tokens else True


def _match_set_expr(expr: str, actual_values: Sequence[str], substring_mode: bool = False) -> bool:
    norm_actual = [str(v or "").strip().lower() for v in actual_values if str(v or "").strip()]
    tokens = [t.strip() for t in expr.split(",") if t.strip()]
    pos_tokens = [t.lower() for t in tokens if not t.startswith("!")]
    neg_tokens = [t[1:].strip().lower() for t in tokens if t.startswith("!") and t[1:].strip()]

    for nt in neg_tokens:
        if substring_mode:
            if any(nt in av for av in norm_actual):
                return False
        elif nt in norm_actual:
            return False

    if not pos_tokens:
        return True

    for pt in pos_tokens:
        if substring_mode:
            if any(pt in av for av in norm_actual):
                return True
        elif pt in norm_actual:
            return True
    return False


def match_category_rule(rule_conds: Dict[str, str], meta: Dict[str, Any]) -> bool:
    """判断单条分类规则的所有条件是否同时命中。"""
    if not rule_conds:
        return True

    for field, expr in rule_conds.items():
        expr_str = str(expr or "").strip()
        if not expr_str:
            continue

        if field in ("release_year", "year"):
            yr = meta.get("release_year") or meta.get("year")
            if not _match_numeric_expr(expr_str, float(yr) if yr else None):
                return False
        elif field == "vote_average":
            va = meta.get("vote_average")
            if not _match_numeric_expr(expr_str, float(va) if va is not None else None):
                return False
        elif field == "genre_ids":
            gids = [str(x) for x in (meta.get("genre_ids") or [])]
            if not _match_set_expr(expr_str, gids):
                return False
        elif field == "origin_country":
            countries = [str(x) for x in (meta.get("origin_country") or [])]
            if not _match_set_expr(expr_str, countries):
                return False
        elif field == "original_language":
            lang = str(meta.get("original_language") or "")
            if not _match_set_expr(expr_str, [lang] if lang else []):
                return False
        elif field == "keywords":
            blob = " ".join([
                str(meta.get("title") or ""),
                str(meta.get("original_title") or ""),
                " ".join(str(x) for x in (meta.get("studios") or [])),
                " ".join(str(x) for x in (meta.get("keywords") or [])),
            ])
            if not _match_set_expr(expr_str, [blob], substring_mode=True):
                return False
        else:
            val = meta.get(field)
            vals = [str(x) for x in val] if isinstance(val, list) else ([str(val)] if val is not None else [])
            if not _match_set_expr(expr_str, vals):
                return False

    return True


def classify_media_metadata(
    media_kind: str,
    meta: Dict[str, Any],
    policy: Optional[Dict[str, List[Tuple[str, Dict[str, str]]]]] = None,
) -> str:
    """按策略路由二级目录名；当 TMDB 未命中时结合中日韩字符特征智能兜底，杜绝纯中文标题落入外语库。"""
    active_policy = policy or DEFAULT_CATEGORY_POLICY
    kind = media_kind if media_kind in active_policy else "movie"
    rules = active_policy[kind]

    has_tmdb_region = bool(meta.get("origin_country") or meta.get("original_language"))
    if not has_tmdb_region:
        raw_title = str(meta.get("title") or meta.get("raw_name") or "")
        has_cjk = bool(_CJK_RE.search(raw_title))
        has_kana_hangul = bool(re.search(r"[\u3040-\u30ff\uac00-\ud7af]", raw_title))
        if has_cjk and not has_kana_hangul:
            return "华语剧集" if kind == "tv" else "内地华语电影"

    for category_name, conds in rules:
        if match_category_rule(conds, meta):
            return category_name
    return rules[-1][0] if rules else ("华语剧集" if kind == "tv" else "国外高分电影")


def parse_simple_category_yaml(yaml_text: str) -> Dict[str, List[Tuple[str, Dict[str, str]]]]:
    """无第三方 PyYAML 依赖的轻量 `category.yaml` 解析器，直接兼容 OneStrm 二级分类语法。"""
    result: Dict[str, List[Tuple[str, Dict[str, str]]]] = {}
    cur_top: Optional[str] = None
    cur_cat: Optional[str] = None

    for raw_line in str(yaml_text or "").splitlines():
        line = raw_line.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        indent = len(line) - len(line.lstrip(" "))
        stripped = line.strip()
        if indent == 0 and stripped.endswith(":"):
            cur_top = stripped[:-1].strip()
            result.setdefault(cur_top, [])
            cur_cat = None
        elif indent == 2 and cur_top and stripped.endswith(":"):
            cur_cat = stripped[:-1].strip().strip("'\"")
            if ".." in cur_cat or cur_cat.startswith("/"):
                raise ValueError(f"分类名包含非法路径字符: {cur_cat}")
            result[cur_top].append((cur_cat, {}))
        elif indent >= 4 and cur_top and cur_cat is not None and ":" in stripped:
            k, v = stripped.split(":", 1)
            val = v.strip().strip("'\"")
            result[cur_top][-1][1][k.strip()] = val
    return result
