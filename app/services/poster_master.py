"""封面大师 (Poster Master) — Clean-room 5-style Emby/Jellyfin Library Cover Generator.

支持 5 种高颜值封面风格：
- grid     : 经典 3x3 九宫格海报阵列 + 左侧主色调渐变文字栏
- grid_2   : 倾斜动感 3x3 立体投影海报墙 + 底部流光遮罩标题
- single   : 高斯模糊剧照背景 + 右侧单张立体圆角主海报 + 左侧大字标题
- single_1 : 双层叠卡主视觉（主卡 + 副卡微倾堆叠）+ 暗角柔光文字区
- single_2 : 旗舰三卡扇形景深排布 + HSV 自适应霓虹渐变 + 数量徽章/丝带角标

支持直接拉取 Emby / Jellyfin 媒体库条目海报，合成 1920x1080 高清封面并一键推送替换媒体库主图。
"""

from __future__ import annotations

import base64
import colorsys
import io
import json
import math
import os
import random
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

try:
    from PIL import Image, ImageDraw, ImageFilter, ImageFont, ImageOps
    PIL_AVAILABLE = True
except ImportError:  # pragma: no cover
    PIL_AVAILABLE = False


CANVAS_W = 1920
CANVAS_H = 1080

PRESET_GRADIENTS: Dict[str, Tuple[Tuple[int, int, int], Tuple[int, int, int]]] = {
    "ocean": ((14, 38, 76), (34, 98, 168)),
    "crimson": ((68, 14, 28), (156, 36, 58)),
    "emerald": ((12, 52, 44), (28, 118, 94)),
    "violet": ((38, 18, 72), (98, 48, 158)),
    "amber": ((64, 36, 12), (162, 96, 24)),
    "obsidian": ((18, 22, 32), (46, 56, 78)),
}

STYLE_NAMES = ("grid", "grid_2", "single", "single_1", "single_2")


def _find_font(preferred_path: str, size: int, is_bold: bool = True) -> "ImageFont.FreeTypeFont":
    candidates: List[str] = []
    if preferred_path and os.path.isfile(preferred_path):
        candidates.append(preferred_path)
    # Windows / Linux / Docker 常见中英文字体兜底
    candidates.extend([
        "/usr/share/fonts/truetype/noto/NotoSansCJK-Bold.ttc",
        "/usr/share/fonts/opentype/noto/NotoSansCJK-Bold.ttc",
        "/usr/share/fonts/truetype/wqy/wqy-microhei.ttc",
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
        "C:/Windows/Fonts/msyhbd.ttc",
        "C:/Windows/Fonts/msyh.ttc",
        "C:/Windows/Fonts/simhei.ttf",
        "C:/Windows/Fonts/arialbd.ttf",
    ])
    for fp in candidates:
        if os.path.isfile(fp):
            try:
                return ImageFont.truetype(fp, size=size)
            except Exception:
                continue
    return ImageFont.load_default()


def extract_dominant_color(img: "Image.Image", gradient_mode: str = "auto") -> Tuple[Tuple[int, int, int], Tuple[int, int, int]]:
    """从主视觉海报提取高质感暗调 HSV 渐变双色，避免过亮导致白色标题不可读。"""
    if gradient_mode in PRESET_GRADIENTS:
        return PRESET_GRADIENTS[gradient_mode]
    if gradient_mode == "random":
        return random.choice(list(PRESET_GRADIENTS.values()))

    small = img.convert("RGB").resize((36, 36), Image.Resampling.BILINEAR)
    pixels = list(small.getdata())
    best_hsv = (0.60, 0.55, 0.28)
    best_score = -1.0
    for r, g, b in pixels:
        h, s, v = colorsys.rgb_to_hsv(r / 255.0, g / 255.0, b / 255.0)
        # 偏好有一定饱和度且非纯黑纯白的色彩作为主题色
        score = s * 1.4 + (1.0 - abs(v - 0.55))
        if score > best_score:
            best_score = score
            best_hsv = (h, max(0.38, min(0.78, s)), 0.26)

    h, s, _ = best_hsv
    c1 = tuple(int(x * 255) for x in colorsys.hsv_to_rgb(h, s, 0.20))
    c2 = tuple(int(x * 255) for x in colorsys.hsv_to_rgb((h + 0.05) % 1.0, max(0.30, s * 0.85), 0.42))
    return (c1, c2)  # type: ignore[return-value]


def _make_rounded_card(
    poster: "Image.Image",
    size: Tuple[int, int],
    radius: int = 28,
    border_alpha: int = 65,
) -> "Image.Image":
    w, h = size
    fitted = ImageOps.fit(poster.convert("RGBA"), (w, h), method=Image.Resampling.LANCZOS)
    mask = Image.new("L", (w, h), 0)
    mdraw = ImageDraw.Draw(mask)
    mdraw.rounded_rectangle((0, 0, w - 1, h - 1), radius=radius, fill=255)

    card = Image.new("RGBA", (w, h), (0, 0, 0, 0))
    card.paste(fitted, (0, 0), mask)

    if border_alpha > 0:
        bdraw = ImageDraw.Draw(card)
        bdraw.rounded_rectangle(
            (1, 1, w - 2, h - 2),
            radius=radius,
            outline=(255, 255, 255, border_alpha),
            width=3,
        )
    return card


def _paste_with_shadow(
    canvas: "Image.Image",
    card: "Image.Image",
    center_xy: Tuple[int, int],
    angle: float = 0.0,
    shadow_blur: int = 28,
    shadow_offset: Tuple[int, int] = (14, 20),
) -> None:
    pad = shadow_blur * 2 + 30
    cw, ch = card.size
    shadow_layer = Image.new("RGBA", (cw + pad * 2, ch + pad * 2), (0, 0, 0, 0))
    alpha = card.split()[3]
    black_sil = Image.new("RGBA", (cw, ch), (0, 0, 0, 175))
    shadow_layer.paste(black_sil, (pad + shadow_offset[0], pad + shadow_offset[1]), alpha)
    shadow_layer = shadow_layer.filter(ImageFilter.GaussianBlur(shadow_blur))
    shadow_layer.paste(card, (pad, pad), card)

    if abs(angle) > 0.05:
        shadow_layer = shadow_layer.rotate(angle, resample=Image.Resampling.BICUBIC, expand=True)

    sw, sh = shadow_layer.size
    px = int(center_xy[0] - sw // 2)
    py = int(center_xy[1] - sh // 2)
    canvas.alpha_composite(shadow_layer, dest=(px, py))


def _render_gradient_backdrop(
    posters: List["Image.Image"],
    c1: Tuple[int, int, int],
    c2: Tuple[int, int, int],
    use_blurred_photo: bool = True,
) -> "Image.Image":
    base = Image.new("RGBA", (CANVAS_W, CANVAS_H), (*c1, 255))
    if use_blurred_photo and posters:
        bg = ImageOps.fit(posters[0].convert("RGB"), (CANVAS_W, CANVAS_H), method=Image.Resampling.BILINEAR)
        bg = bg.filter(ImageFilter.GaussianBlur(48)).convert("RGBA")
        base = Image.blend(base, bg, alpha=0.45)

    # 水平柔光主色遮罩（左深右透，保证左侧中英标题绝对清晰）
    overlay = Image.new("RGBA", (CANVAS_W, CANVAS_H), (0, 0, 0, 0))
    odraw = ImageDraw.Draw(overlay)
    for x in range(CANVAS_W):
        t = x / max(1, CANVAS_W - 1)
        r = int(c1[0] * (1 - t) + c2[0] * t)
        g = int(c1[1] * (1 - t) + c2[1] * t)
        b = int(c1[2] * (1 - t) + c2[2] * t)
        alpha = int(242 - 115 * (t ** 0.82))
        odraw.line([(x, 0), (x, CANVAS_H)], fill=(r, g, b, max(80, min(250, alpha))))
    base.alpha_composite(overlay)
    return base


def _draw_title_and_badge(
    canvas: "Image.Image",
    title_cn: str,
    title_en: str,
    item_count: Optional[int],
    font_cn_path: str = "",
    font_en_path: str = "",
    fontsize_cn: int = 156,
    fontsize_en: int = 52,
    show_badge: bool = True,
    badge_style: str = "badge",
    accent_rgb: Tuple[int, int, int] = (238, 184, 72),
) -> None:
    draw = ImageDraw.Draw(canvas)
    actual_cn_size = fontsize_cn
    f_cn = _find_font(font_cn_path, actual_cn_size)
    for sz in range(fontsize_cn, 68, -8):
        f_try = _find_font(font_cn_path, sz)
        tb = draw.textbbox((0, 0), title_cn, font=f_try)
        if (tb[2] - tb[0]) <= 760:
            f_cn = f_try
            actual_cn_size = sz
            break
    f_en = _find_font(font_en_path, fontsize_en)
    f_badge = _find_font(font_en_path, 40)

    left_x = 118
    cy = CANVAS_H // 2 - 70

    # 顶部装饰亮条
    draw.rounded_rectangle((left_x, cy - 48, left_x + 108, cy - 34), radius=7, fill=(*accent_rgb, 240))

    # 中文主标题（带柔和投影）
    draw.text((left_x + 4, cy + 6), title_cn, font=f_cn, fill=(0, 0, 0, 145))
    draw.text((left_x, cy), title_cn, font=f_cn, fill=(255, 255, 255, 252))

    # 英文副标题
    en_y = cy + actual_cn_size + 32
    spaced_en = (title_en or "MEDIA COLLECTION").upper()
    draw.text((left_x + 2, en_y + 3), spaced_en, font=f_en, fill=(0, 0, 0, 120))
    draw.text((left_x, en_y), spaced_en, font=f_en, fill=(226, 234, 248, 225))

    if not show_badge or item_count is None or item_count < 0:
        return

    count_text = f"{item_count:,} 部典藏"
    if badge_style == "ribbon":
        # 右上角金色丝带角标
        ribbon = Image.new("RGBA", (380, 92), (0, 0, 0, 0))
        rdraw = ImageDraw.Draw(ribbon)
        rdraw.rounded_rectangle((0, 0, 379, 91), radius=18, fill=(214, 158, 46, 235), outline=(255, 236, 179, 220), width=2)
        rdraw.text((34, 22), f"★ {item_count:,} ITEMS", font=f_badge, fill=(24, 20, 12, 255))
        canvas.alpha_composite(ribbon, dest=(left_x, en_y + fontsize_en + 44))
    else:
        # 现代磨砂胶囊徽章
        bbox = draw.textbbox((0, 0), count_text, font=f_badge)
        tw = bbox[2] - bbox[0]
        th = bbox[3] - bbox[1]
        bx, by = left_x, en_y + fontsize_en + 46
        bw, bh = tw + 68, max(68, th + 30)
        pill = Image.new("RGBA", (bw, bh), (0, 0, 0, 0))
        pdraw = ImageDraw.Draw(pill)
        pdraw.rounded_rectangle(
            (0, 0, bw - 1, bh - 1),
            radius=bh // 2,
            fill=(255, 255, 255, 38),
            outline=(255, 255, 255, 110),
            width=2,
        )
        pdraw.ellipse((20, bh // 2 - 8, 36, bh // 2 + 8), fill=(*accent_rgb, 255))
        pdraw.text((48, (bh - th) // 2 - 4), count_text, font=f_badge, fill=(255, 255, 255, 245))
        canvas.alpha_composite(pill, dest=(bx, by))


def render_library_cover(
    posters: List["Image.Image"],
    title_cn: str,
    title_en: str = "",
    style: str = "single_2",
    item_count: Optional[int] = None,
    gradient: str = "auto",
    show_badge: bool = True,
    badge_style: str = "badge",
    font_cn_path: str = "",
    font_en_path: str = "",
) -> bytes:
    """将一组海报图像渲染为 1920x1080 PNG 字节流。若无可用海报也自动生成纯排版封面。"""
    if not PIL_AVAILABLE:
        raise RuntimeError("当前环境未安装 Pillow，无法合成海报封面")

    style_norm = style if style in STYLE_NAMES else "single_2"
    usable_posters = [p.convert("RGBA") for p in posters if p is not None]
    if not usable_posters:
        placeholder = Image.new("RGBA", (600, 900), (42, 58, 92, 255))
        usable_posters = [placeholder]

    # 循环补齐至至少 9 张以便九宫格排布
    while len(usable_posters) < 9:
        usable_posters.append(usable_posters[len(usable_posters) % len(usable_posters)].copy())

    c1, c2 = extract_dominant_color(usable_posters[0], gradient_mode=gradient)
    canvas = _render_gradient_backdrop(usable_posters, c1, c2, use_blurred_photo=(style_norm != "grid"))

    if style_norm == "grid":
        # 右侧规整 3x3 圆角海报矩阵
        cw, ch, gap = 236, 336, 22
        start_x, start_y = 1060, 26
        idx = 0
        for row in range(3):
            for col in range(3):
                card = _make_rounded_card(usable_posters[idx % len(usable_posters)], (cw, ch), radius=20)
                cx = start_x + col * (cw + gap) + cw // 2
                cy = start_y + row * (ch + gap) + ch // 2
                _paste_with_shadow(canvas, card, (cx, cy), angle=0.0, shadow_blur=16, shadow_offset=(8, 12))
                idx += 1

    elif style_norm == "grid_2":
        # 倾斜 -13 度立体瀑布流九宫格
        wall = Image.new("RGBA", (1180, 1360), (0, 0, 0, 0))
        cw, ch, gap = 280, 400, 26
        idx = 0
        for row in range(3):
            y_shift = -45 if row % 2 == 1 else 15
            for col in range(3):
                card = _make_rounded_card(usable_posters[idx % len(usable_posters)], (cw, ch), radius=22)
                cx = 160 + col * (cw + gap) + cw // 2
                cy = 100 + row * (ch + gap) + ch // 2 + y_shift
                _paste_with_shadow(wall, card, (cx, cy), angle=0.0, shadow_blur=18, shadow_offset=(10, 14))
                idx += 1
        rotated_wall = wall.rotate(12.5, resample=Image.Resampling.BICUBIC, expand=True)
        canvas.alpha_composite(rotated_wall, dest=(870, -210))

    elif style_norm == "single":
        # 单张巨幅主视觉微倾卡片
        hero = _make_rounded_card(usable_posters[0], (540, 800), radius=34, border_alpha=90)
        _paste_with_shadow(canvas, hero, (1410, 540), angle=-4.5, shadow_blur=36, shadow_offset=(18, 26))

    elif style_norm == "single_1":
        # 双卡错落叠放
        back_card = _make_rounded_card(usable_posters[1], (470, 700), radius=30, border_alpha=60)
        front_card = _make_rounded_card(usable_posters[0], (520, 770), radius=34, border_alpha=95)
        _paste_with_shadow(canvas, back_card, (1545, 555), angle=8.5, shadow_blur=28)
        _paste_with_shadow(canvas, front_card, (1335, 535), angle=-4.0, shadow_blur=36)

    else:  # single_2 旗舰三卡扇形景深排布
        left_card = _make_rounded_card(usable_posters[2], (420, 625), radius=28, border_alpha=55)
        right_card = _make_rounded_card(usable_posters[1], (440, 655), radius=28, border_alpha=65)
        hero_card = _make_rounded_card(usable_posters[0], (510, 760), radius=34, border_alpha=105)
        _paste_with_shadow(canvas, left_card, (1175, 575), angle=-11.0, shadow_blur=26)
        _paste_with_shadow(canvas, right_card, (1625, 565), angle=10.5, shadow_blur=26)
        _paste_with_shadow(canvas, hero_card, (1400, 525), angle=-1.5, shadow_blur=38, shadow_offset=(16, 28))

    accent = (min(255, c2[0] + 95), min(255, c2[1] + 95), min(255, c2[2] + 95))
    _draw_title_and_badge(
        canvas,
        title_cn=title_cn,
        title_en=title_en,
        item_count=item_count,
        font_cn_path=font_cn_path,
        font_en_path=font_en_path,
        show_badge=show_badge,
        badge_style=badge_style,
        accent_rgb=accent,
    )

    out = io.BytesIO()
    canvas.convert("RGB").save(out, format="PNG", optimize=True)
    return out.getvalue()


def fetch_emby_libraries(emby_url: str, api_key: str, timeout: int = 15) -> List[Dict[str, Any]]:
    base = emby_url.rstrip("/")
    url = f"{base}/emby/Library/VirtualFolders"
    req = urllib.request.Request(
        url,
        headers={
            "Accept": "application/json",
            "User-Agent": "115-Media-Hub-Pro/1.0",
            "X-Emby-Token": str(api_key or "").strip(),
        },
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        data = json.loads(resp.read().decode("utf-8", "ignore"))
    libs: List[Dict[str, Any]] = []
    for it in data if isinstance(data, list) else []:
        libs.append({
            "id": str(it.get("ItemId") or it.get("Id") or ""),
            "name": str(it.get("Name") or ""),
            "collection_type": str(it.get("CollectionType") or "movies"),
            "locations": it.get("Locations") or [],
        })
    return [x for x in libs if x["id"]]


def generate_and_push_emby_library_cover(
    emby_url: str,
    api_key: str,
    library_id: str,
    title_cn: str,
    title_en: str = "",
    style: str = "single_2",
    mode: str = "latest",
    gradient: str = "auto",
    show_badge: bool = True,
    badge_style: str = "badge",
    push_to_emby: bool = True,
    timeout: int = 20,
) -> Dict[str, Any]:
    """从 Emby 指定媒体库拉取代表海报与真实库存总数，合成封面并可选推送回 Emby（全程使用 X-Emby-Token 头认证）。"""
    base = emby_url.rstrip("/")
    token = str(api_key or "").strip()
    auth_headers = {"Accept": "application/json", "X-Emby-Token": token}
    sort_by = "Random" if mode == "random" else "DateCreated,SortName"
    items_url = (
        f"{base}/emby/Items?ParentId={urllib.parse.quote(str(library_id), safe='')}"
        f"&Recursive=true&IncludeItemTypes=Movie,Series&SortBy={sort_by}&SortOrder=Descending"
        f"&ImageTypes=Primary&Limit=15"
    )
    req = urllib.request.Request(items_url, headers=auth_headers)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        payload = json.loads(resp.read().decode("utf-8", "ignore"))

    total_count = int(payload.get("TotalRecordCount") or 0)
    items = payload.get("Items") or []

    posters: List[Image.Image] = []
    for it in items:
        iid = it.get("Id")
        if not iid or not (it.get("ImageTags") or {}).get("Primary"):
            continue
        img_url = f"{base}/emby/Items/{urllib.parse.quote(str(iid), safe='')}/Images/Primary?maxHeight=900&quality=90"
        img_req = urllib.request.Request(img_url, headers={"X-Emby-Token": token})
        try:
            with urllib.request.urlopen(img_req, timeout=12) as ir:
                posters.append(Image.open(io.BytesIO(ir.read())).convert("RGBA"))
        except Exception:
            continue
        if len(posters) >= 9:
            break

    png_bytes = render_library_cover(
        posters=posters,
        title_cn=title_cn,
        title_en=title_en,
        style=style,
        item_count=total_count,
        gradient=gradient,
        show_badge=show_badge,
        badge_style=badge_style,
    )

    pushed = False
    if push_to_emby:
        b64_body = base64.b64encode(png_bytes)
        up_url = f"{base}/emby/Items/{urllib.parse.quote(str(library_id), safe='')}/Images/Primary"
        up_req = urllib.request.Request(
            up_url,
            data=b64_body,
            method="POST",
            headers={"Content-Type": "image/png", "X-Emby-Token": token},
        )
        with urllib.request.urlopen(up_req, timeout=timeout) as up_resp:
            pushed = up_resp.status in (200, 204)

    return {
        "ok": True,
        "library_id": str(library_id),
        "title_cn": title_cn,
        "title_en": title_en,
        "style": style,
        "total_count": total_count,
        "posters_used": len(posters),
        "pushed": pushed,
        "preview_data_url": "data:image/png;base64," + base64.b64encode(png_bytes).decode("ascii"),
    }
