# -*- coding: utf-8 -*-
"""
Бот «Сведения о поверке СИ в АРШИН» для MAX (Bot API MAX).
BUILD 2026-12-22-13

Переменные окружения (Bothhost -> Environment):
  MAX_TOKEN         - токен бота (обязателен)
  OWNER_ID          - user_id владельца
  CHANNEL_CHAT_ID   - chat_id канала
  CHANNEL_FORM_MID  - mid закреплённой формы (можно вручную)
  BOT_USERNAME      - username бота для диплинков
  CHANNEL_LINK      - ссылка на канал
  CLEANUP_MINUTES   - автоочистка сообщений бота (по умолчанию 15)
  SESSION_MINUTES   - время жизни сессии личного чата (по умолчанию 5)
  YEAR_BACK         - сколько лет назад искать без даты (по умолчанию 5)
  FGIS_TIMEOUT      - таймаут запроса к ФГИС, сек (по умолчанию 12)
"""
import asyncio
import json
import logging
import os
import re
import socket
import sys
import time
from datetime import date
from urllib.parse import quote

try:
    import aiohttp
except ImportError:
    aiohttp = None

API = "https://platform-api2.max.ru"
FGIS = "https://fgis.gost.ru/fundmetrology"
TOKEN = (os.environ.get("MAX_TOKEN") or os.environ.get("MAX_BOT_TOKEN") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")
CHANNEL_ENV = (os.environ.get("CHANNEL_CHAT_ID") or "").strip()
FORM_MID_ENV = (os.environ.get("CHANNEL_FORM_MID") or "").strip()
BOT_USERNAME = (os.environ.get("BOT_USERNAME") or "se15184085_bot").strip()
CHANNEL_LINK = (os.environ.get("CHANNEL_LINK") or "https://max.ru/channel_metrology_ru").strip()
CLEANUP_MIN = float((os.environ.get("CLEANUP_MINUTES") or "15").strip() or "15")
SESSION_MIN = float((os.environ.get("SESSION_MINUTES") or "5").strip() or "5")
YEAR_BACK = int((os.environ.get("YEAR_BACK") or "5").strip() or "5")
FGIS_TIMEOUT = float((os.environ.get("FGIS_TIMEOUT") or "12").strip() or "12")
RESULTS_LIMIT = 10
PAGE_ROWS = 20
FGIS_PAUSE = 0.6
BUILD = "2026-12-22-13"

DATA_DIR = os.environ.get("DATA_DIR") or os.path.dirname(os.path.abspath(__file__))
COUNTER_FILE = os.path.join(DATA_DIR, "counter.json")
CHANNEL_FILE = os.path.join(DATA_DIR, "channel.json")

log = logging.getLogger("bot")
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s INFO %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")

_last_fgis = [0.0]

# ---------------------------------------------------------------- утилиты


def api_url(path, **params):
    base = path if path.startswith("http") else f"{API}{path}"
    params = {k: v for k, v in params.items() if v not in (None, "")}
    qs = "&".join(f"{k}={quote(str(v), safe='')}" for k, v in params.items())
    return base + (f"?{qs}" if qs else "")


def log_json(obj, limit=2000):
    try:
        s = json.dumps(obj, ensure_ascii=False)
    except Exception:
        s = str(obj)
    return s if len(s) <= limit else s[:limit] + "…"


async def req(session, method, url, params=None, json_body=None, timeout_s=None,
              bearer=False, _no_ssl=False):
    """Один запрос. Авторизация MAX — голый токен, при 401 — фолбэк Bearer."""
    if timeout_s is None:
        timeout_s = 30
    full = url if url.startswith("http") else api_url(url, **(params or {}))
    kw = {"timeout": aiohttp.ClientTimeout(total=timeout_s)}
    if json_body is not None:
        kw["json"] = json_body
    headers = {}
    if "fgis.gost.ru" in full:
        headers["User-Agent"] = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                 "AppleWebKit/537.36")
        headers["Accept"] = "application/json"
    else:
        headers["Authorization"] = ("Bearer " + TOKEN) if bearer else TOKEN
    kw["headers"] = headers
    if _no_ssl:
        kw["ssl"] = False
    try:
        async with session.request(method, full, **kw) as resp:
            txt = await resp.text()
            try:
                data = json.loads(txt) if txt else {}
            except Exception:
                data = txt
            if resp.status == 401 and not bearer and "fgis.gost.ru" not in full:
                log.warning("[MAX] 401 на голый токен — повтор с Bearer")
                return await req(session, method, full, params, json_body,
                                 timeout_s, bearer=True, _no_ssl=_no_ssl)
            return resp.status, data
    except Exception as e:
        if not _no_ssl and ("SSL" in type(e).__name__
                            or "certificate" in str(e).lower()):
            log.error(f"[NET] SSL: {type(e).__name__}: {e} — повтор без проверки")
            return await req(session, method, full, params, json_body,
                             timeout_s, bearer, _no_ssl=True)
        log.error(f"[NET] {method} {full} -> {type(e).__name__}: {e}")
        return 0, {}


def extract_mid(resp):
    try:
        r = resp if isinstance(resp, dict) else json.loads(resp)
    except Exception:
        return ""
    if not isinstance(r, dict):
        return ""
    m = r.get("message")
    if not isinstance(m, dict):
        if isinstance(m, str):
            try:
                m = json.loads(m)
            except Exception:
                m = {}
        if not isinstance(m, dict):
            m = {}
    if not m and r.get("mid"):
        m = r
    body = m.get("body") if isinstance(m.get("body"), dict) else {}
    return str(body.get("mid") or m.get("mid") or "")


def kbd(buttons_rows):
    return [{"type": "inline_keyboard", "payload": {"buttons": buttons_rows}}]


def cb_btn(payload, text):
    return {"type": "callback", "payload": payload, "text": text}


def link_btn(url, text):
    return {"type": "link", "url": url, "text": text}

# ---------------------------------------------------------------- даты и свидетельства


MONTHS_ORDERED = [
    ("январ", 1), ("феврал", 2), ("март", 3), ("апрел", 4), ("мае", 5),
    ("мая", 5), ("ма ", 5), ("ма,", 5), ("июн", 6), ("июл", 7), ("август", 8),
    ("сентябр", 9), ("октябр", 10), ("ноябр", 11), ("декабр", 12),
]

CERT_RE = re.compile(
    r"\b[сcC]\s*-\s*([А-ЯЁA-Z]{1,5})\s*[/\\]\s*(\d{1,2})\s*[.\-]\s*(\d{1,2})\s*[.\-]\s*(\d{4})"
    r"\s*[/\\]\s*(\d{4,12})\b", re.I)


def parse_cert(text):
    """Ищет номер свидетельства формата С-ВШМ/22-09-2026/564099145."""
    t = text or ""
    m = CERT_RE.search(t)
    if not m:
        return None
    ltr, dd, mm, yy, num = (m.group(1).upper(), int(m.group(2)), int(m.group(3)),
                            int(m.group(4)), m.group(5))
    try:
        date(yy, mm, dd)
    except ValueError:
        pass
    return {
        "docnum": f"С-{ltr}/{dd:02d}-{mm:02d}-{yy}/{num}",
        "letters": ltr, "day": dd, "month": mm, "year": yy, "tail": num,
    }


def parse_date_token(tok):
    t0 = (tok or "").strip().strip("«»\"'").lower()
    m = re.fullmatch(r"(\d{1,2})\.(\d{1,2})\.(\d{4})", t0)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            date(y, mo, d)
            return (f"{y:04d}-{mo:02d}-{d:02d}", f"{y:04d}-{mo:02d}-{d:02d}", t0)
        except ValueError:
            pass
    m = re.fullmatch(r"(\d{1,2})\.(\d{4})", t0)
    if m:
        mo, y = int(m.group(1)), int(m.group(2))
        if 1 <= mo <= 12:
            last = 31 if mo in (1, 3, 5, 7, 8, 10, 12) else (30 if mo != 2 else 28)
            return (f"{y:04d}-{mo:02d}-01", f"{y:04d}-{mo:02d}-{last:02d}", t0)
    m = re.fullmatch(r"(\d{4})(?:\s*(?:г|г\.|год|года))?", t0)
    if m:
        y = int(m.group(1))
        if 1900 <= y <= 2100:
            return (f"{y}-01-01", f"{y}-12-31", f"{y} год (весь)")
    for key, num in MONTHS_ORDERED:
        if t0.startswith(key):
            my = re.search(r"(\d{4})", t0)
            if my:
                y = int(my.group(1))
                last = 31 if num in (1, 3, 5, 7, 8, 10, 12) else (30 if num != 2 else 28)
                return (f"{y:04d}-{num:02d}-01", f"{y:04d}-{num:02d}-{last:02d}", t0)
    return None

# ---------------------------------------------------------------- парсинг запроса

ORG_WORDS = {
    "ооо", "оао", "зао", "пао", "ао", "фбу", "фгуп", "гуп", "фгбу", "фгбун",
    "ип", "нпп", "цсм", "нии", "фнц", "фгу", "муп", "гбу", "центр",
    "лаборатория", "метрологи", "метрология", "филиал", "институт",
}
LABEL_PATS = [
    ("num",     r"зав(?:одской)?\s*№"),
    ("type_",   r"(?:тип|модель)"),
    ("name",    r"(?:наименование|название)"),
    ("org",     r"(?:поверитель|производитель|изготовитель)"),
    ("mit_num", r"(?:госреестр|реестр)"),
    ("date",    r"дата"),
]


def is_org(t):
    tl = (t or "").lower()
    if "«" in t or '"' in t:
        return True
    for w in re.findall(r"[a-zа-яё]+", tl):
        if w in ORG_WORDS:
            return True
    return False


def looks_type(t):
    if not t:
        return False
    has_d = any(ch.isdigit() for ch in t)
    has_l = any(ch.isalpha() for ch in t)
    if has_d and has_l:
        return True
    if t.isupper() and has_l and 2 <= len(t) <= 30:
        return True
    return False


def type_variants(t):
    """Варианты написания типа: Ввс-150 -> [Ввс-150, ВВС-150, ВВС150, ВВС, ...]."""
    t0 = re.sub(r"\s+", " ", (t or "").strip())
    if not t0:
        return []
    up = t0.upper()
    flat = re.sub(r"[\s\-]+", "", up)
    out = []
    for v in (t0, up, flat):
        if v and v not in out:
            out.append(v)
    m = re.match(r"^([А-ЯЁA-Z]+)[\s\-]?(\d.*)$", up)
    if m:
        ltr, dig = m.group(1), m.group(2)
        for c in (ltr + "-" + dig, ltr + " " + dig, ltr + dig):
            if c not in out:
                out.append(c)
        if ltr not in out:
            out.append(ltr)
    m2 = re.match(r"^([А-ЯЁA-Z]{2,10})(\d.*)$", flat)
    if m2 and m2.group(1) not in out:
        out.append(m2.group(1))
    return out


def parse_query(text, mode):
    f = {"num": "", "type_": "", "name": "", "org": "", "mit_num": "", "date": None}
    labeled = set()
    txt = text or ""
    for key, pat in LABEL_PATS:
        m = re.search(rf"(?:^|[,;\n])\s*(?:{pat})\s*[:=]\s*([^,;\n]+)", txt, re.I)
        if m:
            val = m.group(1).strip().strip("«»\"'")
            if key == "date":
                dr = parse_date_token(val)
                if dr:
                    f["date"] = dr
                    labeled.add("date")
            elif not f.get(key):
                f[key] = val
                labeled.add(key)
            txt = txt.replace(m.group(0), " ")
    for tok in re.split(r"[,;\n]+", txt):
        tok = tok.strip().strip("«»\"'").strip()
        if not tok:
            continue
        if "дата" in tok.lower():
            tok2 = re.sub(r"^.*дата\s*[:\-]?\s*", "", tok, flags=re.I)
            dr = parse_date_token(tok2)
            if dr:
                if not f["date"]:
                    f["date"] = dr
                continue
        if tok.lower() in ("пусто", "-"):
            continue
        dr = parse_date_token(tok)
        if dr:
            if not f["date"]:
                f["date"] = dr
            continue
        if is_org(tok):
            if not f["org"]:
                f["org"] = tok
            continue
        if re.fullmatch(r"[0-9\-/]{1,25}", tok):
            if not f["num"]:
                f["num"] = tok
            continue
        if looks_type(tok):
            if not f["type_"]:
                f["type_"] = tok
            continue
        if not f["name"]:
            f["name"] = tok
        elif not f["org"]:
            f["org"] = tok
    if f["type_"] and "type_" not in labeled and not looks_type(f["type_"]):
        if not f["name"]:
            f["name"], f["type_"] = f["type_"], ""
    if f["name"] and "name" not in labeled and looks_type(f["name"]) and not f["type_"]:
        f["type_"], f["name"] = f["name"], ""
    if f["num"] and "num" not in labeled and not re.fullmatch(r"[0-9\-/]{1,25}", f["num"]):
        v, f["num"] = f["num"], ""
        if is_org(v) and not f["org"]:
            f["org"] = v
        elif looks_type(v) and not f["type_"]:
            f["type_"] = v
        elif not f["name"]:
            f["name"] = v
    if f["name"] and "name" not in labeled:
        if is_org(f["name"]) and not f["org"]:
            f["org"], f["name"] = f["name"], ""
        elif re.fullmatch(r"[0-9\-/]{1,25}", f["name"]) and not f["num"]:
            f["num"], f["name"] = f["name"], ""
    if f["num"] and "num" not in labeled and "date" not in labeled and not f["date"]:
        dr = parse_date_token(f["num"])
        if dr:
            f["date"], f["num"] = dr, ""
    return f


def recognized_line(f, mode):
    parts = []
    if f["num"]:
        parts.append(("зав№: " if mode == "vri" else "№ Госреестра: ") + f["num"])
    if f["type_"]:
        parts.append("тип: " + f["type_"])
    if f["name"]:
        parts.append("наименование: " + f["name"])
    if f["org"]:
        parts.append(("поверитель: " if mode == "vri" else "производитель: ") + f["org"])
    if f["date"]:
        parts.append("дата: " + f["date"][2])
    elif mode == "vri" and not f["num"]:
        parts.append(f"дата: не указана — проверяю за последние {YEAR_BACK} лет")
    return "Распознано: " + ("; ".join(parts) if parts else "пусто") + \
        "\nНажмите «✅ Найти» для запуска поиска."

# ---------------------------------------------------------------- фильтры


def word_match(hay, needle):
    hay = (hay or "").lower()
    words = [w for w in re.findall(r"[a-zа-яё0-9]+", needle.lower()) if len(w) >= 4]
    return all(w in hay for w in words) if words else True


def type_match(item, variants):
    hay = " ".join(str(item.get(k, "") or "") for k in
                   ("mit_notation", "mit_title", "mi_modification",
                    "notation", "title", "modification")).lower()
    flat = re.sub(r"[\s\-]+", "", hay)
    for v in variants:
        vv = v.lower().strip()
        if vv in hay or re.sub(r"[\s\-]+", "", vv) in flat:
            return True
    return False


def local_filter(items, f, mode):
    kept = []
    for it in items:
        if f["num"] and mode == "vri":
            if str(it.get("mi_number", "")).strip() != f["num"].strip():
                continue
        if f["num"] and mode == "mit":
            if str(it.get("number", "")).strip() != f["num"].strip():
                continue
        if f["org"] and not word_match(it.get("org_title")
                                       or it.get("manufacturers") or "", f["org"]):
            continue
        if f["type_"] and not type_match(it, type_variants(f["type_"])):
            continue
        if f["name"] and not word_match(it.get("mit_title") or it.get("title") or "",
                                        f["name"]):
            continue
        kept.append(it)
    return kept


def rank_by_type(items, f):
    """Поднимает вверх карточки, у которых тип и модификация ближе к запросу."""
    if not f["type_"]:
        return items
    tv = [v.lower() for v in type_variants(f["type_"])]
    flat_q = [re.sub(r"[\s\-]+", "", v) for v in tv]

    def score(it):
        hay = " ".join(str(it.get(k, "") or "") for k in
                       ("mit_notation", "mi_modification", "mit_title",
                        "notation", "title")).lower()
        flat = re.sub(r"[\s\-]+", "", hay)
        s = 0
        for v in tv:
            if v in hay:
                s += 2
        for v in flat_q:
            if v and v in flat:
                s += 2
        return -s
    return sorted(items, key=score)

# ---------------------------------------------------------------- каскады запросов


def vri_steps(f, dr):
    """Шаги поиска поверок для одного диапазона дат.
    Порядок: точный зав. № без типа (самый быстрый) -> тип+дата -> search."""
    base = {"verification_date_start": dr[0], "verification_date_end": dr[1]}
    if f["num"]:
        base["mi_number"] = f["num"]
    steps = []
    if f["num"]:
        steps.append(dict(base))                       # точный номер: один запрос
        if f["type_"]:
            for tv in type_variants(f["type_"]):
                p = dict(base)
                p["mit_notation"] = tv
                steps.append(p)
        steps.append({"search": f["num"],
                      "verification_date_start": dr[0],
                      "verification_date_end": dr[1]})
    elif f["type_"]:
        for tv in type_variants(f["type_"]):
            p = dict(base)
            p["mit_notation"] = tv
            steps.append(p)
    if f["type_"] and not f["num"]:
        steps.append({"search": f["type_"],
                      "verification_date_start": dr[0],
                      "verification_date_end": dr[1]})
    if f["name"] and not f["num"] and not f["type_"]:
        steps.append({"search": f["name"],
                      "verification_date_start": dr[0],
                      "verification_date_end": dr[1]})
    out, seen = [], set()
    for p in steps:
        p["rows"] = PAGE_ROWS
        key = json.dumps(p, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out


def mit_steps(f):
    qs = [q for q in (f["mit_num"], f["type_"], f["name"], f["num"]) if q]
    out, seen = [], set()
    for q in qs:
        for v in (type_variants(q) or [q]):
            p = {"rows": PAGE_ROWS, "search": v}
            key = json.dumps(p, sort_keys=True)
            if key not in seen:
                seen.add(key)
                out.append(p)
    return out or [{"rows": PAGE_ROWS}]


def cert_steps(cert):
    full = cert["docnum"]
    partial = f"С-{cert['letters']}/{cert['day']:02d}-{cert['month']:02d}-{cert['year']}"
    dr = (f"{cert['year']:04d}-{cert['month']:02d}-{cert['day']:02d}",) * 2
    steps = [
        {"rows": PAGE_ROWS, "search": full},
        {"rows": PAGE_ROWS, "search": partial},
        {"rows": PAGE_ROWS, "search": cert["tail"]},
        {"rows": PAGE_ROWS,
         "verification_date_start": dr[0], "verification_date_end": dr[1],
         "search": full},
    ]
    out, seen = [], set()
    for p in steps:
        key = json.dumps(p, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out

# ---------------------------------------------------------------- запросы к ФГИС


async def fgis_get(session, path, params, timeout_s=None):
    wait = FGIS_PAUSE - (time.monotonic() - _last_fgis[0])
    if wait > 0:
        await asyncio.sleep(wait)
    _last_fgis[0] = time.monotonic()
    t0 = time.monotonic()
    status, data = await req(session, "GET", f"{FGIS}{path}", params=params,
                             timeout_s=timeout_s or FGIS_TIMEOUT)
    if status == 0:
        status, data = await req(session, "GET", f"{FGIS}{path}", params=params,
                                 timeout_s=8)
        if status:
            log.info(f"[ARSHIN] повтор удался: status={status}")
    if status in (502, 503, 504):
        await asyncio.sleep(2)
        status, data = await req(session, "GET", f"{FGIS}{path}", params=params,
                                 timeout_s=timeout_s or FGIS_TIMEOUT)
    dur = int((time.monotonic() - t0) * 1000)
    log.info(f"[ARSHIN] GET {path} {log_json(params)} -> status={status} ({dur} мс)")
    if status == 200:
        r = (data.get("result") or {}) if isinstance(data, dict) else {}
        log.info(f"[ARSHIN] count={r.get('count')}")
        return int(r.get("count") or 0), (r.get("items") or [])
    return -1, []


async def run_batch(session, path, steps, limit=4):
    """Параллельный прогон шагов; возвращает (count, items, params) первого непустого."""
    sem = asyncio.Semaphore(limit)

    async def one(p):
        async with sem:
            return await fgis_get(session, path, p)

    results = await asyncio.gather(*(one(p) for p in steps))
    for p, (count, items) in zip(steps, results):
        if count > 0:
            return count, items, p
    return 0, [], None

# ---------------------------------------------------------------- форматирование


def fmt_vri_card(i):
    valid = i.get("applicability")
    lines = [
        f"• 🔬 Тип: {i.get('mit_notation') or '—'} ({i.get('mit_number') or '—'})",
        f"  📄 {i.get('mit_title') or '—'}",
        f"  🏭 Зав. № {i.get('mi_number') or '—'} | модиф.: {i.get('mi_modification') or '—'}",
        f"  🏢 Поверитель: {i.get('org_title') or '—'}",
        f"  📅 Поверка: {i.get('verification_date') or '—'}"
        + (f" → действителен до {i.get('valid_date')}" if i.get("valid_date") else ""),
        "  ✅ Действительна" if valid else "  ⚠️ Недействительна",
    ]
    vid = i.get("vri_id")
    if vid:
        lines.append(f"  🔗 [Запись о поверке]({FGIS}/cm/results/{vid})")
    return "\n".join(lines)


def fmt_mit_card(i):
    lines = [
        f"• 📦 № Госреестра: {i.get('number') or '—'}",
        f"  📄 {i.get('title') or '—'}",
        f"  🏷 Обозначение: {i.get('notation') or '—'}",
        f"  🏭 Производитель: {i.get('manufacturers') or '—'}",
        f"  ⏳ Действует до: {i.get('valid_to') or '—'}",
    ]
    uuid = i.get("mit_uuid")
    if uuid:
        lines.append(f"  🔗 [Карточка типа]({FGIS}/registry/4?search={quote(i.get('notation') or '')})")
    return "\n".join(lines)


def build_results_text(raw_count, shown, mode, extra=""):
    head = []
    if raw_count > shown:
        head.append(f"🔎 Найдено записей: {raw_count}. Показаны первые {shown}. "
                    f"Уточните данные (тип, дату, поверителя), чтобы сузить поиск.")
    elif raw_count > 0:
        head.append(f"🔎 Найдено записей: {raw_count}.")
    if head:
        return "\n\n".join(head) + (("\n\n" + extra) if extra else "")
    return "Ничего не найдено." + ((" " + extra) if extra else "")

# ---------------------------------------------------------------- счётчик и форма канала


def load_counter():
    try:
        with open(COUNTER_FILE, "r", encoding="utf-8") as fh:
            return int(json.load(fh).get("count", 0))
    except Exception:
        return None


def save_counter():
    try:
        with open(COUNTER_FILE, "w", encoding="utf-8") as fh:
            json.dump({"count": counter["count"]}, fh)
    except Exception as e:
        log.error(f"[COUNTER] не сохранил: {e}")


def channel_form_text():
    return ("🔬 Бот «Сведения о поверке СИ в АРШИН»\n\n"
            "Проверка поверки средства измерений и поиск типа СИ в Госреестре.\n"
            "Нажмите кнопку — бот откроет личный чат с формой поиска.\n\n"
            f"📊 Обращений к боту: {counter['count']}")


def channel_kbd():
    return kbd([[
        link_btn(f"https://max.ru/{BOT_USERNAME}?start=vri", "Проверить поверку"),
        link_btn(f"https://max.ru/{BOT_USERNAME}?start=mit", "Госреестр СИ"),
    ]])


def save_channel():
    try:
        with open(CHANNEL_FILE, "w", encoding="utf-8") as fh:
            json.dump(channel, fh)
    except Exception as e:
        log.error(f"[CHANNEL] не сохранил состояние: {e}")


def load_channel():
    try:
        with open(CHANNEL_FILE, "r", encoding="utf-8") as fh:
            d = json.load(fh)
            channel["chat_id"] = d.get("chat_id")
            channel["form_mid"] = d.get("form_mid")
    except Exception:
        pass


async def publish_channel_form(session, chat_id):
    """Публикует форму в канал. Два варианта вызова: chat_id в query и в теле."""
    log.info(f"[CHANNEL] публикация формы в канал: chat_id={chat_id}")
    body = {"text": channel_form_text(), "attachments": channel_kbd()}
    status, data = await req(session, "POST", "/messages",
                             params={"chat_id": chat_id}, json_body=body)
    mid = extract_mid(data) if status == 200 else ""
    if not mid:
        log.info("[CHANNEL] вариант с chat_id в query не прошёл, пробую chat_id в теле")
        body2 = dict(body)
        body2["chat_id"] = chat_id
        status, data = await req(session, "POST", "/messages", json_body=body2)
        mid = extract_mid(data) if status == 200 else ""
    if not mid:
        log.error(f"[CHANNEL] публикация не удалась: status={status} "
                  f"resp={log_json(data, 400)}")
        log.error("[CHANNEL] частые причины: бот не админ канала без права "
                  "«Публикация сообщений», либо неверный CHANNEL_CHAT_ID")
        return
    channel["chat_id"], channel["form_mid"] = chat_id, mid
    save_channel()
    log.info(f"[CHANNEL] форма опубликована: mid={mid}, счётчик {counter['count']}")
    status, data = await req(session, "PUT", f"/chats/{chat_id}/pin",
                             params={"message_id": mid})
    log.info(f"[CHANNEL] закрепление: status={status}"
             + ("" if status == 200 else " — закрепите пост вручную "
               "(удержание → Закрепить)"))


async def update_channel_form(session):
    cid, mid = channel.get("chat_id"), channel.get("form_mid") or FORM_MID_ENV
    if not cid or not mid:
        if not update_channel_form._warned:
            update_channel_form._warned = True
            log.warning(f"[CHANNEL] счётчик не обновляется: chat_id={cid}, "
                        f"form_mid={mid}. Форма будет опубликована при первой возможности.")
        return
    try:
        status, data = await req(session, "PUT", "/messages",
                                 params={"chat_id": cid, "message_id": mid},
                                 json_body={"text": channel_form_text(),
                                            "attachments": channel_kbd()})
        if status == 200:
            log.info(f"[CHANNEL] форма обновлена: счётчик {counter['count']}")
        else:
            log.error(f"[CHANNEL] редактирование не прошло: status={status} "
                      f"resp={log_json(data, 300)} "
                      f"(нужно право «Редактирование сообщений»)")
    except Exception as e:
        log.error(f"[CHANNEL] ошибка обновления формы: {e}")


update_channel_form._warned = False


async def restore_from_channel(session):
    """Восстанавливает счётчик и mid формы из последних сообщений канала."""
    cid = CHANNEL_ENV or (channel.get("chat_id") and str(channel.get("chat_id")))
    if not cid:
        log.warning("[CHANNEL] chat_id канала неизвестен: задайте CHANNEL_CHAT_ID")
        return
    try:
        status, data = await req(session, "GET", f"/chats/{cid}/messages",
                                 params={"count": 30})
        if status != 200:
            log.warning(f"[CHANNEL] список сообщений канала не получен: status={status}")
            return
        for m in (data.get("messages") or []):
            body = m.get("body") if isinstance(m.get("body"), dict) else {}
            t = body.get("text") or ""
            mid = body.get("mid") or ""
            mm = re.search(r"Обращений к боту:\s*(\d+)", t)
            if mm:
                if counter.get("count") is None:
                    counter["count"] = int(mm.group(1))
                    log.info(f"[COUNTER] восстановлен из канала: {counter['count']}")
                    save_counter()
                if not channel.get("form_mid") and mid:
                    channel["chat_id"], channel["form_mid"] = cid, mid
                    save_channel()
                    log.info(f"[CHANNEL] форма найдена в канале: mid={mid}")
                return
        log.info("[CHANNEL] закреплённая форма не найдена в последних сообщениях")
    except Exception as e:
        log.error(f"[CHANNEL] не смог восстановить из канала: {e}")

# ---------------------------------------------------------------- отправка в MAX


async def send_raw(session, chat_id, text, attachments=None):
    status, data = await req(session, "POST", "/messages",
                             params={"chat_id": chat_id},
                             json_body={"text": text[:4000],
                                        "attachments": attachments or []})
    if status != 200:
        log.error(f"[MAX] отправка не прошла: status={status} resp={log_json(data, 600)}")
    return data


async def send_tracked(session, chat_id, st, text, attachments=None):
    data = await send_raw(session, chat_id, text, attachments)
    mid = extract_mid(data)
    if mid:
        st.setdefault("mids", []).append(mid)
    else:
        log.error(f"[MAX] не получил mid: {log_json(data, 400)}")
    return [mid] if mid else []


async def delete_message(session, chat_id, mid):
    if not mid:
        return
    status, data = await req(session, "DELETE", "/messages",
                             params={"chat_id": chat_id, "message_id": mid})
    if status not in (200, 404):
        log.error(f"[MAX] удаление не прошло: status={status} mid={mid}")


async def answer_callback(session, callback_id, text=""):
    if not callback_id:
        return
    status, _ = await req(session, "POST", "/answers",
                          params={"callback_id": callback_id},
                          json_body={"notification": text or ""})
    if status != 200:
        log.error(f"[MAX] answer не прошёл: status={status}")

# ---------------------------------------------------------------- бизнес-логика


async def finish_search(session, chat_id, st, raw_count, items, mode, f, extra=""):
    kept = local_filter(items, f, mode) if items else []
    if not kept and items:
        kept = items[:RESULTS_LIMIT]
    kept = rank_by_type(kept, f)[:RESULTS_LIMIT]
    text = build_results_text(raw_count, len(kept), mode, extra)
    if kept:
        cards = [fmt_vri_card(i) if mode == "vri" else fmt_mit_card(i) for i in kept]
        text += "\n\n" + "\n\n".join(cards)
    log.info(f"[MAX] ответ: {len(kept)} карточек, длина текста {len(text)}")
    await send_tracked(session, chat_id, st, text, CLEAN_KBD)
    await update_channel_form(session)


async def run_cert_search(session, chat_id, st, cert):
    log.info(f"[CERT] поиск записи: {cert['docnum']}")
    items_all = []
    for p in cert_steps(cert):
        count, items = await fgis_get(session, "/eapi/vri", p)
        if count > 0:
            tail = cert["tail"]
            for it in items:
                doc = str(it.get("result_docnum") or "").upper().replace(" ", "")
                if doc.endswith(tail) or tail in doc:
                    items_all.append(it)
            if items_all:
                break
    if items_all:
        i = items_all[0]
        valid = "✅ Действительна" if i.get("applicability") else "⚠️ Недействительна"
        text = (f"🔎 Найдена запись по свидетельству {cert['docnum']}\n\n"
                + fmt_vri_card(i))
        log.info(f"[MAX] ответ: 1 карточка по свидетельству")
        await send_tracked(session, chat_id, st, text, CLEAN_KBD)
    else:
        await send_tracked(
            session, chat_id, st,
            "Запись по этому свидетельству не найдена.\n"
            "Проверьте номер: формат С-ХХХ/ДД-ММ-ГГГГ/NNNNNN. "
            "Если номер верный, записи может ещё не быть в базе ФГИС.",
            CLEAN_KBD)
    await update_channel_form(session)


async def run_vri(session, chat_id, st, f):
    if not (f["num"] or f["type_"] or f["name"] or f["org"]):
        await send_tracked(session, chat_id, st,
                           "Укажите хотя бы зав. №, тип или наименование прибора.",
                           CLEAN_KBD)
        return
    years = [date.today().year - i for i in range(YEAR_BACK)] if not f["date"] \
        else [int(f["date"][0][:4])]
    hint = "" if f["date"] else (
        "\n\n💡 Дата не указана — проверил последние "
        f"{len(years)} лет. Для скорости добавьте год.")
    for y in years:
        dr = f["date"] or (f"{y}-01-01", f"{y}-12-31", f"{y} год")
        steps = vri_steps(f, dr)
        if not steps:
            break
        # первый шаг (точный номер) — последовательно, дальше варианты пачкой
        count, items = await fgis_get(session, "/eapi/vri", steps[0])
        if count == 0 and len(steps) > 1:
            count, items, _ = await run_batch(session, "/eapi/vri", steps[1:])
        if count > 0:
            log.info(f"[ARSHIN] год {y}: найдено {count}")
            await finish_search(session, chat_id, st, count, items, "vri", f, hint)
            return
        if count == -1:
            await send_tracked(session, chat_id, st,
                               "⚠️ Сервис ФГИС «АРШИН» не ответил. Попробуйте позже.",
                               CLEAN_KBD)
            await update_channel_form(session)
            return
    await send_tracked(
        session, chat_id, st,
        f"Ничего не найдено за {years[0] if f['date'] else 'последние ' + str(len(years)) + ' лет'}.\n"
        "Проверьте номер/тип или укажите более ранний год — ФГИС ищет без даты "
        "только свежие записи.", CLEAN_KBD)
    await update_channel_form(session)


async def run_mit(session, chat_id, st, f):
    if not (f["mit_num"] or f["type_"] or f["name"] or f["num"]):
        await send_tracked(session, chat_id, st,
                           "Укажите номер Госреестра, тип или наименование СИ.",
                           CLEAN_KBD)
        return
    steps = mit_steps(f)
    count, items = await fgis_get(session, "/eapi/mit", steps[0])
    if count == 0 and len(steps) > 1:
        count, items, _ = await run_batch(session, "/eapi/mit", steps[1:])
    if count == -1:
        await send_tracked(session, chat_id, st,
                           "⚠️ Сервис ФГИС «АРШИН» не ответил. Попробуйте позже.",
                           CLEAN_KBD)
        await update_channel_form(session)
        return
    extra = ("\n💡 Дата поверки в Госреестре не ищется — там хранятся типы СИ, "
             "а не записи о поверках. Для поверки используйте режим «Сведения о поверке»."
             ) if f["date"] else ""
    await finish_search(session, chat_id, st, count, items, "mit", f, extra)


async def run_search(session, chat_id, st, fields, mode):
    counter["count"] = (counter["count"] or 0) + 1
    save_counter()
    log.info(f"[COUNTER] поисков: {counter['count']}")
    if mode == "vri":
        await run_vri(session, chat_id, st, fields)
    else:
        await run_mit(session, chat_id, st, fields)

# ---------------------------------------------------------------- события MAX


def new_state():
    return {"mode": "", "fields": None, "cert": None, "mids": [],
            "last": time.time(), "entered": OWNER_ID != 0, "expired": False}


def is_owner(user_id):
    return bool(OWNER_ID) and int(user_id or 0) == OWNER_ID


def session_open(st):
    return bool(st.get("entered")) and time.time() - st.get("last", 0) <= SESSION_MIN * 60


async def session_expired_msg(session, chat_id, st):
    st["expired"] = True
    st["entered"] = False
    await send_tracked(
        session, chat_id, st,
        f"⏳ Сессия поиска завершена ({int(SESSION_MIN)} минут).\n\n"
        "Если хотите продолжить поиск — начните через стартовую форму в канале.",
        kbd([[link_btn(CHANNEL_LINK, "🔬 Открыть канал со стартовой формой")]]))
    log.info(f"[SESSION] сессия закрыта: chat_id={chat_id}")


async def on_message(session, msg):
    if not isinstance(msg, dict):
        return
    sender = msg.get("sender") or {}
    if sender.get("is_bot"):
        return
    rec = msg.get("recipient") or {}
    chat_id = rec.get("chat_id")
    body = msg.get("body") or {}
    text = (body.get("text") or "").strip()
    user_id = sender.get("user_id")
    if not chat_id or not text:
        return
    log.info(f"[MAX] сообщение: chat_id={chat_id} user={user_id} text={text[:200]}")
    st = states.setdefault(chat_id, new_state())
    st["last"] = time.time()
    if rec.get("chat_type") != "dialog":
        return
    owner = is_owner(user_id)
    if not owner and not st.get("entered"):
        await session_expired_msg(session, chat_id, st)
        return
    st["expired"] = False
    if text in ("/start", "начать", "старт"):
        st["mode"] = ""
        st["cert"] = None
        await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
        return
    if text in ("/clear", "очистить"):
        await clear_dialog(session, chat_id, st)
        return
    cert = parse_cert(text)
    if cert:
        st["cert"] = cert
        st["mode"] = "vri"
        st["fields"] = None
        mid = extract_mid(await send_raw(
            session, chat_id,
            f"Распознано свидетельство о поверке: {cert['docnum']}\n"
            "Нажмите «✅ Найти» — открою запись о поверке.",
            kbd([[cb_btn("find:cert", "✅ Найти"), link_btn(CHANNEL_LINK, "Назад")]])))
        if mid:
            st["mids"].append(mid)
        return
    if st.get("mode") in ("vri", "mit"):
        fields = parse_query(text, st["mode"])
        st["fields"] = fields
        st["cert"] = None
        mid = extract_mid(await send_raw(
            session, chat_id, recognized_line(fields, st["mode"]),
            kbd([[cb_btn(f"find:{st['mode']}", "✅ Найти"),
                  link_btn(CHANNEL_LINK, "Назад")]])))
        if mid:
            st["mids"].append(mid)
        return
    if owner:
        await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)


async def on_callback(session, cb):
    if not isinstance(cb, dict):
        return
    payload = cb.get("payload") or ""
    msg = cb.get("message") or {}
    chat_id = (msg.get("recipient") or {}).get("chat_id")
    log.info(f"[MAX] нажата кнопка: payload='{payload}' chat_id={chat_id}")
    if chat_id:
        await answer_callback(session, cb.get("callback_id", ""))
    if not chat_id:
        return
    st = states.setdefault(chat_id, new_state())
    st["last"] = time.time()
    if payload.startswith("menu:"):
        st["mode"] = payload[5:]
        st["expired"] = False
        await send_tracked(session, chat_id, st,
                           FORM_VRI if st["mode"] == "vri" else FORM_MIT)
    elif payload.startswith("find:"):
        tail = payload[5:]
        now_t = time.time()
        if now_t - st.get("last_find", 0) < 5:
            return
        st["last_find"] = now_t
        if not owner_check(chat_id, st):
            await session_expired_msg(session, chat_id, st)
            return
        if tail == "cert" and st.get("cert"):
            await run_cert_search(session, chat_id, st, st["cert"])
            return
        fields = st.get("fields")
        if fields is None:
            await send_tracked(session, chat_id, st,
                               "Форма поиска не найдена — заполните данные заново.",
                               CLEAN_KBD)
            return
        mode = tail if tail in ("vri", "mit") else st.get("mode") or "vri"
        busy = await send_tracked(session, chat_id, st, "🔎 Ищу в ФГИС «АРШИН»…")
        await run_search(session, chat_id, st, fields, mode)
        for bm in busy:
            await delete_message(session, chat_id, bm)
            if bm in st["mids"]:
                st["mids"].remove(bm)
    elif payload.startswith("clear:"):
        await clear_dialog(session, chat_id, st)


def owner_check(chat_id, st):
    """Сессия жива, если чат владельца или сессия не истекла."""
    if is_owner(chat_id):
        return True
    return session_open(st)


async def on_bot_started(session, u):
    payload = u.get("payload") or ""
    if isinstance(payload, dict):
        payload = payload.get("payload") or ""
    chat_id = u.get("chat_id")
    user_id = (u.get("user") or {}).get("user_id")
    log.info(f"[MAX] bot_started: chat_id={chat_id} user={user_id} payload={payload!r}")
    if not chat_id:
        return
    st = states.setdefault(chat_id, new_state())
    st["last"] = time.time()
    if payload in ("vri", "mit") or is_owner(user_id):
        st["entered"] = True
        st["expired"] = False
        if payload in ("vri", "mit"):
            st["mode"] = payload
            await send_tracked(session, chat_id, st,
                               FORM_VRI if payload == "vri" else FORM_MIT)
        else:
            await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
    else:
        await session_expired_msg(session, chat_id, st)


async def clear_dialog(session, chat_id, st):
    for mid in list(st.get("mids") or []):
        await delete_message(session, chat_id, mid)
        await asyncio.sleep(0.3)
    st["mids"], st["fields"], st["mode"], st["cert"] = [], None, "", None
    memo = await send_raw(session, chat_id, CLEAR_MEMO)
    st["mids"].append(extract_mid(memo))
    log.info(f"[MAX] переписка в chat_id={chat_id} очищена")


async def housekeeping_loop(session):
    """Очистка старых сообщений бота и закрытие сессий по таймеру."""
    while True:
        try:
            await asyncio.sleep(30)
            now = time.time()
            for cid, st in list(states.items()):
                if st.get("mids") and now - st.get("last", 0) > CLEANUP_MIN * 60:
                    n = len(st["mids"])
                    for mid in list(st["mids"]):
                        await delete_message(session, cid, mid)
                        await asyncio.sleep(0.3)
                    st["mids"] = []
                    log.info(f"[CLEANUP] chat_id={cid}: удалено сообщений бота: {n}")
                if (st.get("entered") and not st.get("expired")
                        and not is_owner(cid)
                        and now - st.get("last", 0) > SESSION_MIN * 60):
                    await session_expired_msg(session, cid, st)
        except Exception as e:
            log.error(f"[HOUSEKEEPING] ошибка: {e}")

# ---------------------------------------------------------------- старт и полл


async def probe(session):
    log.info(f"[PROBE] BUILD {BUILD} старт")
    try:
        addr = socket.getaddrinfo("fgis.gost.ru", 443,
                                  proto=socket.IPPROTO_TCP)[0][4][0]
        log.info(f"[PROBE] DNS ок: fgis.gost.ru -> {addr}")
    except Exception as e:
        log.error(f"[PROBE] DNS не разрешился: {e}")
    status, me = await req(session, "GET", "/me")
    log.info(f"[PROBE] /me: status={status} body={log_json(me, 200)}")
    if status != 200:
        log.error("[PROBE] токен невалиден или сервер недоступен — проверьте MAX_TOKEN")
        sys.exit(1)
    log.info(f"[PROBE] бот: {me.get('name')} (@{me.get('username')})")


async def main():
    if not TOKEN:
        log.error("MAX_TOKEN не задан! Укажите переменную окружения в Bothhost.")
        sys.exit(1)
    if aiohttp is None:
        log.error("не установлен aiohttp — проверьте requirements.txt")
        sys.exit(1)
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(
            timeout=timeout, connector=aiohttp.TCPConnector(ssl=False)) as session:
        await probe(session)
        c = load_counter()
        counter["count"] = c if c is not None else 0
        load_channel()
        if CHANNEL_ENV:
            channel["chat_id"] = (int(CHANNEL_ENV) if CHANNEL_ENV.lstrip("-").isdigit()
                                  else CHANNEL_ENV)
        if FORM_MID_ENV:
            channel["form_mid"] = FORM_MID_ENV
        log.info(f"[CHANNEL] старт: chat_id={channel.get('chat_id')} "
                 f"form_mid={channel.get('form_mid')} счётчик={counter['count']}")
        if channel.get("chat_id"):
            status, data = await req(session, "GET", f"/chats/{channel['chat_id']}")
            if status == 200:
                log.info(f"[CHANNEL] канал доступен: {log_json(data, 300)}")
            else:
                log.error(f"[CHANNEL] канал недоступен: status={status} "
                          f"resp={log_json(data, 300)} — бот не в канале или нет прав")
            await restore_from_channel(session)
            if not channel.get("form_mid"):
                await publish_channel_form(session, channel["chat_id"])
        asyncio.create_task(housekeeping_loop(session))
        marker = None
        idle_count = 0
        while True:
            try:
                status, data = await req(session, "GET", "/updates",
                                         params={"marker": marker, "timeout": 25,
                                                 "limit": 100},
                                         timeout_s=35)
                updates = data.get("updates", []) if isinstance(data, dict) else []
                idle_count = 0 if updates else idle_count + 1
                if updates:
                    log.info(f"[MAX] получено обновлений: {len(updates)}")
                elif idle_count % 20 == 0:
                    log.info("[MAX] получено обновлений: 0")
                if isinstance(data, dict) and data.get("marker"):
                    marker = data["marker"]
                for u in updates:
                    try:
                        log.info(f"[MAX] событие: {log_json(u, 2500)}")
                        ut = u.get("update_type", "")
                        if ut == "message_callback" or "callback" in u:
                            cb = u.get("callback") or {}
                            if isinstance(cb, dict) and not cb.get("message") \
                                    and u.get("message"):
                                cb["message"] = u["message"]
                            await on_callback(session, cb)
                        elif ut == "message_created":
                            await on_message(session, u.get("message") or {})
                        elif ut == "bot_started":
                            await on_bot_started(session, u)
                        elif ut == "bot_added":
                            cid = u.get("chat_id")
                            log.info(f"[CHANNEL] бот добавлен в чат: chat_id={cid} "
                                     f"is_channel={u.get('is_channel')}")
                            if u.get("is_channel"):
                                await publish_channel_form(session, cid)
                        elif ut == "bot_removed":
                            cid = u.get("chat_id")
                            if u.get("is_channel") and cid == channel.get("chat_id"):
                                channel["chat_id"], channel["form_mid"] = None, None
                                save_channel()
                            states.pop(cid, None)
                            log.info(f"[MAX] bot_removed: chat_id={cid}")
                        elif ut in ("dialog_removed", "dialog_cleared"):
                            states.pop(u.get("chat_id"), None)
                    except Exception:
                        log.error("Ошибка обработки обновления:\n"
                                  + __import__("traceback").format_exc())
            except Exception:
                log.error("[MAX] полл упал:\n" + __import__("traceback").format_exc())
                await asyncio.sleep(3)
            await asyncio.sleep(1)

# ---------------------------------------------------------------- тексты

MENU_TEXT = ("🔬 Бот «Сведения о поверке СИ в АРШИН»\n"
             "Проверка поверки средства измерений и поиск типа СИ в Госреестре.\n\n"
             "Выберите направление поиска:")

MENU_KBD = kbd([[
    cb_btn("menu:vri", "Сведения о поверке СИ"),
    cb_btn("menu:mit", "Госреестр СИ"),
]])

FORM_VRI = ("🔬 Поиск сведений о поверке\n\n"
            "Введите через запятую всё, что известно:\n"
            "• зав. № — номер прибора (12222)\n"
            "• тип или обозначение — например РМТ 79\n"
            "• наименование — например манометр\n"
            "• дата поверки — 2025, 11.2024, ноябрь 2025 или 25.03.2025\n"
            "• поверитель — можно частично: цсм Татарстан\n\n"
            "Метка необязательна, регистр не важен.\n"
            "Пример: 12222, манометр, 2025, цсм Татарстан")

FORM_MIT = ("📦 Поиск в Госреестре СИ\n\n"
            "Введите через запятую всё, что известно:\n"
            "• номер Госреестра — например 77865-20\n"
            "• тип или обозначение — например ВВС-150\n"
            "• наименование — например весы\n\n"
            "Метка необязательна, регистр не важен.\n"
            "Пример: 77865-20 или ВВС-150")

CLEAR_MEMO = ("🧹 Переписка очищена.\n\n"
              "Новый поиск — снова через закреплённую форму в канале.\n"
              "Чтобы убрать пустой диалог целиком: профиль бота → «Удалить и остановить».")

CLEAN_KBD = kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку")]])


def back_kbd():
    return kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку"),
                 link_btn(CHANNEL_LINK, "Назад")]])

# ---------------------------------------------------------------- запуск

counter = {"count": None}
channel = {"chat_id": None, "form_mid": None}
states = {}

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("остановлено вручную")
    except Exception as e:
        log.error(f"Фатальная ошибка: {type(e).__name__}: {e}")
        raise
