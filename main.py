# -*- coding: utf-8 -*-
"""
Бот «Сведения о поверке СИ в АРШИН» для MAX (Bot API MAX). BUILD 2026-12-24-18.1

Возможности:
- поиск записей о поверке (/eapi/vri) и типов СИ в Госреестре (/eapi/mit);
- ВСЕ введённые данные уходят СЕРВЕРНЫМИ фильтрами в ФГИС (номер, тип, даты,
  поверитель) — АРШИН сам сортирует; локальный фильтр только уплотняет выдачу;
- без даты — серверный перебор лет (ФГИС без дат ищет только свежие записи);
- свидетельство о поверке: прямая запись с нормализацией вложенного формата;
- счётчик обращений, подписчики канала, сессия, автоочистка — как раньше;
- ретраи на 408/таймаут/502/503/504 (3 попытки), таймаут ФГИС 12 с.

Переменные окружения (Bothhost -> Environment):
  MAX_TOKEN, OWNER_ID, CHANNEL_CHAT_ID, CHANNEL_FORM_MID, BOT_USERNAME,
  CHANNEL_LINK, CLEANUP_MINUTES, SESSION_MINUTES, YEAR_BACK, FGIS_TIMEOUT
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

API = "https://platform-api2.max.ru"
FGIS = "https://fgis.gost.ru/fundmetrology"
TOKEN = (os.environ.get("MAX_TOKEN") or os.environ.get("MAX_BOT_TOKEN") or "").strip()
print(f"[TOKEN] длина={len(TOKEN)}, начало={TOKEN[:4]}, конец={TOKEN[-4:]}", flush=True)
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")
CHANNEL_ENV = (os.environ.get("CHANNEL_CHAT_ID") or "").strip()
FORM_MID_ENV = (os.environ.get("CHANNEL_FORM_MID") or "").strip()
BOT_USERNAME = (os.environ.get("BOT_USERNAME") or "se15184085_bot").strip()
CHANNEL_LINK = (os.environ.get("CHANNEL_LINK") or "https://max.ru/channel_metrology_ru").strip()
CLEANUP_MIN = float((os.environ.get("CLEANUP_MINUTES") or "15").strip() or "15")
SESSION_MIN = float((os.environ.get("SESSION_MINUTES") or "5").strip() or "5")
YEAR_BACK = int((os.environ.get("YEAR_BACK") or "6").strip() or "6")
FGIS_TIMEOUT = float((os.environ.get("FGIS_TIMEOUT") or "12").strip() or "12")
RESULTS_LIMIT = 10          # сколько карточек выдавать
PAGE_ROWS = 20              # размер страницы запроса к АРШИНУ
NUM_MAX_PAGES = 10          # максимум страниц при пагинации
NUM_MAX_ITEMS = 200         # сколько записей загружать максимум
FGIS_PAUSE = 0.6            # пауза между запросами к ФГИС (троттлинг)
GUARD_COUNT = 100000        # порог «фильтры не применились»
HERE = os.path.dirname(os.path.abspath(__file__))
COUNTER_FILE = os.path.join(HERE, "counter.json")
CHANNEL_FILE = os.path.join(HERE, "channel.json")

BUILD = "BUILD 2026-12-24-18.1"

try:
    import aiohttp
except ImportError:
    aiohttp = None

log = logging.getLogger("bot")
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s INFO %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")

_last_fgis = [0.0]

# ---------------------------------------------------------------- утилиты MAX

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


async def req(session, method, path, params=None, json_body=None, timeout_s=60,
              _no_ssl=False, _bearer=False):
    url = api_url(path, **(params or {}))
    kw = {}
    if aiohttp is not None and hasattr(aiohttp, "ClientTimeout"):
        kw["timeout"] = aiohttp.ClientTimeout(total=timeout_s)
    if json_body is not None:
        kw["json"] = json_body
    headers = {"Authorization": TOKEN}
    if "fgis.gost.ru" in url:
        headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        headers["Accept"] = "application/json"
    if _bearer:
        headers["Authorization"] = f"Bearer {TOKEN}"
    kw["headers"] = headers
    if _no_ssl:
        kw["ssl"] = False
    try:
        async with session.request(method, url, **kw) as resp:
            txt = await resp.text()
            try:
                data = json.loads(txt) if txt else {}
            except Exception:
                data = txt
            if resp.status == 401 and not _bearer and "fgis.gost.ru" not in url:
                log.warning("[MAX] 401 на голый токен — повтор с Bearer")
                return await req(session, method, path, params, json_body, timeout_s,
                                 _no_ssl, _bearer=True)
            return resp.status, data
    except Exception as e:
        if not _no_ssl and ("SSL" in type(e).__name__ or "certificate" in str(e).lower()):
            log.error(f"[NET] SSL: {type(e).__name__}: {e} — повтор без проверки сертификата")
            return await req(session, method, path, params, json_body, timeout_s,
                             _no_ssl=True, _bearer=_bearer)
        log.error(f"[NET] {method} {path} -> {type(e).__name__}: {e}")
        return 0, {}


async def fgis_get(session, path, params=None):
    """Запрос к ФГИС с троттлингом и ретраями (408/таймаут/502/503/504)."""
    params = dict(params or {})
    status, data = 0, {}
    for attempt in range(3):
        wait = FGIS_PAUSE - (time.monotonic() - _last_fgis[0])
        if wait > 0:
            await asyncio.sleep(wait)
        _last_fgis[0] = time.monotonic()
        t0 = time.monotonic()
        status, data = await req(session, "GET", f"{FGIS}{path}",
                                 params=params, timeout_s=FGIS_TIMEOUT)
        dt = int((time.monotonic() - t0) * 1000)
        log.info(f"[ARSHIN] GET {path} {log_json(params, 400)} -> status={status} ({dt} мс)")
        if status in (0, 408, 502, 503, 504):
            await asyncio.sleep(2 + attempt * 3)
            log.info(f"[ARSHIN] повтор {attempt + 1}: status={status}")
            continue
        return status, data
    log.error(f"[ARSHIN] запрос не удался после ретраев: params={log_json(params, 400)}")
    return status, data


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

# ---------------------------------------------------------------- свидетельство

CERT_RE = re.compile(
    r"[СC]\s*[-–—]\s*[А-ЯЁA-Z]{1,8}\s*[/\s]\s*\d{1,2}\s*[-–—.]\s*\d{1,2}\s*[-–—.]\s*\d{4}\s*[/\s]\s*\d{4,}",
    re.I)


def detect_cert(text):
    m = CERT_RE.search(text or "")
    return m.group(0).replace(" ", "") if m else None


def cert_vri_id(cert):
    tail = cert.rsplit("/", 1)[-1]
    return f"1-{tail}" if tail.isdigit() else tail


def deep_find_key(obj, keys):
    """Рекурсивно ищет первое непустое значение по набору имён ключей."""
    if isinstance(obj, dict):
        for k, v in obj.items():
            if str(k).lower() in keys and v not in (None, "", []):
                return v
        for v in obj.values():
            r = deep_find_key(v, keys)
            if r is not None:
                return r
    elif isinstance(obj, list):
        for it in obj:
            r = deep_find_key(it, keys)
            if r is not None:
                return r
    return None


def normalize_vri_direct(data):
    """Прямая запись /eapi/vri/{id} приходит в вложенном формате
    (result.miInfo.singleMI.mitypeType, manufactureNum, …). Приводит её к
    формату карточки. None — если записи в ответе нет."""
    r = data.get("result") if isinstance(data, dict) else None
    if not isinstance(r, dict):
        return None
    mi = r.get("miInfo")
    if not isinstance(mi, dict):
        return None
    sm = mi.get("singleMI") if isinstance(mi.get("singleMI"), dict) else mi
    it = {
        "mit_notation": sm.get("mitypeType") or "",
        "mit_title": sm.get("mitypeTitle") or "",
        "mit_number": sm.get("mitypeNumber") or "",
        "mi_number": str(sm.get("manufactureNum") or sm.get("mi_number") or ""),
        "mi_modification": sm.get("modification") or sm.get("mi_modification") or "",
    }
    org = deep_find_key(r, {"orgtitle", "org_title", "verificationorgtitle"})
    it["org_title"] = org if isinstance(org, str) else ""
    vd = deep_find_key(r, {"verificationdate", "verification_date"})
    it["verification_date"] = vd if isinstance(vd, str) else ""
    vld = deep_find_key(r, {"validdate", "valid_date", "expirationdate"})
    it["valid_date"] = vld if isinstance(vld, str) else ""
    vid = deep_find_key(r, {"vriid", "vri_id"})
    it["vri_id"] = str(vid) if vid not in (None, "") else ""
    doc = deep_find_key(r, {"resultdocnum", "result_docnum", "docnum"})
    it["result_docnum"] = doc if isinstance(doc, str) else ""
    ap = deep_find_key(r, {"applicability", "applicable"})
    it["applicability"] = ap
    return it

# ---------------------------------------------------------------- парсинг запроса

MONTHS_ORDERED = [
    ("январ", 1), ("феврал", 2), ("март", 3), ("апрел", 4), ("мае", 5),
    ("мая", 5), ("ма ", 5), ("ма,", 5), ("июн", 6), ("июл", 7), ("август", 8),
    ("сентябр", 9), ("октябр", 10), ("ноябр", 11), ("декабр", 12),
]
ORG_WORDS = {
    "ооо", "оао", "зао", "пао", "ао", "фбу", "фгуп", "гуп", "фгбу", "фгбун",
    "ип", "нпп", "цсм", "нии", "фнц", "фгу", "муп", "гбу", "центр",
    "лаборатория", "метрологи", "метрология", "филиал", "институт",
}
COMMON_NAMES = {
    "манометр", "мановакуумметр", "весы", "термометр", "гигрометр",
    "термогигрометр", "дифманометр", "вакуумметр", "напоромер", "тягомер",
    "уровнемер", "расходомер", "счетчик", "счётчик", "датчик", "мультиметр",
    "калибратор", "осциллограф", "вольтметр", "амперметр", "омметр",
    "частотомер", "секундомер", "штангенциркуль", "микрометр", "линейка",
    "влагомер", "термопреобразователь", "преобразователь", "коллектор",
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
    t = re.sub(r"\s+", " ", (t or "").strip())
    if not t:
        return []
    out = [t]
    if t != t.upper():
        out.append(t.upper())
    core = re.sub(r"[\-\s]+", "", t)
    if core != t and core not in out:
        out.append(core)
    if core != core.upper() and core.upper() not in out:
        out.append(core.upper())
    m = re.match(r"^(\D+?)[\-\s]?\d", t)
    if m:
        ltr = m.group(1).strip()
        if ltr and ltr not in out:
            out.append(ltr)
        if ltr and ltr.upper() not in out:
            out.append(ltr.upper())
    extra = []
    for v in list(out):
        m2 = re.match(r"^([^\d]+)(\d.*)$", re.sub(r"[\-\s]+", "", v))
        if m2:
            ltr, dig = m2.group(1), m2.group(2)
            for c in (ltr + " " + dig, ltr + dig, ltr + "-" + dig):
                if c not in out and c not in extra:
                    extra.append(c)
    out.extend(extra)
    seen, res = set(), []
    for v in out:
        if v and v.lower() not in seen:
            seen.add(v.lower())
            res.append(v)
    return res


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
        if tok.lower() in COMMON_NAMES:
            if not f["name"]:
                f["name"] = tok
            continue
        if not f["type_"] and len(tok) <= 4 and tok.isalpha():
            f["type_"] = tok
            continue
        if looks_type(tok):
            if not f["type_"]:
                f["type_"] = tok
            continue
        if not f["name"]:
            f["name"] = tok
        elif not f["org"]:
            f["org"] = tok
    if f["type_"] and "type_" not in labeled and not looks_type(f["type_"]) \
            and f["type_"].lower() not in COMMON_NAMES:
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
    elif mode == "vri":
        parts.append(f"дата: не указана — проверяю за последние {YEAR_BACK} лет")
    elif f["type_"] or f["name"] or f["num"]:
        parts.append("дата: в Госреестре не используется")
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
    flat = hay.replace(" ", "").replace("-", "")
    for v in variants:
        vv = v.lower().strip()
        if vv in hay or vv.replace(" ", "").replace("-", "") in flat:
            return True
    return False


def local_filter(items, f, mode, relax=False):
    """Фильтр выдачи для уплотнения сообщения. Используется только когда
    серверных результатов больше, чем влезает в сообщение."""
    kept = []
    for it in items:
        if f["num"] and mode == "vri":
            if str(it.get("mi_number", "")).strip() != f["num"].strip():
                continue
        if f["num"] and mode == "mit":
            if str(it.get("num", "")).strip() != f["num"].strip():
                continue
        if not relax:
            if f["org"] and not word_match(it.get("org_title") or it.get("manufacturer") or "", f["org"]):
                continue
            if f["type_"] and not type_match(it, type_variants(f["type_"])):
                continue
            if f["name"] and not word_match(it.get("mit_title") or it.get("title") or "", f["name"]):
                continue
        kept.append(it)
    return kept

# ---------------------------------------------------------------- тексты результатов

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
        f"• 📦 № Госреестра: {i.get('number') or i.get('num') or '—'} (статус: {i.get('status') or 'действует'})",
        f"  📄 {i.get('title') or '—'}",
        f"  🏷 Обозначение: {i.get('notation') or '—'}",
        f"  🏭 Производитель: {i.get('manufacturers') or i.get('manufacturer') or i.get('org_title') or '—'}",
    ]
    if i.get("valid_to"):
        lines.append(f"  ⏳ Действует до: {i['valid_to']}")
    if i.get("modification"):
        lines.append(f"  🧩 Модификации: {i['modification'][:200]}")
    lines.append(f"  🔗 [Открыть реестр СИ в ФГИС]({FGIS}/registry/4)")
    return "\n".join(lines)


def build_results_text(found, shown, mode):
    if found <= 0:
        return "Ничего не найдено."
    head = f"🔎 Найдено записей: {found}."
    if found > shown:
        head += f" Показаны первые {shown}. Уточните данные (тип, дату, поверителя), чтобы сузить поиск."
    return head

# ---------------------------------------------------------------- счётчик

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
    return ("🔬 Бот «Сведения о поверке средств измерений в ФГИС АРШИН»\n\n"
            "Сведения о поверке СИ и поиск типа СИ.\n"
            "Нажмите кнопку — бот откроет Ваш личный чат с формой поиска, вводимые данные и результаты будете видеть только Вы\n"
            "(работает только для подписчиков канала Метрология.РФ).\n\n"
            f"📊 Обращений к боту: {counter['count']}")


def channel_kbd():
    return kbd([[
        link_btn(f"https://max.ru/{BOT_USERNAME}?start=vri", "Поверка СИ"),
        link_btn(f"https://max.ru/{BOT_USERNAME}?start=mit", "Тип СИ"),
    ]])


async def update_channel_form(session):
    cid, mid = channel.get("chat_id"), channel.get("form_mid")
    if not cid or not mid:
        if not update_channel_form._warned:
            update_channel_form._warned = True
            log.warning(f"[CHANNEL] счётчик не обновляется: chat_id={cid}, form_mid={mid}. "
                        f"Задайте CHANNEL_CHAT_ID в Bothhost — бот опубликует форму и запомнит её.")
        return
    try:
        status, data = await req(session, "PUT", "/messages",
                                 params={"chat_id": cid, "message_id": mid},
                                 json_body={"text": channel_form_text(), "attachments": channel_kbd()})
        if status == 200:
            log.info(f"[CHANNEL] форма обновлена: счётчик {counter['count']}")
        else:
            log.error(f"[CHANNEL] редактирование формы не прошло: status={status} "
                      f"resp={log_json(data, 300)} (нужно право «Редактировать сообщения»)")
    except Exception as e:
        log.error(f"[CHANNEL] ошибка обновления формы: {e}")

update_channel_form._warned = False


async def publish_channel_form(session, chat_id):
    log.info(f"[CHANNEL] публикация формы в канал: chat_id={chat_id}")
    status, data = await req(session, "POST", "/messages",
                             params={"chat_id": chat_id},
                             json_body={"text": channel_form_text(), "attachments": channel_kbd()})
    mid = extract_mid(data)
    if not mid:
        status, data = await req(session, "POST", "/messages",
                                 json_body={"chat_id": chat_id, "text": channel_form_text(),
                                            "attachments": channel_kbd()})
        mid = extract_mid(data)
    if not mid:
        log.error(f"[CHANNEL] публикация не удалась: status={status} resp={log_json(data, 600)} "
                  f"(нужны права «Публикация сообщений», проверьте CHANNEL_CHAT_ID)")
        return
    channel["chat_id"], channel["form_mid"] = chat_id, mid
    save_channel()
    log.info(f"[CHANNEL] форма опубликована: mid={mid}, счётчик {counter['count']}")
    status, data = await req(session, "PUT", f"/chats/{chat_id}/pin", params={"message_id": mid})
    log.info(f"[CHANNEL] закрепление: status={status}"
             + ("" if status == 200 else " — закрепите пост вручную (удержание → Закрепить)"))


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
            channel["chat_id"], channel["form_mid"] = d.get("chat_id"), d.get("form_mid")
    except Exception:
        pass


async def restore_counter_from_channel(session):
    cid = CHANNEL_ENV or (channel.get("chat_id") and str(channel.get("chat_id")))
    if not cid:
        log.warning("[CHANNEL] chat_id канала неизвестен: задайте CHANNEL_CHAT_ID в Bothhost")
        return
    try:
        status, data = await req(session, "GET", f"/chats/{cid}/messages", params={"count": 30})
        if status != 200:
            log.warning(f"[CHANNEL] список сообщений канала не получен: status={status} "
                        f"resp={log_json(data, 200)}")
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
                    log.info(f"[CHANNEL] форма найдена в канале: mid={mid} — счётчик будет обновляться")
                return
        log.info("[COUNTER] закреплённая форма не найдена в последних сообщениях канала")
    except Exception as e:
        log.error(f"[COUNTER] не смог восстановить из канала: {e}")

# ---------------------------------------------------------------- подписка на канал

sub_cache = {}


async def is_subscriber(session, user_id):
    uid = int(user_id or 0)
    if not uid:
        return True
    if uid == OWNER_ID:
        return True
    cid = channel.get("chat_id")
    if not cid:
        return True
    cached = sub_cache.get(uid)
    if cached and time.time() - cached[1] < 300:
        return cached[0]
    try:
        status, data = await req(session, "GET", f"/chats/{cid}/members",
                                 params={"user_id": uid, "count": 20})
        ok = None
        if status == 200:
            members = data.get("members") or data.get("profiles") or []
            for m in members:
                mu = m.get("user") if isinstance(m.get("user"), dict) else m
                if str(mu.get("user_id") or m.get("user_id") or "") == str(uid):
                    ok = True
                    break
            if ok is None:
                ok = False
        else:
            log.warning(f"[SUBSCRIBE] список участников не получен: status={status} — "
                        f"пользователь {uid} пропущен без проверки")
            ok = True
    except Exception as e:
        log.error(f"[SUBSCRIBE] ошибка проверки подписки: {e}")
        ok = True
    sub_cache[uid] = (ok, time.time())
    return ok

# ---------------------------------------------------------------- бизнес-логика поиска

def year_list():
    y = date.today().year
    return [y - k for k in range(YEAR_BACK)]


def dedupe(items):
    seen, out = set(), []
    for it in items:
        key = str(it.get("vri_id") or it.get("result_docnum") or json.dumps(it, sort_keys=True))
        if key not in seen:
            seen.add(key)
            out.append(it)
    return out


def vri_sort_key(it):
    d = str(it.get("verification_date") or "")
    m = re.match(r"(\d{1,2})\.(\d{1,2})\.(\d{4})", d)
    return (f"{m.group(3)}{m.group(2)}{m.group(1)}" if m else "")


async def vri_search(session, f):
    """Поиск поверок: ВСЕ введённые данные уходят СЕРВЕРНЫМИ фильтрами в ФГИС
    (номер, тип, даты, поверитель) — АРШИН сам сортирует и фильтрует.
    Без даты — серверный перебор лет: ФГИС без дат ищет только свежие записи
    (проверено: 10313157 без дат — 0, с датами 2024 — найдено).
    Локальный фильтр применяется только чтобы уместить результаты в сообщение."""
    items_all = []
    any_used = False
    refine = ""

    def strict_num(its):
        return [it for it in its
                if str(it.get("mi_number", "")).strip() == f["num"].strip()]

    async def fetch(p):
        nonlocal any_used
        status, data = await fgis_get(session, "/eapi/vri", p)
        if status != 200:
            return 0, []
        any_used = True   # ФГИС ответил — отличаем от сетевого сбоя
        r = data.get("result") or {}
        cnt = int(r.get("count") or 0)
        if cnt > GUARD_COUNT:
            log.info(f"[ARSHIN] count={cnt} — фильтры не применились, шаг пропущен")
            return cnt, []
        its = r.get("items") or []
        if cnt > 0:
            log.info(f"[ARSHIN] найдено {cnt}: "
                     f"{log_json({k: v for k, v in p.items() if k != 'rows'}, 250)}")
        return cnt, its

    async def fetch_all(p):
        """Запрос + пагинация по PAGE_ROWS до NUM_MAX_ITEMS."""
        nonlocal items_all
        cnt, its = await fetch(p)
        if not its:
            return cnt
        items_all = dedupe(items_all + its)
        start, pages = PAGE_ROWS, 1
        while start < min(cnt, NUM_MAX_ITEMS) and pages < NUM_MAX_PAGES:
            c2, its2 = await fetch(dict(p, start=start))
            if not its2:
                break
            items_all = dedupe(items_all + its2)
            start += PAGE_ROWS
            pages += 1
        return cnt

    if f["num"]:
        has_extra = bool(f["type_"] or f["name"] or f["org"] or f["date"])
        tvs = type_variants(f["type_"])[:4] if f["type_"] else [None]
        if f["date"]:
            dranges = [(f["date"][0], f["date"][1])]
        else:
            dranges = [(f"{y}-01-01", f"{y}-12-31") for y in year_list()]

        def base_p(tv, d0, d1, with_org=True):
            p = {"mi_number": f["num"], "rows": PAGE_ROWS,
                 "verification_date_start": d0, "verification_date_end": d1}
            if tv:
                p["mit_notation"] = tv
            if with_org and f["org"]:
                p["org_title"] = f["org"]
            return p

        for d0, d1 in dranges:
            for tv in tvs:
                await fetch_all(base_p(tv, d0, d1))
                if items_all:
                    break   # в этом году серверная связка нашла записи — вариант типа годится
            if len(items_all) >= NUM_MAX_ITEMS:
                break
        # если поверитель в серверном фильтре всё отсёк (или параметр не поддержан) — повтор без него
        if not items_all and f["org"]:
            log.info("[ARSHIN] повтор без org_title — параметр мог не примениться")
            for d0, d1 in dranges:
                for tv in tvs:
                    await fetch_all(base_p(tv, d0, d1, with_org=False))
                    if items_all:
                        break
                if len(items_all) >= NUM_MAX_ITEMS:
                    break
        if any_used:
            items_all = strict_num(items_all)
        if not items_all:
            if has_extra:
                refine = (f"По зав. № {f['num']} ничего не найдено с указанными параметрами "
                          f"(проверено за {YEAR_BACK} лет).\n"
                          "Проверьте тип/наименование/поверителя или уберите лишние параметры.")
                log.info("[ARSHIN] серверный поиск по номеру не дал результата — прошу уточнить")
            return any_used, [], refine
        # локальный фильтр — только чтобы уместить результаты в сообщение
        if len(items_all) <= RESULTS_LIMIT:
            kept = items_all
        else:
            kept = local_filter(items_all, {"num": "", "type_": "", "name": f["name"],
                                            "org": f["org"], "mit_num": "", "date": None}, "vri")
            if not kept:
                kept = items_all[:RESULTS_LIMIT]
        return any_used, kept, refine
    # --- без номера: перебор лет серверно, результаты объединяются ---
    for y in year_list():
        if f["date"] and str(y) not in (f["date"][0][:4], f["date"][1][:4]):
            continue
        if f["date"]:
            p_base = {"verification_date_start": f["date"][0],
                      "verification_date_end": f["date"][1]}
        else:
            p_base = {"verification_date_start": f"{y}-01-01",
                      "verification_date_end": f"{y}-12-31"}
        if f["type_"]:
            for tv in type_variants(f["type_"])[:4]:
                p = dict(p_base, mit_notation=tv, rows=PAGE_ROWS)
                if f["org"]:
                    p["org_title"] = f["org"]
                cnt, its = await fetch(p)
                if its:
                    items_all = dedupe(items_all + its)
                    if cnt > PAGE_ROWS:
                        await fetch_all(p)
                    break
        elif f["name"] or f["org"]:
            p = dict(p_base, rows=PAGE_ROWS)
            if f["org"]:
                p["org_title"] = f["org"]
            cnt, its = await fetch(p)
            if its:
                items_all = dedupe(items_all + its)
                if cnt > PAGE_ROWS:
                    await fetch_all(p)
        if len(items_all) >= NUM_MAX_ITEMS:
            break
    return any_used, dedupe(items_all), refine


async def mit_search(session, f):
    """Госреестр: сначала поиск всеми терминами сразу, затем по одному (без дублей)."""
    variants = type_variants(f["type_"]) if f["type_"] else []
    terms = []
    if f["mit_num"]:
        terms.append(f["mit_num"])
    if f["num"]:
        terms.append(f["num"])
    terms.extend(variants[:2])
    if f["name"]:
        terms.append(f["name"])
    if f["org"]:
        terms.append(f["org"])
    if not terms:
        return False, []
    qs, seen_q = [], set()

    def add_q(q):
        ql = (q or "").lower().strip()
        if ql and ql not in seen_q:
            seen_q.add(ql)
            qs.append(q)

    add_q(" ".join(terms[:3]))   # сначала всё вместе
    for t in terms:
        add_q(t)
    items_all = []
    any_used = False
    for q in qs:
        status, data = await fgis_get(session, "/eapi/mit", {"search": q, "rows": PAGE_ROWS})
        if status == 200:
            any_used = True
            r = data.get("result") or {}
            cnt = int(r.get("count") or 0)
            its = r.get("items") or []
            if cnt > GUARD_COUNT:
                log.info(f"[ARSHIN] mit search «{q}»: count={cnt} — фильтры не применились")
                continue
            if cnt > 0:
                log.info(f"[ARSHIN] mit search «{q}»: найдено {cnt}")
                items_all = dedupe(items_all + its)
                if len(items_all) >= RESULTS_LIMIT:
                    break
    return any_used, dedupe(items_all)


async def run_cert_search(session, chat_id, st, cert):
    counter["count"] = (counter["count"] or 0) + 1
    save_counter()
    await update_channel_form(session)
    vri_id = cert_vri_id(cert)
    link = f"{FGIS}/cm/results/{vri_id}"
    item = None
    # попытка 1: прямая запись (формат вложенный — нормализуем)
    status, data = await fgis_get(session, f"/eapi/vri/{vri_id}")
    log.info(f"[CERT] прямой запрос {vri_id}: status={status} resp={log_json(data, 300)}")
    item = normalize_vri_direct(data)
    # попытка 1б: тот же номер без префикса «1-»
    if not item and vri_id.startswith("1-"):
        status, data = await fgis_get(session, f"/eapi/vri/{vri_id[2:]}")
        log.info(f"[CERT] прямой запрос {vri_id[2:]}: status={status} resp={log_json(data, 300)}")
        item = normalize_vri_direct(data)
    # попытка 2: поиск по result_docnum
    if not item:
        status, data = await fgis_get(session, "/eapi/vri",
                                      {"result_docnum": cert, "rows": PAGE_ROWS})
        if status == 200:
            r = data.get("result") or {}
            cnt = int(r.get("count") or 0)
            if 0 < cnt <= GUARD_COUNT:
                for it in (r.get("items") or []):
                    if str(it.get("result_docnum") or "").replace(" ", "") == cert.replace(" ", ""):
                        item = it
                        break
    if item:
        text = "✅ Запись о поверке найдена:\n\n" + fmt_vri_card(item)
        if not item.get("vri_id"):
            text += f"\n  🔗 [Запись о поверке]({link})"
    else:
        text = ("⚠️ Запись по свидетельству не найдена через API.\n"
                f"Откройте её по прямой ссылке: [Запись о поверке]({link})\n"
                "Если ссылка не открывается — проверьте номер свидетельства.")
    log.info(f"[CERT] поиск записи {cert}: {'найдена' if item else 'не найдена, ссылка отдана'}")
    await send_tracked(session, chat_id, st, text, CLEAN_KBD)


async def run_search(session, chat_id, st, fields, mode):
    if mode == "cert":
        await run_cert_search(session, chat_id, st, fields.get("cert") or "")
        return
    counter["count"] = (counter["count"] or 0) + 1
    save_counter()
    if mode == "vri":
        any_used, items, refine = await vri_search(session, fields)
    else:
        any_used, items = await mit_search(session, fields)
        refine = ""
    if not any_used:
        await send_tracked(session, chat_id, st,
                           "⚠️ Сервис ФГИС «АРШИН» не ответил. Попробуйте позже.", CLEAN_KBD)
        await update_channel_form(session)
        return
    if refine:
        await send_tracked(session, chat_id, st, refine, CLEAN_KBD)
        await update_channel_form(session)
        return
    if mode == "vri":
        # серверный фильтр уже всё сделал — сортируем по дате (свежие сверху)
        shown = sorted(items, key=vri_sort_key, reverse=True)[:RESULTS_LIMIT]
    else:
        kept = local_filter(items, fields, "mit")
        if not kept and items and (fields["type_"] or fields["name"] or fields["org"]):
            refine2 = (f"Найдено {len(items)} записей в Госреестре, но ни одна не совпадает "
                       "с указанными параметрами. Попробуйте убрать одно из слов.")
            await send_tracked(session, chat_id, st, refine2, CLEAN_KBD)
            await update_channel_form(session)
            return
        if not kept and items:
            kept = items[:RESULTS_LIMIT]
        if not kept:
            await send_tracked(session, chat_id, st, "Ничего не найдено.", CLEAN_KBD)
            await update_channel_form(session)
            return
        shown = kept[:RESULTS_LIMIT]
    found = len(items)
    text = build_results_text(found, len(shown), mode)
    cards = [fmt_vri_card(i) for i in shown] if mode == "vri" else [fmt_mit_card(i) for i in shown]
    if cards:
        text += "\n\n" + "\n\n".join(cards)
    log.info(f"[MAX] ответ: {len(cards)} карточек, длина текста {len(text)}")
    await send_tracked(session, chat_id, st, text, CLEAN_KBD)
    await update_channel_form(session)

# ---------------------------------------------------------------- события MAX

def new_state():
    return {"mode": "", "fields": None, "cert": "", "form_mid": "", "mids": [],
            "last": time.time(), "entered": OWNER_ID != 0}


def is_owner(user_id):
    return bool(OWNER_ID) and int(user_id or 0) == OWNER_ID


def session_expired(st):
    return bool(st.get("entered")) and (time.time() - st.get("last", 0) > SESSION_MIN * 60)


SESSION_CLOSED_TEXT = (f"⏳ Сессия поиска завершена ({int(SESSION_MIN)} минут).\n\n"
                       "Если хотите продолжить поиск — начните через стартовую форму в канале.")


def session_closed_kbd():
    return kbd([[link_btn(CHANNEL_LINK, "Открыть стартовую форму в канале")]])


async def close_session(session, chat_id, st, reason=""):
    st["mode"], st["fields"], st["cert"], st["entered"] = "", None, "", False
    await send_tracked(session, chat_id, st, SESSION_CLOSED_TEXT, session_closed_kbd())
    log.info(f"[SESSION] chat_id={chat_id}: сессия закрыта {reason}")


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
    if session_expired(st):
        await close_session(session, chat_id, st, "по таймауту (сообщение пользователя)")
        return
    st["last"] = time.time()
    if rec.get("chat_type") != "dialog":
        return
    owner = is_owner(user_id)
    if not owner and not st.get("entered"):
        await send_tracked(session, chat_id, st, GATE_TEXT, kbd([[link_btn(CHANNEL_LINK, "Открыть канал")]]))
        return
    if text in ("/start", "начать", "старт"):
        st["mode"] = ""
        await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
        return
    if text in ("/clear", "очистить"):
        await clear_dialog(session, chat_id, st)
        return
    cert = detect_cert(text)
    if cert:
        st["cert"] = cert
        mid = extract_mid(await send_raw(session, chat_id,
                                         f"Распознано свидетельство о поверке: {cert}\n"
                                         "Нажмите «✅ Найти» — открою запись о поверке.",
                                         kbd([[cb_btn("find:cert", "✅ Найти"),
                                               link_btn(CHANNEL_LINK, "Назад")]])))
        if mid:
            st["mids"].append(mid)
        return
    if st.get("mode") in ("vri", "mit"):
        fields = parse_query(text, st["mode"])
        st["fields"] = fields
        mid = extract_mid(await send_raw(session, chat_id, recognized_line(fields, st["mode"]),
                                         kbd([[cb_btn(f"find:{st['mode']}", "✅ Найти"),
                                               link_btn(CHANNEL_LINK, "Назад")]])))
        if mid:
            st["mids"].append(mid)
            pending[mid] = {"chat_id": chat_id, "fields": fields, "mode": st["mode"]}
        return
    if owner:
        await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)


async def on_callback(session, cb):
    if not isinstance(cb, dict):
        return
    payload = cb.get("payload") or ""
    msg = cb.get("message") or {}
    chat_id = (msg.get("recipient") or {}).get("chat_id")
    user_id = (cb.get("user") or {}).get("user_id")
    log.info(f"[MAX] нажата кнопка: payload='{payload}' chat_id={chat_id}")
    if chat_id:
        await answer_callback(session, cb.get("callback_id", ""))
    if not chat_id:
        return
    st = states.setdefault(chat_id, new_state())
    if session_expired(st):
        await close_session(session, chat_id, st, "по таймауту (кнопка)")
        return
    st["last"] = time.time()
    if payload.startswith("menu:"):
        if not is_owner(user_id) and not await is_subscriber(session, user_id):
            await send_tracked(session, chat_id, st, SUBSCRIBE_TEXT,
                               kbd([[link_btn(CHANNEL_LINK, "Подписаться на канал")]]))
            return
        st["mode"] = payload[5:]
        await send_tracked(session, chat_id, st, FORM_VRI if st["mode"] == "vri" else FORM_MIT)
    elif payload.startswith("find:"):
        if not is_owner(user_id) and not await is_subscriber(session, user_id):
            await send_tracked(session, chat_id, st, SUBSCRIBE_TEXT,
                               kbd([[link_btn(CHANNEL_LINK, "Подписаться на канал")]]))
            return
        tail = payload[5:]
        now_t = time.time()
        if now_t - st.get("last_find", 0) < 10:
            return
        st["last_find"] = now_t
        if tail == "cert":
            if not st.get("cert"):
                await send_tracked(session, chat_id, st,
                                   "Номер свидетельства не найден — введите его заново.", CLEAN_KBD)
                return
            p = {"chat_id": chat_id, "fields": {"cert": st["cert"]}, "mode": "cert"}
        else:
            p = pending.pop(payload[5:], None)
            if p is None and tail in ("vri", "mit") and st.get("fields"):
                p = {"chat_id": chat_id, "fields": st["fields"], "mode": tail}
            if not p:
                await send_tracked(session, chat_id, st,
                                   "Форма поиска не найдена — заполните данные заново.", CLEAN_KBD)
                return
        busy = await send_tracked(session, chat_id, st, "🔎 Ищу в ФГИС «АРШИН»…")
        await run_search(session, chat_id, st, p["fields"], p["mode"])
        for bm in busy:
            await delete_message(session, chat_id, bm)
            if bm in st["mids"]:
                st["mids"].remove(bm)
    elif payload.startswith("clear:"):
        await clear_dialog(session, chat_id, st)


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
    owner = is_owner(user_id)
    if payload in ("vri", "mit") or owner:
        if not owner and not await is_subscriber(session, user_id):
            await send_tracked(session, chat_id, st, SUBSCRIBE_TEXT,
                               kbd([[link_btn(CHANNEL_LINK, "Подписаться на канал")]]))
            return
        st["entered"] = True
        if payload in ("vri", "mit"):
            st["mode"] = payload
            await send_tracked(session, chat_id, st, FORM_VRI if payload == "vri" else FORM_MIT)
        else:
            await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
    else:
        await send_tracked(session, chat_id, st, GATE_TEXT, kbd([[link_btn(CHANNEL_LINK, "Открыть канал")]]))


async def clear_dialog(session, chat_id, st):
    for mid in list(st.get("mids") or []):
        await delete_message(session, chat_id, mid)
        await asyncio.sleep(0.6)
    st["mids"], st["fields"], st["cert"], st["mode"] = [], None, "", ""
    memo = await send_raw(session, chat_id, CLEAR_MEMO)
    st["mids"].append(extract_mid(memo))
    log.info(f"[MAX] переписка в chat_id={chat_id} очищена")


async def cleanup_loop(session):
    while True:
        try:
            await asyncio.sleep(30)
            now = time.time()
            for cid, st in list(states.items()):
                if st.get("mids") and now - st.get("last", 0) > CLEANUP_MIN * 60:
                    n = len(st["mids"])
                    for mid in list(st["mids"]):
                        await delete_message(session, cid, mid)
                        await asyncio.sleep(0.6)
                    st["mids"] = []
                    log.info(f"[CLEANUP] chat_id={cid}: удалено сообщений бота: {n}")
        except Exception as e:
            log.error(f"[CLEANUP] ошибка цикла очистки: {e}")


async def session_loop(session):
    while True:
        try:
            await asyncio.sleep(30)
            now = time.time()
            for cid, st in list(states.items()):
                if st.get("entered") and now - st.get("last", 0) > SESSION_MIN * 60 \
                        and not st.get("closed_notified"):
                    st["closed_notified"] = True
                    await close_session(session, cid, st, "по таймауту (цикл)")
        except Exception as e:
            log.error(f"[SESSION] ошибка цикла сессий: {e}")

# ---------------------------------------------------------------- низкоуровневые отправки

async def send_raw(session, chat_id, text, attachments=None):
    status, data = await req(session, "POST", "/messages",
                             params={"chat_id": chat_id},
                             json_body={"text": text[:4000], "attachments": attachments or []})
    if status != 200:
        log.error(f"[MAX] отправка не прошла: status={status} resp={log_json(data, 600)}")
    return data


async def send_tracked(session, chat_id, st, text, attachments=None):
    data = await send_raw(session, chat_id, text, attachments)
    mid = extract_mid(data)
    if mid:
        st.setdefault("mids", []).append(mid)
        st.pop("closed_notified", None)
    else:
        log.error(f"[MAX] не получил mid из ответа: {log_json(data, 400)}")
    return [mid] if mid else []


async def delete_message(session, chat_id, mid):
    if not mid:
        return
    status, data = await req(session, "DELETE", "/messages",
                             params={"chat_id": chat_id, "message_id": mid})
    if status not in (200, 404):
        log.error(f"[MAX] удаление не прошло: status={status} mid={mid} resp={log_json(data, 300)}")


async def answer_callback(session, callback_id, text=""):
    if not callback_id:
        return
    status, _ = await req(session, "POST", "/answers",
                          params={"callback_id": callback_id},
                          json_body={"notification": ""})
    if status != 200:
        log.error(f"[MAX] answer не прошёл: status={status}")

# ---------------------------------------------------------------- стартовые проверки

async def probe(session):
    log.info(f"[PROBE] {BUILD} старт")
    try:
        addr = socket.getaddrinfo("fgis.gost.ru", 443, proto=socket.IPPROTO_TCP)[0][4][0]
        log.info(f"[PROBE] DNS ок: fgis.gost.ru -> {addr}")
    except Exception as e:
        log.error(f"[PROBE] DNS не разрешился: {e}")
    try:
        r, w = await asyncio.wait_for(asyncio.open_connection("fgis.gost.ru", 443), timeout=10)
        w.close()
        log.info("[PROBE] TCP-соединение с fgis.gost.ru:443 установлено")
    except Exception as e:
        log.error(f"[PROBE] TCP-соединение не установлено: {type(e).__name__}: {e}")
    status, me = await req(session, "GET", "/me")
    if status == 200:
        log.info(f"[PROBE] /me: status=200 — бот {me.get('name')} (@{me.get('username')})")
    else:
        log.error(f"[PROBE] /me: status={status} — проверьте MAX_TOKEN")
        return False
    return True


async def main():
    if not TOKEN:
        log.error("MAX_BOT_TOKEN не задан! Укажите переменную окружения в Bothhost.")
        sys.exit(1)
    if aiohttp is None:
        log.error("не установлен aiohttp — проверьте requirements.txt")
        sys.exit(1)
    timeout = aiohttp.ClientTimeout(total=65)
    async with aiohttp.ClientSession(timeout=timeout,
                                     connector=aiohttp.TCPConnector(ssl=False)) as session:
        if not await probe(session):
            sys.exit(1)
        log.info("Бот запущен, жду обновления...")
        c = load_counter()
        if c is not None:
            counter["count"] = c
        if counter["count"] is None:
            counter["count"] = 0
        load_channel()
        if FORM_MID_ENV:
            channel["form_mid"] = FORM_MID_ENV
        if CHANNEL_ENV:
            channel["chat_id"] = int(CHANNEL_ENV) if CHANNEL_ENV.lstrip("-").isdigit() else CHANNEL_ENV
        log.info(f"[CHANNEL] старт: chat_id={channel.get('chat_id')} form_mid={channel.get('form_mid')} "
                 f"счётчик={counter['count']} сессия={SESSION_MIN} мин, перебор лет={YEAR_BACK}")
        if channel.get("chat_id"):
            status, data = await req(session, "GET", f"/chats/{channel['chat_id']}")
            if status == 200:
                log.info(f"[CHANNEL] канал доступен: {log_json(data, 200)}")
            else:
                log.error(f"[CHANNEL] канал недоступен: status={status} resp={log_json(data, 200)}")
        try:
            _s, _chats = await req(session, "GET", "/chats")
            if _s == 200:
                for cc in (_chats.get("chats") or []):
                    log.info(f"[CHANNEL] чат: chat_id={cc.get('chat_id')} "
                             f"тип={cc.get('chat_type')} название={cc.get('title')}")
            else:
                log.info(f"[CHANNEL] список чатов не получен: status={_s}")
        except Exception as e:
            log.error(f"[CHANNEL] ошибка списка чатов: {e}")
        await restore_counter_from_channel(session)
        if channel.get("chat_id"):
            if channel.get("form_mid"):
                # проверка живости формы: пробуем обновить счётчик
                status, data = await req(session, "PUT", "/messages",
                                         params={"chat_id": channel["chat_id"],
                                                 "message_id": channel["form_mid"]},
                                         json_body={"text": channel_form_text(),
                                                    "attachments": channel_kbd()})
                if status == 200:
                    log.info(f"[CHANNEL] форма жива, счётчик {counter['count']}")
                else:
                    log.warning(f"[CHANNEL] форма не отвечает (status={status}) — публикую новую")
                    channel["form_mid"] = None
                    save_channel()
            if not channel.get("form_mid"):
                await publish_channel_form(session, channel["chat_id"])
        asyncio.create_task(cleanup_loop(session))
        asyncio.create_task(session_loop(session))
        marker = None
        while True:
            try:
                status, data = await req(session, "GET", "/updates",
                                         params={"marker": marker, "timeout": 25, "limit": 100},
                                         timeout_s=35)
                updates = data.get("updates", []) if isinstance(data, dict) else []
                if updates:
                    log.info(f"[MAX] получено обновлений: {len(updates)}")
                if isinstance(data, dict) and data.get("marker"):
                    marker = data["marker"]
                for u in updates:
                    try:
                        log.info(f"[MAX] событие: {log_json(u, 2500)}")
                        ut = u.get("update_type", "")
                        if ut == "message_callback" or "callback" in u:
                            cb = u.get("callback") or {}
                            if isinstance(cb, dict) and not cb.get("message") and u.get("message"):
                                cb["message"] = u["message"]
                            await on_callback(session, cb)
                        elif ut == "message_created":
                            await on_message(session, u.get("message") or {})
                        elif ut == "bot_started":
                            await on_bot_started(session, u)
                        elif ut == "bot_added":
                            cid = u.get("chat_id")
                            log.info(f"[CHANNEL] бот добавлен в чат: chat_id={cid} is_channel={u.get('is_channel')}")
                            if u.get("is_channel"):
                                await publish_channel_form(session, cid)
                        elif ut == "bot_removed":
                            cid = u.get("chat_id")
                            if u.get("is_channel") and cid == channel.get("chat_id"):
                                channel["chat_id"], channel["form_mid"] = None, None
                                save_channel()
                            states.pop(cid, None)
                            log.info(f"[MAX] bot_removed: chat_id={cid} — состояние сброшено")
                        elif ut in ("dialog_removed", "dialog_cleared"):
                            states.pop(u.get("chat_id"), None)
                    except Exception:
                        log.exception("Ошибка обработки обновления")
            except Exception:
                log.exception("Ошибка цикла полла")
            await asyncio.sleep(1)


counter = {"count": None}
channel = {"chat_id": None, "form_mid": None}
states = {}
pending = {}

MENU_TEXT = ("🔬 Бот «Сведения о поверке средств измерений в ФГИС АРШИН»\n"
             "Сведения о поверке средства измерений и поиск типа СИ в Госреестре.\n\n"
             "Выберите направление поиска:")
MENU_KBD = kbd([[
    cb_btn("menu:vri", "Поверка СИ"),
    cb_btn("menu:mit", "Тип СИ"),
]])

FORM_VRI = ("🔬 Поиск сведений о поверке\n\n"
            "Введите через запятую всё, что известно:\n"
            "• зав. № — номер прибора (для уникальных номеров бывает этого достаточно)\n"
            "• тип или обозначение — например СГВ-15\n"
            "• наименование — например счетчик\n"
            "• дата поверки — 2025, 11.2024, ноябрь 2025 или 25.03.2025\n"
            "• поверитель — можно частично: Ростест\n\n"
            "Метка необязательна, регистр не важен.\n"
            "Пример: 46276253, счетчик, СГВ")

FORM_MIT = ("📦 Поиск в Типа СИ\n\n"
            "Введите через запятую всё, что известно:\n"
            "• номер Госреестра — например 77865-20\n"
            "• тип или обозначение — например РМТ\n"
            "• наименование — например манометр\n\n"
            "Метка необязательна, регистр не важен.\n"
            "Пример: 77865-20 или РМТ")

GATE_TEXT = ("👋 Этот бот работает через канал.\n\n"
             "Откройте закреплённую форму в канале «Метрология.РФ» и нажмите нужную кнопку — "
             "бот откроет Ваш личный чат с формой поиска, вводимые данные и результаты видите только Вы.\n\n"
             "Если форма не закреплена — сообщите владельцу канала.")

SUBSCRIBE_TEXT = ("🔒 Поиск доступен только подписчикам канала Метрология.РФ.\n\n"
                  "Подпишитесь на канал и запустите бота заново через закреплённую форму.")

CLEAR_MEMO = ("🧹 Переписка очищена.\n\n"
              "Новый поиск — снова через закреплённую форму в канале.\n"
              "Чтобы убрать пустой диалог целиком: профиль бота → «Удалить и остановить».")

CLEAN_KBD = kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку")]])


def back_kbd():
    return kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку"), link_btn(CHANNEL_LINK, "Назад")]])


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("остановлено вручную")
    except Exception as e:
        log.error(f"Фатальная ошибка: {type(e).__name__}: {e}")
        raise
