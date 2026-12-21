# -*- coding: utf-8 -*-
"""
Бот «Сведения о поверке СИ в АРШИН» для MAX (Bot API MAX).
BUILD 2026-12-21-9

Возможности:
- поиск записей о поверке (/eapi/vri) и типов СИ в Госреестре (/eapi/mit);
- стартовая форма в канале (диплинки, публикация и закрепление автоматически);
- счётчик обращений к боту (в закреплённой форме канала);
- доступ только через канал (личный чат владельца и запуск по диплинку);
- автоочистка личного чата: бот удаляет свои сообщения по таймеру;
- распознавание номера свидетельства о поверке (карточка со ссылкой);
- честный счётчик найденного, варианты написания типа, даты с точностью до года/месяца/дня;
- защита от запросов, возвращающих сотни тысяч записей, с подсказкой «добавьте год»;
- PROBE-диагностика старта и полные traceback в логе.

Переменные окружения (Bothhost -> Environment):
  MAX_TOKEN         - токен бота (обязателен)
  OWNER_ID          - user_id владельца (личный чат работает без канала)
  CHANNEL_CHAT_ID   - chat_id канала (необязательно: можно положиться на bot_added)
  CHANNEL_FORM_MID  - mid формы в канале (ручной вариант, если публикация не проходит)
  BOT_USERNAME      - username бота для диплинков (по умолчанию se15184085_bot)
  CHANNEL_LINK      - ссылка на канал (по умолчанию https://max.ru/channel_metrology_ru)
  CLEANUP_MINUTES   - минуты до автоочистки (по умолчанию 15)
"""
import asyncio
import json
import logging
import os
import re
import socket
import sys
import time
import traceback
from datetime import date
from urllib.parse import quote

BUILD = "BUILD 2026-12-21-9"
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
RESULTS_LIMIT = 10          # сколько карточек выдавать
PAGE_ROWS = 20              # размер страницы запроса к АРШИНУ
FGIS_PAUSE = 0.6            # пауза между запросами к ФГИС (троттлинг)
COUNT_GUARD = 100000        # выше этого count не показываем свалку, а просим уточнить
HERE = os.path.dirname(os.path.abspath(__file__))
COUNTER_FILE = os.path.join(HERE, "counter.json")
CHANNEL_FILE = os.path.join(HERE, "channel.json")

try:
    import aiohttp
except ImportError:
    aiohttp = None

log = logging.getLogger("bot")
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s INFO %(message)s",
                    datefmt="%Y-%m-%d %H:%M:%S")

_last_fgis = [0.0]          # время последнего запроса к ФГИС (для троттлинга)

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
    # авторизация MAX: сначала голый токен, при 401 — фолбэк на Bearer
    headers = {"Authorization": ("Bearer " + TOKEN) if _bearer else TOKEN}
    if "fgis.gost.ru" in url:
        # ФГИС отвечает стабильно только на браузерный User-Agent (как в быстрой версии)
        headers["User-Agent"] = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"
        headers["Accept"] = "application/json"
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
            if (resp.status == 401 and not _bearer and "fgis.gost.ru" not in url):
                log.warning("[MAX] 401 с голым токеном — повтор с Authorization: Bearer")
                return await req(session, method, path, params, json_body, timeout_s,
                                 _no_ssl=False, _bearer=True)
            return resp.status, data
    except Exception as e:
        if not _no_ssl and ("SSL" in type(e).__name__ or "certificate" in str(e).lower()):
            log.error(f"[NET] SSL: {type(e).__name__}: {e} — повтор без проверки сертификата")
            return await req(session, method, path, params, json_body, timeout_s, _no_ssl=True)
        log.error(f"[NET] {method} {path} -> {type(e).__name__}: {e}")
        return 0, {}


def extract_mid(resp):
    """Достаёт mid из ответа API: терпит dict, str, вложенные варианты."""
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

# ---------------------------------------------------------------- парсинг запроса

MONTHS_ORDERED = [
    ("январ", 1), ("феврал", 2), ("март", 3), ("апрел", 4), ("мае", 5),
    ("мая", 5), ("ма ", 5), ("ма,", 5), ("июн", 6), ("июл", 7), ("август", 8),
    ("сентябр", 9), ("октябр", 10), ("ноябр", 11), ("декабр", 12),
]
ORG_WORDS = {
    "ооо", "оао", "зао", "пао", "ао", "фбу", "фгуп", "гуп", "фгбу", "фгбун",
    "ип", "нпп", "цсм", "нии", "фнц", "фгу", "муп", "гбу", "центр",
    "лаборатория", "метрологи", "метрология", "филиал", "институт", "элемер",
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
    if re.match(r"^[^\d]{2,8}[\-\s]?\d{1,4}$", t):
        core = re.sub(r"[\-\s]+", "", t)
        m = re.match(r"^([^\d]+)(\d.*)$", core)
        if m:
            ltr, dig = m.group(1), m.group(2)
            for c in (ltr + " " + dig, ltr + dig, ltr + "-" + dig):
                for v in (c, c.upper()):
                    if v not in out:
                        out.append(v)
    return out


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
    """Разбирает свободный текст в поля. Метки «тип: …» уважаются всегда."""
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
    # умные поправки (только для неметок)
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
    return "Распознано: " + ("; ".join(parts) if parts else "пусто") + \
        "\nНажмите «✅ Найти» для запуска поиска."

# ---------------------------------------------------------------- фильтры

def word_match(hay, needle):
    hay = (hay or "").lower()
    words = [w for w in re.findall(r"[a-zа-яё0-9]+", needle.lower()) if len(w) >= 4]
    return all(w in hay for w in words) if words else True


def type_match(item, variants):
    hay = " ".join(str(item.get(k, "") or "") for k in
                   ("mit_notation", "mit_title", "mi_modification", "notation", "title", "modification")).lower()
    flat = hay.replace(" ", "").replace("-", "")
    for v in variants:
        vv = v.lower().strip()
        if vv in hay or vv.replace(" ", "").replace("-", "") in flat:
            return True
    return False


def local_filter(items, f, mode):
    kept = []
    for it in items:
        if f["num"] and mode == "vri":
            if str(it.get("mi_number", "")).strip() != f["num"].strip():
                continue
        if f["num"] and mode == "mit":
            if str(it.get("number", it.get("num", ""))).strip() != f["num"].strip():
                continue
        if f["org"] and not word_match(it.get("org_title") or it.get("manufacturers") or "", f["org"]):
            continue
        if f["type_"] and not type_match(it, type_variants(f["type_"])):
            continue
        if f["name"] and not word_match(it.get("mit_title") or it.get("title") or "", f["name"]):
            continue
        kept.append(it)
    return kept

# ---------------------------------------------------------------- каскады запросов

def base_params(f):
    p = {}
    if f["num"]:
        p["mi_number"] = f["num"]
    if f["mit_num"]:
        p["mit_number"] = f["mit_num"]
    if f["date"]:
        p["verification_date_start"] = f["date"][0]
        p["verification_date_end"] = f["date"][1]
    return p


def vri_cascade(f):
    base = base_params(f)
    sets = []
    if f["type_"]:
        for tv in type_variants(f["type_"]):
            p = dict(base)
            p["mit_notation"] = tv
            sets.append(p)
        sets.append(dict(base))
    if base:
        sets.append(dict(base))
    # полнотекстовые фолбэки (как в быстрой версии) — тоже с датой, если она задана
    if f["num"]:
        p = {"search": f["num"]}
        if f["date"]:
            p["verification_date_start"], p["verification_date_end"] = f["date"][0], f["date"][1]
        sets.append(p)
    if f["type_"]:
        p = {"search": f["type_"]}
        if f["date"]:
            p["verification_date_start"], p["verification_date_end"] = f["date"][0], f["date"][1]
        sets.append(p)
    if not sets:
        sets.append({"rows": PAGE_ROWS})
    out, seen = [], set()
    for p in sets:
        p["rows"] = PAGE_ROWS
        key = json.dumps(p, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out


def mit_cascade(f):
    # Госреестр ищем полнотекстовым search, во всех вариантах написания типа
    sets = []
    if f["type_"]:
        for tv in type_variants(f["type_"])[:5]:
            sets.append({"rows": PAGE_ROWS, "search": tv})
    for q in (f["mit_num"], f["name"], f["org"], f["num"]):
        if q:
            sets.append({"rows": PAGE_ROWS, "search": q})
    out, seen = [], set()
    for p in sets:
        key = json.dumps(p, sort_keys=True)
        if key not in seen:
            seen.add(key)
            out.append(p)
    return out or [{"rows": PAGE_ROWS}]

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
    # поля ФГИС: number, title, notation, manufacturers, valid_to (проверено на живом ответе)
    num = str(i.get("number") or i.get("num") or "").strip()
    lines = [
        f"• 📦 № Госреестра: {num or '—'}",
        f"  📄 {i.get('title') or '—'}",
        f"  🏷 Обозначение: {i.get('notation') or '—'}",
        f"  🏭 Производитель: {i.get('manufacturers') or '—'}",
    ]
    if i.get("valid_to"):
        lines.append(f"  📅 Тип действителен до: {i['valid_to']}")
    if num:
        lines.append(f"  🔗 [Карточка типа в ФГИС]({FGIS}/cm/er/it/{quote(num)})")
    return "\n".join(lines)


def build_results_text(raw_count, shown, mode):
    head = []
    if raw_count > shown:
        head.append(f"🔎 Найдено записей: {raw_count}. Показаны первые {shown}. "
                    f"Уточните данные (тип, дату, поверителя), чтобы сузить поиск.")
    elif raw_count > 0:
        head.append(f"🔎 Найдено записей: {raw_count}.")
    return "\n\n".join(head) if head else "Ничего не найдено."

# ---------------------------------------------------------------- свидетельства

CERT_RE = re.compile(r"[СC][\s-]*[А-ЯЁA-Z]{1,6}[/\s]*\d{1,2}[-.]\d{1,2}[-.]\d{4}/\d{2,12}", re.I)


def normalize_cert(raw):
    doc = re.sub(r"\s+", "", raw).replace("C", "С")
    doc = re.sub(r"(\d{1,2})[.](\d{1,2})[.](\d{4})", r"\1-\2-\3", doc)
    return doc.upper()


async def cert_card(session, chat_id, st, raw):
    doc = normalize_cert(raw)
    tail = doc.split("/")[-1]
    counter["count"] = (counter["count"] or 0) + 1
    save_counter()
    text = ("🔬 Найдено свидетельство о поверке\n\n"
            f"№ {doc}\n"
            f"🔗 [Открыть запись в ФГИС АРШИН]({FGIS}/cm/results/1-{tail})\n\n"
            "Если ссылка не открывает запись — пришлите зав. № прибора, найдём по нему.")
    log.info(f"[CERT] распознан номер свидетельства: {doc}")
    await send_tracked(session, chat_id, st, text, CLEAN_KBD)
    await update_channel_form(session)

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
    return ("🔬 Бот «Сведения о поверке СИ в АРШИН»\n\n"
            "Проверка поверки средства измерений и поиск типа СИ в Госреестре.\n"
            "Нажмите кнопку — бот откроет личный чат с формой поиска.\n"
            "По зав. № указывайте и год поверки — так поиск точнее.\n\n"
            f"📊 Обращений к боту: {counter['count']}")


def channel_kbd():
    return kbd([[
        link_btn(f"https://max.ru/{BOT_USERNAME}?start=vri", "Проверить поверку"),
        link_btn(f"https://max.ru/{BOT_USERNAME}?start=mit", "Госреестр СИ"),
    ]])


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
            "• дата поверки — 2025, 10.2024, октябрь 2025 или 16.08.2024\n"
            "• поверитель — можно частично: цсм Татарстан\n\n"
            "Метка необязательна, регистр не важен.\n"
            "Пример: 12222, манометр, 2025, цсм Татарстан")

FORM_MIT = ("📦 Поиск в Госреестре СИ\n\n"
            "Введите через запятую всё, что известно:\n"
            "• номер Госреестра — например 77865-20\n"
            "• тип или обозначение — например ЭЛЕМЕР\n"
            "• наименование — например манометр\n\n"
            "Метка необязательна, регистр не важен.\n"
            "Пример: 77865-20 или Рмт 79, элемер")

GATE_TEXT = ("👋 Этот бот работает через канал.\n\n"
             "Откройте закреплённую форму в канале «Метрология.рф» и нажмите нужную кнопку — "
             "бот откроет личный чат с формой поиска.\n\n"
             "Если форма не закреплена — сообщите владельцу канала.")

CLEAR_MEMO = ("🧹 Переписка очищена.\n\n"
              "Новый поиск — снова через закреплённую форму в канале.\n"
              "Чтобы убрать пустой диалог целиком: профиль бота → «Удалить и остановить».")

CLEAN_KBD = kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку")]])


def back_kbd():
    return kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку"), link_btn(CHANNEL_LINK, "Назад")]])

# ---------------------------------------------------------------- бизнес-логика

async def run_search(session, chat_id, st, fields, mode):
    counter["count"] = (counter["count"] or 0) + 1
    save_counter()
    path = "/eapi/vri" if mode == "vri" else "/eapi/mit"
    casc = vri_cascade(fields) if mode == "vri" else mit_cascade(fields)
    raw_count, items, used = 0, [], 0
    for p in casc:
        # троттлинг: не бьём по ФГИС чаще, чем раз в 0.6 с
        wait = FGIS_PAUSE - (time.monotonic() - _last_fgis[0])
        if wait > 0:
            await asyncio.sleep(wait)
        _last_fgis[0] = time.monotonic()
        log.info(f"[ARSHIN] GET {path} {log_json(p)}")
        status, data = await req(session, "GET", f"{FGIS}{path}", params=p, timeout_s=25)
        log.info(f"[ARSHIN] status={status}")
        if status in (502, 503, 504):
            await asyncio.sleep(2)
            status, data = await req(session, "GET", f"{FGIS}{path}", params=p, timeout_s=25)
            log.info(f"[ARSHIN] повтор: status={status}")
        if status == 200:
            log.info(f"[ARSHIN] BODY: {log_json(data, 1500)}")
            r = data.get("result") or {}
            raw_count = int(r.get("count") or 0)
            items = r.get("items") or []
            used = 1
            if raw_count > 0:
                break
        else:
            log.error(f"[ARSHIN] запрос не удался: status={status} params={log_json(p)}")
    if not used:
        await send_tracked(session, chat_id, st,
                           "⚠️ Сервис ФГИС «АРШИН» не ответил. Попробуйте позже.", CLEAN_KBD)
        await update_channel_form(session)
        return
    # защита от свалки в сотни тысяч записей
    if raw_count > COUNT_GUARD:
        if fields["num"] and not fields["date"]:
            msg = (f"🔎 По зав. № {fields['num']} не найдено точных совпадений, "
                   "а без года поиск дал бы сотни тысяч записей.\n"
                   "Добавьте год поверки (или тип) и повторите поиск.\n"
                   "Пример: " + fields["num"] + ", 2024")
        else:
            msg = "🔎 Найдено слишком много записей (более 100 тысяч). Уточните данные: тип, дату, поверителя."
        await send_tracked(session, chat_id, st, msg, CLEAN_KBD)
        await update_channel_form(session)
        return
    # вежливая подсказка: точного совпадения по зав. № нет
    if mode == "vri" and fields["num"] and not fields["date"] and raw_count == 0:
        msg = (f"🔎 Записей с зав. № {fields['num']} не найдено.\n"
               "Добавьте год поверки и повторите поиск.\n"
               "Пример: " + fields["num"] + ", 2024")
        await send_tracked(session, chat_id, st, msg, CLEAN_KBD)
        await update_channel_form(session)
        return
    kept = local_filter(items, fields, mode)
    if not kept and items:
        kept = items[:RESULTS_LIMIT]
    text = build_results_text(raw_count, len(kept[:RESULTS_LIMIT]), mode)
    cards = [fmt_vri_card(i) for i in kept[:RESULTS_LIMIT]] if mode == "vri" \
        else [fmt_mit_card(i) for i in kept[:RESULTS_LIMIT]]
    if cards:
        text += "\n\n" + "\n\n".join(cards)
    log.info(f"[MAX] ответ: {len(cards)} карточек, длина текста {len(text)}")
    await send_tracked(session, chat_id, st, text, CLEAN_KBD)
    await update_channel_form(session)


async def update_channel_form(session):
    """Обновляет закреплённую форму канала (счётчик обращений)."""
    cid, mid = channel.get("chat_id"), channel.get("form_mid")
    if not cid or not mid:
        if not update_channel_form._warned:
            update_channel_form._warned = True
            log.warning(f"[CHANNEL] счётчик не обновляется: chat_id={cid}, form_mid={mid}. "
                        f"Задайте CHANNEL_CHAT_ID и (при необходимости) CHANNEL_FORM_MID в Bothhost.")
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
    except Exception:
        log.error("[CHANNEL] ошибка обновления формы:\n" + traceback.format_exc())

update_channel_form._warned = False


async def publish_channel_form(session, chat_id):
    log.info(f"[CHANNEL] публикация формы в канал: chat_id={chat_id}")
    status, data = await req(session, "POST", "/messages",
                             params={"chat_id": chat_id},
                             json_body={"text": channel_form_text(), "attachments": channel_kbd()})
    mid = extract_mid(data)
    if not mid:
        log.error(f"[CHANNEL] публикация не удалась: status={status} resp={log_json(data, 600)}")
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
    """Ищет закреплённую форму в последних сообщениях канала:
    восстанавливает и счётчик, и mid формы (после пересборки файлы теряются)."""
    cid = CHANNEL_ENV or (channel.get("chat_id") and str(channel.get("chat_id")))
    if not cid:
        log.warning("[CHANNEL] chat_id канала неизвестен: задайте CHANNEL_CHAT_ID в Bothhost")
        return
    try:
        status, data = await req(session, "GET", f"/chats/{cid}/messages", params={"count": 30})
        if status != 200:
            log.warning(f"[COUNTER] список сообщений канала не получен: status={status}")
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
    except Exception:
        log.error("[COUNTER] не смог восстановить из канала:\n" + traceback.format_exc())

# ---------------------------------------------------------------- события MAX

def new_state():
    return {"mode": "", "fields": None, "form_mid": "", "mids": [], "last": time.time(),
            "entered": OWNER_ID != 0}


def is_owner(user_id):
    return bool(OWNER_ID) and int(user_id or 0) == OWNER_ID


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
        return  # сообщения в канале/группе бот не комментирует
    owner = is_owner(user_id)
    if not owner and not st.get("entered"):
        await send_tracked(session, chat_id, st, GATE_TEXT, kbd([[link_btn(CHANNEL_LINK, "Открыть канал")]]))
        return
    # свидетельство о поверке — раньше всех остальных разборов
    m = CERT_RE.search(text)
    if m:
        await cert_card(session, chat_id, st, m.group(0))
        return
    if text in ("/start", "начать", "старт"):
        st["mode"] = ""
        await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
        return
    if text in ("/clear", "очистить"):
        await clear_dialog(session, chat_id, st)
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
    log.info(f"[MAX] нажата кнопка: payload='{payload}' chat_id={chat_id}")
    if chat_id:
        await answer_callback(session, cb.get("callback_id", ""))
    if not chat_id:
        return
    st = states.setdefault(chat_id, new_state())
    st["last"] = time.time()
    if payload.startswith("menu:"):
        st["mode"] = payload[5:]
        await send_tracked(session, chat_id, st, FORM_VRI if st["mode"] == "vri" else FORM_MIT)
    elif payload.startswith("find:"):
        tail = payload[5:]
        now_t = time.time()
        if now_t - st.get("last_find", 0) < 10:
            return
        st["last_find"] = now_t
        p = pending.pop(tail, None)
        if p is None and tail in ("vri", "mit") and st.get("fields"):
            p = {"chat_id": chat_id, "fields": st["fields"], "mode": tail}
        if not p:
            await send_tracked(session, chat_id, st,
                               "Форма поиска не найдена — заполните данные заново.", CLEAN_KBD)
            return
        busy = await send_tracked(session, chat_id, st, "🔎 Ищу в ФГИС «АРШИН»…")
        try:
            await run_search(session, chat_id, st, p["fields"], p["mode"])
        except Exception:
            log.error("[SEARCH] ошибка поиска:\n" + traceback.format_exc())
            await send_tracked(session, chat_id, st,
                               "⚠️ Произошла ошибка при поиске. Попробуйте ещё раз.", CLEAN_KBD)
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
    if payload in ("vri", "mit") or is_owner(user_id):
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
    st["mids"], st["fields"], st["mode"] = [], None, ""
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
        except Exception:
            log.error("[CLEANUP] ошибка цикла очистки:\n" + traceback.format_exc())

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
    """Пробует форматы /answers по убыванию вероятности, молчит при успехе."""
    if not callback_id:
        return
    variants = [
        {"notification": "✅ Принято, ищу", "callback_id": callback_id},
        {"message": {"text": "✅ Принято, ищу"}, "callback_id": callback_id},
    ]
    status = 0
    for body in variants:
        status, _ = await req(session, "POST", "/answers", json_body=body)
        if status == 200:
            return
    # запасной вариант: callback_id в query, пустое тело
    status, _ = await req(session, "POST", "/answers",
                          params={"callback_id": callback_id}, json_body={})
    if status != 200:
        log.error(f"[MAX] answer не прошёл ни в одном формате: status={status}")

# ---------------------------------------------------------------- стартовые проверки

async def probe():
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


async def main():
    log.info(f"[PROBE] {BUILD} старт")
    if not TOKEN:
        log.error("MAX_TOKEN не задан! Укажите переменную окружения в Bothhost.")
        sys.exit(1)
    if aiohttp is None:
        log.error("не установлен aiohttp — проверьте requirements.txt")
        sys.exit(1)
    timeout = aiohttp.ClientTimeout(total=65)
    async with aiohttp.ClientSession(timeout=timeout,
                                     connector=aiohttp.TCPConnector(ssl=False)) as session:
        status, me = await req(session, "GET", "/me")
        log.info(f"[PROBE] /me: status={status} body={log_json(me, 200)}")
        if status != 200:
            log.error("[PROBE] токен невалиден или сервер недоступен — проверьте MAX_TOKEN")
            sys.exit(1)
        log.info(f"Бот: {me.get('name')} (@{me.get('username')})")
        log.info("Бот запущен, жду обновления...")
        await probe()
        c = load_counter()
        if c is not None:
            counter["count"] = c
        if counter["count"] is None:
            counter["count"] = 0
        load_channel()
        if CHANNEL_ENV:
            channel["chat_id"] = int(CHANNEL_ENV) if CHANNEL_ENV.lstrip("-").isdigit() else CHANNEL_ENV
        if FORM_MID_ENV:
            channel["form_mid"] = FORM_MID_ENV
            log.info(f"[CHANNEL] form_mid задан вручную: {FORM_MID_ENV}")
        log.info(f"[CHANNEL] старт: chat_id={channel.get('chat_id')} form_mid={channel.get('form_mid')} "
                 f"счётчик={counter['count']}")
        await restore_counter_from_channel(session)
        if CHANNEL_ENV and not channel.get("form_mid"):
            await publish_channel_form(session, channel["chat_id"])
        asyncio.create_task(cleanup_loop(session))
        marker = None
        while True:
            try:
                status, data = await req(session, "GET", "/updates",
                                         params={"marker": marker, "timeout": 25, "limit": 100},
                                         timeout_s=35)
                updates = data.get("updates", []) if isinstance(data, dict) else []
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
                        log.error("Ошибка обработки обновления:\n" + traceback.format_exc())
            except Exception:
                log.error("[MAX] полл упал:\n" + traceback.format_exc())
                await asyncio.sleep(3)
            await asyncio.sleep(1)


counter = {"count": None}
channel = {"chat_id": None, "form_mid": None}
states = {}
pending = {}

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.info("остановлено вручную")
    except Exception as e:
        log.error(f"Фатальная ошибка: {type(e).__name__}: {e}")
        raise
