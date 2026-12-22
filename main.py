# -*- coding: utf-8 -*-
"""
Бот «Сведения о поверке СИ в АРШИН» для MAX (Bot API MAX).

Сборка BUILD 2026-12-22-11:
- поиск записей о поверке (/eapi/vri) и типов СИ в Госреестре (/eapi/mit);
- даты в ISO во всех шагах каскада (год / месяц / день), перебор последних
  YEAR_BACK лет, если год не указан (ФГИС без даты отдаёт только текущий год);
- распознавание номера свидетельства до парсера (любой регистр, точки/дефисы);
- варианты написания типа (ВВС 150 -> ВВС + локальный фильтр по модификации);
- карточки Госреестра на живых полях ФГИС;
- стартовая форма в канале (публикация на старте, закрепление, счётчик поисков);
- восстановление счётчика из канала после рестарта, ручной CHANNEL_FORM_MID;
- сессия личного чата: SESSION_MINUTES (по умолчанию 5), затем предложение
  начать через стартовую форму в канале;
- доступ через канал (личный чат владельца и запуск по диплинку);
- автоочистка личного чата бота по таймеру;
- PROBE-диагностика старта (/me), traceback в полле и обработке;
- троттлинг ФГИС 0,6 с, retry 5xx и сетевых сбоев, антидабл обновлений.

Переменные окружения (Bothhost -> Environment):
  MAX_TOKEN          - токен бота (обязателен)
  OWNER_ID           - user_id владельца
  CHANNEL_CHAT_ID    - chat_id канала
  CHANNEL_FORM_MID   - mid формы в канале (если бот не может опубликовать сам)
  BOT_USERNAME       - username бота (по умолчанию se15184085_bot)
  CHANNEL_LINK       - ссылка на канал
  SESSION_MINUTES    - минуты жизни сессии личного чата (по умолчанию 5)
  CLEANUP_MINUTES    - минуты до автоочистки чата бота (по умолчанию 15)
  YEAR_BACK          - сколько лет назад искать без даты (по умолчанию 5)
"""
import asyncio
import json
import logging
import os
import re
import sys
import time
import traceback
from datetime import date, datetime
from urllib.parse import quote

API = "https://platform-api2.max.ru"
FGIS = "https://fgis.gost.ru/fundmetrology"
TOKEN = (os.environ.get("MAX_TOKEN") or os.environ.get("MAX_BOT_TOKEN") or "").strip()
OWNER_ID = int((os.environ.get("OWNER_ID") or "0").strip() or "0")
CHANNEL_ENV = (os.environ.get("CHANNEL_CHAT_ID") or "").strip()
FORM_MID_ENV = (os.environ.get("CHANNEL_FORM_MID") or "").strip()
BOT_USERNAME = (os.environ.get("BOT_USERNAME") or "se15184085_bot").strip()
CHANNEL_LINK = (os.environ.get("CHANNEL_LINK") or "https://max.ru/channel_metrology_ru").strip()
SESSION_MIN = float((os.environ.get("SESSION_MINUTES") or "5").strip() or "5")
CLEANUP_MIN = float((os.environ.get("CLEANUP_MINUTES") or "15").strip() or "15")
YEAR_BACK = int((os.environ.get("YEAR_BACK") or "5").strip() or "5")
RESULTS_LIMIT = 10
PAGE_ROWS = 20
FGIS_PAUSE = 0.6

BUILD = "2026-12-22-11"
try:
    HERE = os.path.dirname(os.path.abspath(__file__))
except NameError:
    HERE = os.getcwd()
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

_last_fgis = [0.0]
_seen_updates = set()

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

def auth_headers(bearer=False):
    return {"Authorization": (f"Bearer {TOKEN}" if bearer else TOKEN)}

async def req(session, method, url, params=None, json_body=None, timeout_s=60,
              bearer=False):
    full = api_url(url, **(params or {}))
    kw = {}
    if aiohttp is not None and hasattr(aiohttp, "ClientTimeout"):
        kw["timeout"] = aiohttp.ClientTimeout(total=timeout_s)
    if json_body is not None:
        kw["json"] = json_body
    headers = auth_headers(bearer)
    if "fgis.gost.ru" in full:
        headers["User-Agent"] = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                 "AppleWebKit/537.36")
        headers["Accept"] = "application/json"
    kw["headers"] = headers
    try:
        async with session.request(method, full, **kw) as resp:
            txt = await resp.text()
            try:
                data = json.loads(txt) if txt else {}
            except Exception:
                data = txt
            if resp.status == 401 and not bearer and "fgis" not in full:
                log.warning("[MAX] 401 на голый токен — повтор с Bearer")
                return await req(session, method, url, params, json_body,
                                 timeout_s, bearer=True)
            return resp.status, data
    except Exception as e:
        log.error(f"[NET] {method} {full[:120]} -> {type(e).__name__}: {e}")
        return 0, {}

def extract_mid(resp):
    try:
        r = resp if isinstance(resp, dict) else json.loads(resp)
    except Exception:
        return ""
    if not isinstance(r, dict):
        return ""
    m = r.get("message")
    if isinstance(m, str):
        try:
            m = json.loads(m)
        except Exception:
            m = {}
    if not isinstance(m, dict):
        m = r if r.get("mid") else {}
    body = m.get("body") if isinstance(m.get("body"), dict) else {}
    return str(body.get("mid") or m.get("mid") or "")

def kbd(rows):
    return [{"type": "inline_keyboard", "payload": {"buttons": rows}}]

def cb_btn(payload, text):
    return {"type": "callback", "payload": payload, "text": text}

def link_btn(url, text):
    return {"type": "link", "url": url, "text": text}

# ---------------------------------------------------------------- парсинг запроса

MONTHS = [
    ("январ", 1), ("феврал", 2), ("март", 3), ("апрел", 4), ("мае", 5),
    ("мая", 5), ("июн", 6), ("июл", 7), ("август", 8), ("сентябр", 9),
    ("октябр", 10), ("ноябр", 11), ("декабр", 12),
]
ORG_WORDS = {"ооо", "оао", "зао", "пао", "ао", "фбу", "фгуп", "гуп", "фгбу",
             "фгбун", "ип", "нпп", "цсм", "нии", "фнц", "муп", "гбу", "центр",
             "лаборатория", "метрологи", "метрология", "филиал", "институт"}
LABEL_PATS = [
    ("num",     r"зав(?:одской)?\s*№"),
    ("type_",   r"(?:тип|модель)"),
    ("name",    r"(?:наименование|название)"),
    ("org",     r"(?:поверитель|производитель|изготовитель)"),
    ("mit_num", r"(?:госреестр|реестр)"),
    ("date",    r"дата"),
]
CERT_RE = re.compile(r"(с\s*[-\./]?\s*[А-Яа-яA-Z]{2,6}\s*[-\./]?\s*"
                     r"\d{2}[\.\-/]\d{2}[\.\-/]\d{4}\s*[-\./]?\s*\d+)",
                     re.IGNORECASE)

def cert_from_text(text):
    m = CERT_RE.search((text or "").replace("Свидетельство о поверке", " "))
    return re.sub(r"\s+", "", m.group(1)).replace(".", "-") if m else None

def is_org(t):
    tl = (t or "").lower()
    if "«" in t or '"' in t:
        return True
    return any(w in ORG_WORDS for w in re.findall(r"[a-zа-яё]+", tl))

def looks_type(t):
    if not t:
        return False
    has_d = any(ch.isdigit() for ch in t)
    has_l = any(ch.isalpha() for ch in t)
    return (has_d and has_l) or (t.isupper() and has_l and 2 <= len(t) <= 30)

def type_variants(t):
    t = re.sub(r"\s+", " ", (t or "").strip())
    if not t:
        return []
    out = [t]
    if t != t.upper():
        out.append(t.upper())
    m = re.match(r"^([^\d]+)[\-\s]?(\d.*)$", t)
    if m:
        ltr, dig = m.group(1).strip(), m.group(2).strip()
        for c in (ltr + dig, ltr + " " + dig, ltr + "-" + dig, ltr.lower() + dig):
            if c not in out:
                out.append(c)
        if ltr not in out:
            out.append(ltr)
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
    for key, num in MONTHS:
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
        if not tok or tok.lower() in ("пусто", "-"):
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
    if f["name"] and "name" not in labeled:
        if is_org(f["name"]) and not f["org"]:
            f["org"], f["name"] = f["name"], ""
        elif re.fullmatch(r"[0-9\-/]{1,25}", f["name"]) and not f["num"]:
            f["num"], f["name"] = f["name"], ""
        elif (mode == "mit" and f["type_"] and not f["org"]
              and re.fullmatch(r"[a-zа-яё]+", f["name"].lower())):
            # одно слово после типа в Госреестре — чаще всего производитель
            f["org"], f["name"] = f["name"], ""
    return f

def recognized_line(f, mode, no_date_hint=False):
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
    elif no_date_hint:
        parts.append(f"дата: не указана — проверяю за последние {YEAR_BACK} лет")
    return ("Распознано: " + ("; ".join(parts) if parts else "пусто") +
            "\nНажмите «✅ Найти» для запуска поиска.")

# ---------------------------------------------------------------- фильтры и каскады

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

def local_filter(items, f, mode):
    kept = []
    for it in items:
        if f["num"]:
            key = "mi_number" if mode == "vri" else "num"
            if str(it.get(key, "")).strip() != f["num"].strip():
                continue
        if f["org"] and not word_match(it.get("org_title") or it.get("manufacturer") or "", f["org"]):
            continue
        if f["type_"] and not type_match(it, type_variants(f["type_"])):
            continue
        if f["name"] and not word_match(it.get("mit_title") or it.get("title") or "", f["name"]):
            continue
        kept.append(it)
    return kept

def year_candidates(fdate):
    if fdate:
        return [(fdate[0], fdate[1])]
    now = datetime.now()
    return [(f"{now.year - i}-01-01", f"{now.year - i}-12-31") for i in range(YEAR_BACK)]

def vri_cascade(f):
    sets = []
    for d0, d1 in year_candidates(f["date"]):
        base = {"verification_date_start": d0, "verification_date_end": d1}
        if f["num"]:
            base["mi_number"] = f["num"]
        if f["mit_num"]:
            base["mit_number"] = f["mit_num"]
        if f["type_"]:
            for tv in type_variants(f["type_"]):
                p = dict(base); p["mit_notation"] = tv; sets.append(p)
        if f["num"]:
            sets.append(dict(base))
            p = dict(base); p["search"] = f["num"]; sets.append(p)
        if f["type_"]:
            p = dict(base); p["search"] = f["type_"]; sets.append(p)
        if not (f["num"] or f["type_"]):
            sets.append(dict(base))
    out, seen = [], set()
    for p in sets:
        p["rows"] = PAGE_ROWS
        key = json.dumps(p, sort_keys=True)
        if key not in seen:
            seen.add(key); out.append(p)
    return out

def mit_cascade(f):
    sets = []
    for q in (f["mit_num"], f["type_"], f["name"], f["org"], f["num"]):
        if q:
            sets.append({"rows": PAGE_ROWS, "search": q})
    out, seen = [], set()
    for p in sets:
        key = json.dumps(p, sort_keys=True)
        if key not in seen:
            seen.add(key); out.append(p)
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
    if i.get("vri_id"):
        lines.append(f"  🔗 [Запись о поверке]({FGIS}/cm/results/{i['vri_id']})")
    return "\n".join(lines)

def fmt_mit_card(i):
    lines = [
        f"• 📦 № Госреестра: {i.get('number') or i.get('num') or '—'}"
        + (f" (статус: {i.get('status')})" if i.get("status") else ""),
        f"  📄 {i.get('title') or '—'}",
        f"  🏷 Обозначение: {i.get('notation') or '—'}",
        f"  🏭 Производитель: {i.get('manufacturer') or i.get('org_title') or '—'}",
    ]
    if i.get("manufacturers"):
        mfr = i["manufacturers"]
        if isinstance(mfr, list):
            mfr = ", ".join(str(x) for x in mfr)
        lines[3] = f"  🏭 Производитель: {mfr}"
    if i.get("valid_to"):
        lines.append(f"  ⏳ Действует до: {i['valid_to']}")
    if i.get("id"):
        lines.append(f"  🔗 [Карточка типа]({FGIS}/registry/4?typeId={i['id']})")
    return "\n".join(lines)

def build_results_text(raw_count, shown):
    if raw_count > shown:
        return (f"🔎 Найдено записей: {raw_count}. Показаны первые {shown}. "
                f"Уточните данные (тип, дату, поверителя), чтобы сузить поиск.")
    if raw_count > 0:
        return f"🔎 Найдено записей: {raw_count}."
    return "Ничего не найдено."

# ---------------------------------------------------------------- счётчик и канал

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
    return kbd([[link_btn(f"https://max.ru/{BOT_USERNAME}?start=vri", "Проверить поверку"),
                 link_btn(f"https://max.ru/{BOT_USERNAME}?start=mit", "Госреестр СИ")]])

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

async def publish_channel_form(session, chat_id):
    log.info(f"[CHANNEL] публикация формы в канал: chat_id={chat_id}")
    status, data = await req(session, "POST", "/messages", params={"chat_id": chat_id},
                             json_body={"text": channel_form_text(),
                                        "attachments": channel_kbd()})
    mid = extract_mid(data)
    if not mid:
        log.error(f"[CHANNEL] публикация не удалась: status={status} "
                  f"resp={log_json(data, 600)} (нужно право «Публикация сообщений»)")
        return
    channel["chat_id"], channel["form_mid"] = chat_id, mid
    save_channel()
    log.info(f"[CHANNEL] форма опубликована: mid={mid}, счётчик {counter['count']}")
    status, _ = await req(session, "POST", f"/chats/{chat_id}/pin",
                          params={"message_id": mid})
    log.info(f"[CHANNEL] закрепление: status={status}"
             + ("" if status == 200 else " — закрепите пост вручную (удержание → Закрепить)"))

async def update_channel_form(session):
    cid, mid = channel.get("chat_id"), channel.get("form_mid")
    if not cid or not mid:
        log.warning(f"[CHANNEL] счётчик не обновляется: chat_id={cid} form_mid={mid}")
        return
    status, data = await req(session, "PUT", "/messages",
                             params={"chat_id": cid, "message_id": mid},
                             json_body={"text": channel_form_text(),
                                        "attachments": channel_kbd()})
    if status == 200:
        log.info(f"[CHANNEL] форма обновлена: счётчик {counter['count']}")
    else:
        log.error(f"[CHANNEL] редактирование формы не прошло: status={status} "
                  f"resp={log_json(data, 300)} (нужно право «Редактировать сообщения»)")

async def restore_counter_from_channel(session):
    cid = CHANNEL_ENV or (channel.get("chat_id") and str(channel.get("chat_id")))
    if not cid:
        log.warning("[CHANNEL] chat_id канала неизвестен: задайте CHANNEL_CHAT_ID")
        return
    try:
        status, data = await req(session, "GET", f"/chats/{cid}/messages",
                                 params={"count": 30})
        if status != 200:
            log.warning(f"[COUNTER] список сообщений канала не получен: status={status}")
            return
        for m in (data.get("messages") or []):
            body = m.get("body") if isinstance(m.get("body"), dict) else {}
            t, mid = body.get("text") or "", body.get("mid") or ""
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
        log.info("[COUNTER] закреплённая форма не найдена в последних сообщениях канала")
    except Exception as e:
        log.error(f"[COUNTER] не смог восстановить из канала: {e}")

# ---------------------------------------------------------------- отправки

async def send_raw(session, chat_id, text, attachments=None):
    status, data = await req(session, "POST", "/messages",
                             params={"chat_id": chat_id},
                             json_body={"text": (text or "")[:4000],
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
        log.error(f"[MAX] не получил mid из ответа: {log_json(data, 400)}")
    return [mid] if mid else []

async def delete_message(session, chat_id, mid):
    if not mid:
        return
    status, data = await req(session, "DELETE", "/messages",
                             params={"chat_id": chat_id, "message_id": mid})
    if status not in (200, 404):
        log.error(f"[MAX] удаление не прошло: status={status} mid={mid}")

async def answer_callback(session, callback_id):
    if not callback_id:
        return
    status, _ = await req(session, "POST", "/answers",
                          params={"callback_id": callback_id},
                          json_body={"notification": ""})
    if status != 200:
        log.error(f"[MAX] answer не прошёл: status={status}")

# ---------------------------------------------------------------- поиск

def session_kbd():
    return kbd([[cb_btn("clear:dialog", "🗑 Очистить переписку"),
                 link_btn(CHANNEL_LINK, "В канал")]])

async def run_search(session, chat_id, st, fields, mode):
    counter["count"] = (counter["count"] or 0) + 1
    save_counter()
    log.info(f"[COUNTER] поисков: {counter['count']}")
    path = "/eapi/vri" if mode == "vri" else "/eapi/mit"
    casc = vri_cascade(fields) if mode == "vri" else mit_cascade(fields)
    raw_count, items, used = 0, [], 0
    for p in casc:
        wait = FGIS_PAUSE - (time.monotonic() - _last_fgis[0])
        if wait > 0:
            await asyncio.sleep(wait)
        _last_fgis[0] = time.monotonic()
        log.info(f"[ARSHIN] GET {path} {log_json(p)}")
        status, data = await req(session, "GET", f"{FGIS}{path}", params=p, timeout_s=25)
        if status == 0:
            await asyncio.sleep(2)
            status, data = await req(session, "GET", f"{FGIS}{path}", params=p, timeout_s=25)
        if status in (502, 503, 504):
            await asyncio.sleep(2)
            status, data = await req(session, "GET", f"{FGIS}{path}", params=p, timeout_s=25)
        log.info(f"[ARSHIN] status={status}")
        if status == 200:
            r = (data.get("result") or {}) if isinstance(data, dict) else {}
            raw_count = int(r.get("count") or 0)
            items = r.get("items") or []
            used = 1
            if raw_count > 0:
                break
        else:
            log.error(f"[ARSHIN] запрос не удался: status={status} params={log_json(p)}")
    if not used:
        await send_tracked(session, chat_id, st,
                           "⚠️ Сервис ФГИС «АРШИН» не ответил. Попробуйте позже.",
                           session_kbd())
        await update_channel_form(session)
        return
    kept = local_filter(items, fields, mode)
    if not kept and items:
        kept = items[:RESULTS_LIMIT]
    if not kept and not fields.get("date"):
        await send_tracked(
            session, chat_id, st,
            "Ничего не найдено за последние годы.\n"
            "ФГИС без даты отдаёт только свежие записи — укажите год поверки,\n"
            "например: «" + (fields.get("num") or fields.get("type_") or "запрос") + ", 2024».",
            session_kbd())
        await update_channel_form(session)
        return
    text = build_results_text(raw_count, min(len(kept), RESULTS_LIMIT))
    cards = ([fmt_vri_card(i) for i in kept[:RESULTS_LIMIT]] if mode == "vri"
             else [fmt_mit_card(i) for i in kept[:RESULTS_LIMIT]])
    if cards:
        text += "\n\n" + "\n\n".join(cards)
    log.info(f"[MAX] ответ: {len(cards)} карточек, длина текста {len(text)}")
    await send_tracked(session, chat_id, st, text, session_kbd())
    await update_channel_form(session)

# ---------------------------------------------------------------- события MAX

def new_state():
    return {"mode": "", "fields": None, "mids": [], "entered": OWNER_ID != 0,
            "last": time.time(), "closed_notified": False}

def is_owner(user_id):
    return bool(OWNER_ID) and int(user_id or 0) == OWNER_ID

def session_open(st):
    return (time.time() - st.get("last", 0)) <= SESSION_MIN * 60

SESSION_CLOSED = (f"⏳ Сессия поиска завершена ({int(SESSION_MIN)} минут).\n\n"
                  "Если хотите продолжить поиск — начните через стартовую форму "
                  "в канале.")

async def session_closed_msg(session, chat_id, st):
    if not st.get("closed_notified"):
        st["closed_notified"] = True
        st["mode"], st["fields"] = "", None
        await send_tracked(session, chat_id, st, SESSION_CLOSED,
                           kbd([[link_btn(CHANNEL_LINK, "Открыть канал — стартовая форма")]]))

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
    if rec.get("chat_type") != "dialog":
        return
    owner = is_owner(user_id)
    if text in ("/start", "начать", "старт"):
        st["last"] = time.time()
        st["closed_notified"] = False
        if owner:
            st["entered"] = True
        await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
        return
    if text in ("/clear", "очистить"):
        await clear_dialog(session, chat_id, st)
        return
    if owner:
        st["last"] = time.time()
        st["closed_notified"] = False
    elif not st.get("entered"):
        await send_tracked(session, chat_id, st, GATE_TEXT,
                           kbd([[link_btn(CHANNEL_LINK, "Открыть канал")]]))
        return
    elif not session_open(st):
        await session_closed_msg(session, chat_id, st)
        return
    else:
        st["last"] = time.time()
        st["closed_notified"] = False
    cert = cert_from_text(text)
    if cert:
        st["mode"] = "vri"
        st["fields"] = {"num": "", "type_": "", "name": "", "org": "",
                        "mit_num": "", "date": None, "cert": cert}
        log.info(f"[CERT] распознано свидетельство: {cert}")
        mid = extract_mid(await send_raw(
            session, chat_id,
            f"Распознано свидетельство о поверке: {cert}\n"
            "Нажмите «✅ Найти» — открою запись о поверке.",
            kbd([[cb_btn("find:vri", "✅ Найти"), link_btn(CHANNEL_LINK, "Назад")]])))
        if mid:
            st["mids"].append(mid)
            pending[mid] = {"chat_id": chat_id, "fields": st["fields"],
                            "mode": "vri", "cert": cert}
        return
    if st.get("mode") in ("vri", "mit"):
        fields = parse_query(text, st["mode"])
        st["fields"] = fields
        mid = extract_mid(await send_raw(
            session, chat_id, recognized_line(fields, st["mode"], no_date_hint=True),
            kbd([[cb_btn(f"find:{st['mode']}", "✅ Найти"),
                  link_btn(CHANNEL_LINK, "Назад")]])))
        if mid:
            st["mids"].append(mid)
            pending[mid] = {"chat_id": chat_id, "fields": fields, "mode": st["mode"]}
        return
    await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)

async def on_callback(session, cb):
    if not isinstance(cb, dict):
        return
    payload = cb.get("payload") or ""
    msg = cb.get("message") or {}
    chat_id = (msg.get("recipient") or {}).get("chat_id")
    log.info(f"[MAX] нажата кнопка: payload='{payload}' chat_id={chat_id}")
    await answer_callback(session, cb.get("callback_id", ""))
    if not chat_id:
        return
    st = states.setdefault(chat_id, new_state())
    if payload.startswith("menu:"):
        st["mode"] = payload[5:]
        st["last"] = time.time()
        st["closed_notified"] = False
        await send_tracked(session, chat_id, st,
                           FORM_VRI if st["mode"] == "vri" else FORM_MIT)
    elif payload.startswith("find:"):
        if time.time() - st.get("last_find", 0) < 10:
            return
        st["last_find"] = time.time()
        p = pending.pop(payload[5:], None)
        if p is None and st.get("fields"):
            p = {"chat_id": chat_id, "fields": st["fields"], "mode": st["mode"]}
        if not p or p["mode"] not in ("vri", "mit"):
            await send_tracked(session, chat_id, st,
                               "Форма поиска не найдена — заполните данные заново.",
                               session_kbd())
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
    st["closed_notified"] = False
    if payload in ("vri", "mit") or is_owner(user_id):
        st["entered"] = True
        if payload in ("vri", "mit"):
            st["mode"] = payload
            await send_tracked(session, chat_id, st,
                               FORM_VRI if payload == "vri" else FORM_MIT)
        else:
            await send_tracked(session, chat_id, st, MENU_TEXT, MENU_KBD)
    else:
        await send_tracked(session, chat_id, st, GATE_TEXT,
                           kbd([[link_btn(CHANNEL_LINK, "Открыть канал")]]))

async def clear_dialog(session, chat_id, st):
    for mid in list(st.get("mids") or []):
        await delete_message(session, chat_id, mid)
        await asyncio.sleep(0.6)
    st["mids"], st["fields"], st["mode"] = [], None, ""
    memo = await send_raw(session, chat_id, CLEAR_MEMO)
    st["mids"].append(extract_mid(memo))
    log.info(f"[MAX] переписка в chat_id={chat_id} очищена")

async def session_loop():
    while True:
        try:
            await asyncio.sleep(20)
            now = time.time()
            for cid, st in list(states.items()):
                idle = now - st.get("last", 0)
                if st.get("mids") and idle > SESSION_MIN * 60 and not st.get("closed_notified"):
                    await session_closed_msg(session, cid, st)
                if st.get("mids") and idle > CLEANUP_MIN * 60:
                    n = len(st["mids"])
                    for mid in list(st["mids"]):
                        await delete_message(session, cid, mid)
                        await asyncio.sleep(0.6)
                    st["mids"] = []
                    st["closed_notified"] = False
                    log.info(f"[CLEANUP] chat_id={cid}: удалено сообщений бота: {n}")
        except Exception:
            log.error("[SESSION] ошибка цикла:\n" + traceback.format_exc())

# ---------------------------------------------------------------- тексты

MENU_TEXT = ("🔬 Бот «Сведения о поверке СИ в АРШИН»\n"
             "Проверка поверки средства измерений и поиск типа СИ в Госреестре.\n\n"
             "Выберите направление поиска:")
MENU_KBD = kbd([[cb_btn("menu:vri", "Сведения о поверке СИ"),
                 cb_btn("menu:mit", "Госреестр СИ")]])

FORM_VRI = ("🔬 Поиск сведений о поверке\n\n"
            "Введите через запятую всё, что известно:\n"
            "• зав. № — номер прибора (12222)\n"
            "• тип или обозначение — например ВВС 150\n"
            "• наименование — например манометр\n"
            "• дата поверки — 2025, 11.2024, ноябрь 2025 или 25.03.2025\n"
            "• поверитель — можно частично: цсм Татарстан\n\n"
            "Год указывайте обязательно: без даты ФГИС отдаёт только свежие записи.\n"
            "Пример: 12222, манометр, 2025")

FORM_MIT = ("📦 Поиск в Госреестре СИ\n\n"
            "Введите через запятую всё, что известно:\n"
            "• номер Госреестра — например 77865-20\n"
            "• тип или обозначение — например ЭЛЕМЕР\n"
            "• наименование — например манометр\n\n"
            "Пример: 77865-20 или манометр, РМТ")

GATE_TEXT = ("👋 Этот бот работает через канал.\n\n"
             "Откройте закреплённую форму в канале и нажмите нужную кнопку — "
             "бот откроет личный чат с формой поиска.\n\n"
             "Если форма не закреплена — сообщите владельцу канала.")

CLEAR_MEMO = ("🧹 Переписка очищена.\n\n"
              "Новый поиск — снова через закреплённую форму в канале.\n"
              "Чтобы убрать пустой диалог целиком: профиль бота → «Удалить и остановить».")

# ---------------------------------------------------------------- старт и полл

async def main():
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
        log.info(f"[PROBE] BUILD {BUILD} старт")
        log.info(f"Бот: {me.get('name')} (@{me.get('username')})")
        c = load_counter()
        counter["count"] = c if c is not None else 0
        load_channel()
        if CHANNEL_ENV:
            channel["chat_id"] = int(CHANNEL_ENV) if CHANNEL_ENV.lstrip("-").isdigit() else CHANNEL_ENV
        if FORM_MID_ENV:
            channel["form_mid"] = FORM_MID_ENV.strip()
        log.info(f"[CHANNEL] старт: chat_id={channel.get('chat_id')} "
                 f"form_mid={channel.get('form_mid')} счётчик={counter['count']}")
        await restore_counter_from_channel(session)
        if channel.get("chat_id") and not channel.get("form_mid"):
            await publish_channel_form(session, channel["chat_id"])
        asyncio.create_task(session_loop())
        marker = None
        while True:
            try:
                status, data = await req(session, "GET", "/updates",
                                         params={"marker": marker, "timeout": 25,
                                                 "limit": 100}, timeout_s=35)
                if status != 200:
                    log.warning(f"[MAX] /updates: status={status}")
                    await asyncio.sleep(3)
                    continue
                updates = data.get("updates", []) if isinstance(data, dict) else []
                if updates:
                    log.info(f"[MAX] получено обновлений: {len(updates)}")
                if isinstance(data, dict) and data.get("marker"):
                    marker = data["marker"]
                for u in updates:
                    uid = str(u.get("update_id") or u.get("timestamp") or "")
                    if uid and uid in _seen_updates:
                        continue
                    if uid:
                        _seen_updates.add(uid)
                        if len(_seen_updates) > 500:
                            _seen_updates.clear()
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
                            log.info(f"[CHANNEL] бот добавлен в чат: chat_id={cid}")
                            if u.get("is_channel"):
                                await publish_channel_form(session, cid)
                        elif ut == "bot_removed":
                            cid = u.get("chat_id")
                            if u.get("is_channel") and cid == channel.get("chat_id"):
                                channel["chat_id"], channel["form_mid"] = None, None
                                save_channel()
                            states.pop(cid, None)
                        elif ut in ("dialog_removed", "dialog_cleared"):
                            states.pop(u.get("chat_id"), None)
                    except Exception:
                        log.error("[MAX] ошибка обработки обновления:\n"
                                  + traceback.format_exc())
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
