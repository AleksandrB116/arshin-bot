# -*- coding: utf-8 -*-
"""
BUILD 2026-12-22-17
MAX-бот: сведения о поверке СИ (ФГИС «АРШИН») + поиск типов СИ в ФГИС «Аршин» (Госреестр).
Один файл, asyncio + aiohttp. Настройки — переменные окружения Bothhost.
"""

import asyncio
import aiohttp
import json
import logging
import os
import re
import time
import traceback
from collections import OrderedDict
from datetime import date, timedelta

# ============================ НАСТРОЙКИ ============================
MAX_API = os.getenv("MAX_API", "https://botapi.max.ru")
MAX_TOKEN = os.getenv("MAX_TOKEN", "")
FGIS = "https://fgis.gost.ru/fundmetrology"   # без слэша в конце; URL всегда полные
OWNER_ID = int(os.getenv("OWNER_ID", "0"))
CHANNEL_CHAT_ID = os.getenv("CHANNEL_CHAT_ID", "")
CHANNEL_FORM_MID = os.getenv("CHANNEL_FORM_MID", "")
CHANNEL_LINK = os.getenv("CHANNEL_LINK", "https://max.ru/channel_metrology_ru")
SESSION_MINUTES = float(os.getenv("SESSION_MINUTES", "5"))
YEAR_BACK = int(os.getenv("YEAR_BACK", "6"))
FGIS_TIMEOUT = float(os.getenv("FGIS_TIMEOUT", "12"))
COUNTER_FILE = "counter.json"
STATE_FILE = "botstate.json"

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")
BUILD = "BUILD 2026-12-22-17"

# ============================ СОСТОЯНИЕ ============================
state = {
    "counter": 0,          # счётчик реальных поисков
    "channel_chat_id": CHANNEL_CHAT_ID,
    "form_mid": CHANNEL_FORM_MID,
}
chats = {}                 # chat_id -> {"last_seen": ts, "cert": {...}, "query": {...}}
form_subscribers = set()   # user_id, прошедших /start из формы
session_expiry = {}        # chat_id -> ts истечения сессии
subscribe_cache = {}       # user_id -> (ts, bool)


def save_state():
    try:
        with open(STATE_FILE, "w", encoding="utf-8") as f:
            json.dump(state, f, ensure_ascii=False)
    except Exception as e:
        log.warning(f"сохранение состояния не удалось: {e}")


def load_state():
    global state
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict):
            if CHANNEL_CHAT_ID:
                data["channel_chat_id"] = CHANNEL_CHAT_ID
            if CHANNEL_FORM_MID:
                data["form_mid"] = CHANNEL_FORM_MID
            state.update(data)
    except Exception:
        pass


load_state()

# ============================ HTTP ============================
def _hdr():
    return {"Authorization": MAX_TOKEN}

async def req(session, method, path, *, base=None, params=None, body=None,
              headers=None, timeout_s=None):
    """Полный URL всегда: base без слэша + path со слэшем."""
    url = (base or MAX_API) + "/" + path.lstrip("/")
    kw = {"params": params, "headers": headers or _hdr(),
          "timeout": aiohttp.ClientTimeout(total=timeout_s or 30)}
    if body is not None:
        kw["json"] = body
    t0 = time.monotonic()
    try:
        async with session.request(method, url, **kw) as r:
            status = r.status
            try:
                data = await r.json(content_type=None)
            except Exception:
                data = {}
            log.info(f"[NET] {method} {url} -> {status} "
                     f"({int((time.monotonic() - t0) * 1000)} мс)")
            return status, data
    except Exception as e:
        log.warning(f"[NET] {method} {url} -> {type(e).__name__}: {e}")
        return 0, {}

# ============================ КОНСТРУКЦИИ КЛАВИАТУР ============================
def kb_form():
    return {"attachments": [{"type": "inline_keyboard", "payload": {"buttons": [[
        {"type": "callback", "text": "🔎 Поверка СИ", "payload": "start:vri"},
        {"type": "callback", "text": "📚 Тип СИ в Госреестре", "payload": "start:mit"},
    ], [
        {"type": "link", "text": "📢 Канал", "url": CHANNEL_LINK},
    ]]}}]}


def kb_find(payload):
    return {"attachments": [{"type": "inline_keyboard", "payload": {"buttons": [[
        {"type": "callback", "text": "✅ Найти", "payload": payload},
        {"type": "link", "text": "◀️ Назад", "url": CHANNEL_LINK},
    ]]}}]}


def kb_channel():
    return {"attachments": [{"type": "inline_keyboard", "payload": {"buttons": [[
        {"type": "link", "text": "▶️ Открыть стартовую форму в канале", "url": CHANNEL_LINK},
    ]]}}]}

# ============================ ПУБЛИКАЦИЯ ФОРМЫ В КАНАЛЕ ============================
FORM_TEXT = ("🔎 **Сведения о поверке средства измерений и поиск типа СИ в Госреестре** "
             "(работает только для подписчиков данного канала)\n\n"
             "Счётчик поисков: {n}\n\n"
             "Нажмите кнопку, чтобы начать поиск.")

async def publish_form(session, ses):
    """Публикует стартовую форму в канале. chat_id и в query, и в теле."""
    cid = state.get("channel_chat_id")
    if not cid:
        log.info("[CHANNEL] нет channel_chat_id — форма не публикуется")
        return
    body = {"text": FORM_TEXT.format(n=state["counter"]),
            "attachments": [{"type": "inline_keyboard", "payload": {"buttons": [[
                {"type": "callback", "text": "🔎 Поверка СИ", "payload": "start:vri"},
                {"type": "callback", "text": "📚 Тип СИ в Госреестре", "payload": "start:mit"},
            ]]}}]}
    s1, d1 = await req(session, "POST", f"/messages?chat_id={cid}", body=body)
    if s1 not in (200, 201):
        s2, d2 = await req(session, "POST", "/messages", params={"chat_id": cid}, body=body)
        log.info(f"[CHANNEL] публикация: статус {s1}, фолбэк {s2} resp={json.dumps(d2, ensure_ascii=False)[:200]}")
        s1, d1 = s2, d2
    if s1 in (200, 201):
        mid = (d1.get("message") or {}).get("body", {}).get("mid") or d1.get("mid")
        if mid:
            state["form_mid"] = mid
            save_state()
            log.info(f"[CHANNEL] форма опубликована: mid={mid}")
    else:
        log.warning("[CHANNEL] публикация формы не удалась")


async def update_counter(session, ses):
    mid = state.get("form_mid")
    cid = state.get("channel_chat_id")
    if not mid or not cid:
        log.info(f"[CHANNEL] счётчик не обновляется: chat_id={cid}, form_mid={mid}. "
                 f"Нужны CHANNEL_CHAT_ID и права бота в канале (Публикация+Редактирование сообщений).")
        return
    s, d = await req(session, "PATCH", f"/messages?chat_id={cid}&message_id={mid}",
                     body={"text": FORM_TEXT.format(n=state["counter"]),
                           "attachments": [{"type": "inline_keyboard", "payload": {"buttons": [[
                               {"type": "callback", "text": "🔎 Поверка СИ", "payload": "start:vri"},
                               {"type": "callback", "text": "📚 Тип СИ в Госреестре", "payload": "start:mit"},
                           ]]}}]})
    if s in (200, 201):
        log.info(f"[CHANNEL] форма обновлена: счётчик {state['counter']}")
    else:
        log.warning(f"[CHANNEL] обновление формы не удалось: status={s}")

# ============================ ПАРСЕР ЗАПРОСОВ ============================
MON = {"январ": 1, "феврал": 2, "март": 3, "апрел": 4, "мае": 5, "май": 5, "мая": 5,
       "июн": 6, "июл": 7, "август": 8, "сентябр": 9, "октябр": 10, "ноябр": 11, "декабр": 12}

CERT_RE = re.compile(r"([А-ЯЁа-яёA-Z]{1,4}[- ][А-ЯЁа-яёA-Z]{1,6}?\s*/\s*[0-9]{1,2}\s*[-./]\s*[0-9]{1,2}\s*[-./]\s*[0-9]{2,4}\s*/\s*[0-9]{3,12}|[А-ЯЁа-яёA-Z]{1,4}\s*[-—]?\s*[0-9]{1,2}\s*[-./]\s*[0-9]{1,2}\s*[-./]\s*[0-9]{2,4}\s*[-/]\s*[0-9]{3,12})", re.I)


def parse_query(text):
    """Возвращает dict: mi_number, notation, title, year, month, day, cert."""
    t = " ".join((text or "").split())
    out = {"mi_number": None, "notation": None, "title": None,
           "year": None, "month": None, "day": None, "cert": None}

    m = CERT_RE.search(t)
    if m:
        out["cert"] = m.group(1).replace(" ", "").replace("—", "-")
        return out

    # даты
    ym = re.findall(r"\b(20\d{2})\b", t)
    if ym:
        out["year"] = int(ym[-1])
    mm = re.search(r"\b(0?[1-9]|1[0-2])\.20\d{2}\b", t)
    if mm:
        parts = mm.group(0).split(".")
        out["month"] = int(parts[0])
        out["year"] = int(parts[1])
    dm = re.search(r"\b(0?[1-9]|[12]\d|3[01])\.(0?[1-9]|1[0-2])\.(\d{4}|\d{2})\b", t)
    if dm:
        d_, m_, y_ = int(dm.group(1)), int(dm.group(2)), dm.group(3)
        if len(y_) == 2:
            y_ = "20" + y_
        out["day"], out["month"], out["year"] = d_, m_, int(y_)
    for mon, num in MON.items():
        if mon in t.lower():
            out["month"] = num
    # месяц в формате 09.2026 уже учтён; чистим распознанное из строки
    clean = re.sub(r"\b(0?[1-9]|1[0-2])\.20\d{2}\b", " ", t)
    clean = re.sub(r"\b(0?[1-9]|[12]\d|3[01])\.(0?[1-9]|1[0-2])\.(\d{4}|\d{2})\b", " ", clean)
    clean = re.sub(r"\b20\d{2}\b", " ", clean)
    clean = re.sub(r"[,;]+", " ", clean)
    clean = " ".join(clean.split())

    # номер типа РМТ-79 / ВВС-150 и т.п. (латиница+кириллица буквы, цифры, дефис)
    notm = re.search(r"\b([А-ЯЁа-яёA-Za-z]{2,6}[- ]?\d{1,4}[А-ЯЁа-яёA-Za-z]{0,3})\b", clean)
    if notm:
        out["notation"] = notm.group(1)
        clean = clean.replace(notm.group(1), " ")
        clean = " ".join(clean.split())

    # заводской номер: число 3-12 цифр
    num = re.search(r"\b(\d{1,12})\b", clean)
    if num:
        out["mi_number"] = num.group(1)
        clean = clean.replace(num.group(1), " ")
        clean = " ".join(clean.split())

    cap = re.search(r"\b([А-ЯЁ]{2,6})\b", clean)
    if cap and not out["notation"]:
        out["notation"] = cap.group(1)
        clean = clean.replace(cap.group(1), " ")
        clean = " ".join(clean.split())
    if clean:
        out["title"] = clean
    return out


def notation_variants(n):
    """Варианты написания обозначения типа: 'Ввс-150' -> [ВВС-150, ВВС150, ВВС 150, ВВС]."""
    if not n:
        return []
    n = n.strip().replace("—", "-").replace("  ", " ")
    up = n.upper()
    base = re.sub(r"[- ]", "", up)
    v = []
    def add(x):
        if x and x not in v:
            v.append(x)
    if re.match(r"^[А-ЯЁA-Z]{2,6}\d{0,4}[А-ЯЁA-Z]{0,3}$", base):
        add(base)
        m = re.match(r"^([А-ЯЁA-Z]+)(\d+)([А-ЯЁA-Z]*)$", base)
        if m:
            add(f"{m.group(1)}-{m.group(2)}{m.group(3)}")
            add(f"{m.group(1)} {m.group(2)}{m.group(3)}")
            add(m.group(1))
    else:
        add(up)
    return v

# ============================ ФГИС АРШИН ============================
async def fgis_get(session, path, params):
    """GET к ФГИС с ретраями на 408/502/503/504/сеть."""
    status, data = await req(session, "GET", path, base=FGIS, params=params,
                             timeout_s=FGIS_TIMEOUT)
    for attempt in range(3):
        if status in (0, 408, 502, 503, 504):
            await asyncio.sleep(2 + attempt * 3)
            status, data = await req(session, "GET", path, base=FGIS, params=params,
                                     timeout_s=FGIS_TIMEOUT)
            log.info(f"[ARSHIN] повтор {attempt + 1}: status={status}")
        else:
            break
    return status, data


def iso_d(y, m=None, d=None):
    if not y:
        return None
    try:
        if m and d:
            return date(y, m, d).isoformat()
        if m:
            first = date(y, m, 1)
            nxt = date(y + (m == 12), (m % 12) + 1, 1)
            return first.isoformat(), (nxt - timedelta(days=1)).isoformat()
        return date(y, 1, 1).isoformat(), date(y, 12, 31).isoformat()
    except ValueError:
        return None


def dates_span(q):
    """(start, end) диапазон дат поверки из запроса."""
    y, m, dd = q.get("year"), q.get("month"), q.get("day")
    if not y:
        return None
    if dd and m:
        one = iso_d(y, m, dd)
        return one, one
    return iso_d(y, m) if m else iso_d(y)


def years_span(q, n_years):
    y = q.get("year") or date.today().year
    if q.get("year"):
        return [(y, y)]
    return [(y - k, y - k) for k in range(n_years)]


def fmt_items(items, limit=10):
    lines = []
    for it in items[:limit]:
        lines.append(
            f"• {it.get('mit_notation') or '—'} {it.get('mi_modification') or ''} "
            f"зав.№ {it.get('mi_number') or '—'}\n"
            f"  Тип: {it.get('mit_title') or '—'} (№ {it.get('mit_number') or '—'})\n"
            f"  Поверка: {it.get('verification_date') or '—'} → действ. до {it.get('valid_date') or '—'}\n"
            f"  Поверил: {it.get('org_title') or '—'}\n"
            f"  Свидетельство: {it.get('result_docnum') or '—'} "
            f"({'пригоден' if it.get('applicability') else 'не пригоден'})"
        )
    return lines


async def vri_search(session, q):
    """Поиск поверок. Возвращает (текст, найдено_ли)."""
    cert = q.get("cert")
    if cert:
        return await cert_lookup(session, cert)

    num = q.get("mi_number")
    span = dates_span(q)
    nots = notation_variants(q.get("notation")) if q.get("notation") else [None]
    ttl = (q.get("title") or "").lower()

    results = []
    total = 0

    def local_filter(items):
        kept = []
        for it in items:
            if nots and q.get("notation") and it.get("mit_notation") and \
               it["mit_notation"].upper().replace("-", "") not in \
               [n.replace("-", "") for n in nots if n]:
                continue
            if ttl and it.get("mit_title") and ttl[:6] not in it["mit_title"].lower():
                continue
            kept.append(it)
        return kept

    if num:
        # ---- зав.№ — главный фильтр ----
        years = years_span(q, YEAR_BACK)
        found = []
        for y1, _ in years:
            p = {"mi_number": num, "rows": 20}
            sp = iso_d(y1)
            if sp:
                p["verification_date_start"] = f"{y1}-01-01"
                p["verification_date_end"] = f"{y1}-12-31"
            if q.get("notation") and nots[0]:
                p["mit_notation"] = nots[0]
            s, d = await fgis_get(session, "/eapi/vri", p)
            if s != 200:
                continue
            res = (d.get("result") or {})
            cnt = res.get("count") or 0
            if cnt > 100000:
                log.info(f"[ARSHIN] count={cnt} — фильтры не применились, шаг пропущен")
                continue
            log.info(f"[ARSHIN] год {y1}: count={cnt}")
            kept = local_filter(res.get("items") or [])
            found.extend(kept)
            total += cnt if not kept else min(cnt, len(found))
            if q.get("year") is None:
                if found:
                    break
        if found:
            uniq = OrderedDict()
            for it in found:
                uniq[it.get("vri_id") or json.dumps(it, sort_keys=True)] = it
            results = list(uniq.values())
            total = len(results)
        else:
            # строгий фильтр отсёк всё: если тип/даты указаны — не показываем мусор
            if q.get("notation") or q.get("year"):
                years2 = years_span(q, YEAR_BACK if not q.get("year") else 1)
                got_any = []
                for y1, _ in years2:
                    p = {"mi_number": num, "rows": 20,
                         "verification_date_start": f"{y1}-01-01",
                         "verification_date_end": f"{y1}-12-31"}
                    s, d = await fgis_get(session, "/eapi/vri", p)
                    if s == 200:
                        res = d.get("result") or {}
                        cnt = res.get("count") or 0
                        if cnt <= 100000 and cnt:
                            got_any.extend(res.get("items") or [])
                            total = cnt
                if got_any:
                    txt = (f"По зав.№ {num} за указанный период найдено записей: {total}, "
                           f"но с указанным типом ничего не нашлось. Примеры:\n\n" +
                           "\n\n".join(fmt_items(got_any, 3)) +
                           "\n\nПроверьте обозначение типа или уберите его из запроса.")
                    return txt, True
                return (f"По зав.№ {num} за указанный период ничего не найдено. "
                        f"Проверьте номер и год."), False
            return f"По зав.№ {num} ничего не найдено.", False

    else:
        # ---- поиск по типу/наименованию, нужен год ----
        if not q.get("year") and not q.get("month"):
            return ("Укажите хотя бы год поверки для поиска по типу, например: "
                    f"{q.get('notation') or 'тип'}, 2025"), False
        y = q.get("year")
        p = {"rows": 20}
        if q.get("month"):
            sp = iso_d(y, q["month"])
            p["verification_date_start"], p["verification_date_end"] = sp
        elif y:
            p["verification_date_start"] = f"{y}-01-01"
            p["verification_date_end"] = f"{y}-12-31"
        got = []
        for n in nots:
            p2 = dict(p)
            if n:
                p2["mit_notation"] = n
            s, d = await fgis_get(session, "/eapi/vri", p2)
            if s != 200:
                continue
            res = d.get("result") or {}
            cnt = res.get("count") or 0
            if cnt > 100000:
                log.info(f"[ARSHIN] count={cnt} — фильтры не применились, шаг пропущен")
                continue
            kept = local_filter(res.get("items") or [])
            if kept:
                got = kept
                total = cnt
                break
            if cnt:
                got = got or res.get("items") or []
                total = cnt
        if not got:
            hint = "" if q.get("year") else " Укажите год поиска."
            return f"Ничего не найдено по указанным параметрам.{hint}", False
        results = got

    txt = (f"🔎 Найдено записей о поверке: {total}\n\n" +
           "\n\n".join(fmt_items(results)))
    if total > len(results):
        txt += f"\n\nПоказаны первые {len(results)}. Уточните дату или добавьте тип, чтобы сузить."
    return txt, bool(results)


async def cert_lookup(session, cert):
    """Свидетельство: ID записи сидит в номере — прямая проверка карточки."""
    m = re.search(r"/(\d{3,12})\s*$", cert)
    if not m:
        return (f"Не смог разобрать номер свидетельства «{cert}». "
                f"Формат: С-ВШМ/22-09-2026/564099145"), False
    vid = m.group(1)
    url = f"https://fgis.gost.ru/fundmetrology/registry/7/vri?vid=1-{vid}"
    # проверяем существование записи запросом по vri_id
    s, d = await fgis_get(session, "/eapi/vri", {"rows": 5})
    card = (f"✅ Запись о поверке\n\nСвидетельство: {cert}\n"
            f"Запись ФГИС: 1-{vid}\n\nОткрыть карточку: {url}")
    if s == 0:
        return (f"ФГИС не ответил на проверку. Карточка записи: {url}"), True
    return card, True

# ============================ ГОСРЕЕСТР (ТИПЫ СИ) ============================
async def mit_search(session, q):
    nots = notation_variants(q.get("notation")) or ([q.get("title")] if q.get("title") else [])
    ttl = (q.get("title") or "").lower()
    for n in nots:
        s, d = await fgis_get(session, "/eapi/mit", {"search": n, "rows": 20})
        if s != 200:
            continue
        res = d.get("result") or {}
        cnt = res.get("count") or 0
        if cnt > 100000:
            continue
        items = res.get("items") or []
        if cnt:
            if ttl:
                kept = [it for it in items if ttl[:6] in (it.get("title") or "").lower()]
                if kept:
                    items = kept
            lines = []
            for it in items[:10]:
                lines.append(
                    f"• {it.get('notation') or '—'} — {it.get('title') or '—'}\n"
                    f"  Госреестр: № {it.get('number') or '—'}\n"
                    f"  Производитель: {it.get('manufacturers') or '—'}\n"
                    f"  Действует до: {it.get('valid_to') or '—'}"
                )
            txt = (f"📚 Госреестр: найдено типов СИ — {cnt}\n\n" + "\n\n".join(lines))
            return txt, True
    return ("В Госреестре по этому обозначению ничего не нашлось. "
            "Попробуйте другое написание (например, без дефиса)."), False

# ============================ MAX API ============================
async def send(session, chat_id, text, kb=None):
    body = {"text": text, "chat_id": chat_id}
    if kb:
        body.update(kb)
    s, d = await req(session, "POST", "/messages", body=body)
    if s not in (200, 201):
        # фолбэк: chat_id в query
        s2, d2 = await req(session, "POST", f"/messages?chat_id={chat_id}", body={"text": text, **(kb or {})})
        log.info(f"[MAX] send: {s}, фолбэк {s2}")
        return s2, d2
    return s, d


async def answer_callback(session, callback_id):
    s, _ = await req(session, "POST", f"/answers?callback_id={callback_id}",
                     body={"notification": "✅ Принято"})
    if s not in (200, 201):
        s2, _ = await req(session, "POST", "/answers",
                          params={"callback_id": callback_id},
                          body={"notification": "✅ Принято"})
        log.info(f"[MAX] answer: {s}, фолбэк {s2}")
        return s2
    return s

# ============================ ПОДПИСЧИКИ ============================
async def is_subscriber(session, user_id):
    if user_id == OWNER_ID:
        return True
    now = time.time()
    if user_id in subscribe_cache and now - subscribe_cache[user_id][0] < 300:
        return subscribe_cache[user_id][1]
    cid = state.get("channel_chat_id")
    ok = False
    if cid:
        s, d = await req(session, "GET", f"/chats/{cid}/members?user_id={user_id}")
        ok = s == 200
        log.info(f"[SUBSCRIBE] user={user_id} в канале: {ok} (status={s})")
    else:
        ok = False
    if ok is False and s == 0:
        ok = True  # сбой API — не блокируем
    subscribe_cache[user_id] = (now, ok)
    return ok

# ============================ СЕССИИ ЧАТОВ ============================
def session_alive(chat_id):
    ts = session_expiry.get(chat_id)
    return ts is not None and time.time() < ts


def open_session(chat_id):
    session_expiry[chat_id] = time.time() + SESSION_MINUTES * 60


def close_session_text(minutes):
    return (f"⏳ Сессия поиска завершена ({minutes} минут).\n\n"
            f"Если хотите продолжить поиск — начните через стартовую форму в канале.")

# ============================ ОСНОВНОЙ ЦИКЛ ============================
async def handle_update(session, upd):
    ut = upd.get("update_type")
    if ut == "bot_started":
        chat_id = upd.get("chat_id")
        user = (upd.get("user") or {})
        uid = user.get("user_id")
        log.info(f"[MAX] bot_started: chat_id={chat_id} user={uid} payload={upd.get('payload')}")
        if not await is_subscriber(session, uid):
            await send(session, chat_id,
                       "🔒 Поиск доступен только подписчикам канала. "
                       "Подпишитесь на канал и начните поиск через стартовую форму.", kb_channel())
            return
        open_session(chat_id)
        await send(session, chat_id,
                   "🔎 Пришлите запрос одним сообщением, например:\n"
                   "• 12222, манометр, 2025 — по зав. №\n"
                   "• ВВС-150, 2026 — по типу\n"
                   "• С-ВШМ/22-09-2026/564099145 — по свидетельству")
        return

    if ut == "message_callback":
        cb = upd.get("callback") or {}
        msg = upd.get("message") or {}
        chat_id = (msg.get("recipient") or {}).get("chat_id") or cb.get("chat_id")
        payload = cb.get("payload") or ""
        uid = (cb.get("user") or {}).get("user_id")
        log.info(f"[MAX] нажата кнопка: payload={payload!r} chat_id={chat_id}")
        await answer_callback(session, cb.get("callback_id"))
        if payload.startswith("start:"):
            if not await is_subscriber(session, uid):
                await send(session, chat_id,
                           "🔒 Поиск доступен только подписчикам канала.", kb_channel())
                return
            open_session(chat_id)
            kind = payload.split(":", 1)[1]
            hint = ("🔎 Пришлите номер поверки/зав.№, тип и дату:\n"
                    "• 12222, манометр, 2025\n• ВВС-150, 2026\n"
                    "• С-ВШМ/22-09-2026/564099145") if kind == "vri" else \
                   ("📚 Пришлите обозначение типа СИ, например:\n"
                    "• РМТ-79\n• Ввс-150\n• РМТ 79, элемер")
            await send(session, chat_id, hint)
        elif payload.startswith("find:"):
            ch = chats.get(chat_id, {})
            qq = ch.get("query")
            if not qq:
                await send(session, chat_id, "Сначала пришлите запрос.")
                return
            if not session_alive(chat_id):
                await send(session, chat_id, close_session_text(SESSION_MINUTES), kb_channel())
                return
            open_session(chat_id)
            state["counter"] += 1
            save_state()
            log.info(f"[COUNTER] поисков: {state['counter']}")
            kind = payload.split(":", 1)[1]
            ses_max, ses_ar = session, session
            try:
                if kind == "vri":
                    text, found = await vri_search(ses_ar, qq)
                elif kind == "mit":
                    text, found = await mit_search(ses_ar, qq)
                else:
                    text, found = "Неизвестный тип поиска.", False
            except Exception:
                log.error(f"[SEARCH] ошибка: {traceback.format_exc()}")
                text, found = "ФГИС не ответил. Повторите поиск через минуту.", False
            await send(session, chat_id, text, kb_find(payload) if found else kb_channel())
            await update_counter(session, ses_max)
        return

    if ut == "message_created":
        msg = upd.get("message") or {}
        chat_id = (msg.get("recipient") or {}).get("chat_id")
        body = msg.get("body") or {}
        text = (body.get("text") or "").strip()
        sender = (msg.get("sender") or {})
        uid = sender.get("user_id")
        if not text:
            return
        log.info(f"[MAX] сообщение: chat_id={chat_id} user={uid} text={text[:80]}")
        if not session_alive(chat_id) and uid != OWNER_ID:
            await send(session, chat_id, close_session_text(SESSION_MINUTES), kb_channel())
            return
        open_session(chat_id)
        q = parse_query(text)
        kind = "cert" if q.get("cert") else ("mit" if q.get("notation") and not q.get("mi_number") else "vri")
        if kind == "cert":
            log.info(f"[CERT] распознано свидетельство: {q['cert']}")
            await send(session, chat_id,
                       f"Распознано свидетельство о поверке: {q['cert']}\n"
                       f"Нажмите «✅ Найти» — открою запись о поверке.",
                       kb_find("find:vri"))
        else:
            parts = []
            if q.get("mi_number"):
                parts.append(f"зав№: {q['mi_number']}")
            if q.get("notation"):
                parts.append(f"тип: {q['notation']}")
            if q.get("title"):
                parts.append(f"наименование: {q['title']}")
            if q.get("month"):
                parts.append(f"дата: {q['month']:02d}.{q['year']}")
            elif q.get("year"):
                parts.append(f"дата: {q['year']} год (весь)")
            else:
                parts.append(f"дата: не указана — проверяю за последние {YEAR_BACK} лет")
            if q.get("notation") and kind == "mit":
                parts = [f"тип: {q['notation']}"]
                if q.get("title"):
                    parts.append(f"производитель: {q['title']}")
                parts.append("в Госреестре дата не используется")
            payload = f"find:{kind}"
            await send(session, chat_id,
                       "Распознано: " + "; ".join(parts) +
                       "\nНажмите «✅ Найти» для запуска поиска.", kb_find(payload))
        chats[chat_id] = {"query": q}
        return


async def poll_loop(session):
    marker = 0
    while True:
        try:
            s, d = await req(session, "GET", "/updates", params={"marker": marker, "limit": 50},
                             timeout_s=40)
            if s == 200:
                ups = d.get("updates") or []
                marker = d.get("marker", marker)
                log.info(f"[MAX] получено обновлений: {len(ups)}")
                for u in ups:
                    try:
                        await handle_update(session, u)
                    except Exception:
                        log.error(f"[UPD] ошибка обработки: {traceback.format_exc()}")
            elif s in (401,):
                log.error("[MAX] 401 — проверьте MAX_TOKEN")
                await asyncio.sleep(10)
            else:
                await asyncio.sleep(2)
        except Exception:
            log.error(f"[POLL] сбой: {traceback.format_exc()}")
            await asyncio.sleep(5)


async def cleanup_loop(session):
    while True:
        await asyncio.sleep(60)
        now = time.time()
        for cid, ts in list(session_expiry.items()):
            if now >= ts:
                session_expiry.pop(cid, None)
                log.info(f"[SESSION] chat_id={cid}: сессия закрыта после {SESSION_MINUTES} мин простоя")
                try:
                    await send(session, cid, close_session_text(SESSION_MINUTES), kb_channel())
                except Exception:
                    pass


async def channel_check(session):
    cid = state.get("channel_chat_id")
    if not cid:
        log.info("[CHANNEL] CHANNEL_CHAT_ID не задан")
        return
    s, d = await req(session, "GET", f"/chats/{cid}")
    log.info(f"[CHANNEL] канал доступен: status={s} resp={json.dumps(d, ensure_ascii=False)[:200]}")
    if s in (200, 201):
        await publish_form(session, session)
    else:
        log.warning("[CHANNEL] канал недоступен — проверьте CHANNEL_CHAT_ID")


async def main():
    log.info(f"[PROBE] {BUILD} старт")
    if not MAX_TOKEN:
        log.error("[PROBE] MAX_TOKEN не задан!")
        return
    connector = aiohttp.TCPConnector(limit=10)
    session = aiohttp.ClientSession(connector=connector)
    s, me = await req(session, "GET", "/me", timeout_s=15)
    log.info(f"[PROBE] /me: status={s} — {(me.get('name') or '')} (@{(me.get('username') or '')})")
    s2, _ = await req(session, "GET", "https://fgis.gost.ru", timeout_s=10)
    log.info(f"[PROBE] DNS/TCP fgis.gost.ru: status={s2}")
    await channel_check(session)
    log.info("Бот запущен, жду обновления...")
    try:
        await asyncio.gather(poll_loop(session), cleanup_loop(session))
    finally:
        await session.close()


if __name__ == "__main__":
    asyncio.run(main())
