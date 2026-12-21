# -*- coding: utf-8 -*-
"""Бот «Сведения о поверке СИ в АРШИН» — MAX Bot API + ФГИС «АРШИН».
BUILD 2026-12-21-8
Аутентификация MAX: заголовок Authorization (access_token в query объявлен устаревшим).
"""
import asyncio
import json
import logging
import os
import re
import time
from collections import OrderedDict, deque

import aiohttp

BUILD = "BUILD 2026-12-21-8"
MAX_API = "https://botapi.max.ru"
FGIS = "https://fgis.gost.ru/fundmetrology"
TOKEN = (os.getenv("MAX_TOKEN") or "").strip()
CHANNEL_CHAT_ID = (os.getenv("CHANNEL_CHAT_ID") or "").strip()
CHANNEL_FORM_MID = (os.getenv("CHANNEL_FORM_MID") or "").strip()
DATA_DIR = (os.getenv("DATA_DIR") or "/app/data").rstrip("/")
BACK_LINK = "https://max.ru/channel_metrology_ru"
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36")

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

# ─────────────────────────── утилиты ────────────────────────────

def trim(text, limit=4000):
    if len(text) <= limit:
        return text
    cut = text[:limit]
    nl = cut.rfind("\n")
    if nl > limit - 400:
        cut = cut[:nl]
    return cut + "\n…"

def fmt_iso(s):
    m = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", (s or "").strip())
    if m:
        return f"{m.group(3)}.{m.group(2)}.{m.group(1)}"
    return s or ""

def clean_num(s):
    return re.sub(r"[^\w/.\-]+", "", (s or "").strip())

def notations(t):
    """Варианты написания обозначения типа."""
    t = (t or "").strip()
    out, seen = [], set()
    def add(x):
        x = x.strip()
        if x and x not in seen:
            seen.add(x); out.append(x)
    add(t); add(t.upper())
    ns = t.replace(" ", ""); nsu = ns.upper()
    add(ns); add(nsu)
    add(t.replace(" ", "-")); add(t.replace(" ", "-").upper())
    add(t.replace("-", " ")); add(t.replace("-", " ").upper())
    return out

# ─────────────────────────── парсер запроса ─────────────────────

NOUNS = (
    "весы", "манометр", "вакуумметр", "напоромер", "тягомер", "термометр",
    "термопреобразователь", "счётчик", "счетчик", "вольтметр", "амперметр",
    "омметр", "мультиметр", "мегаомметр", "осциллограф", "калибратор",
    "частотомер", "расходомер", "уровнемер", "датчик", "преобразователь",
    "регистратор", "гиря", "гирь", "линейка", "штангенциркуль", "микрометр",
    "нивелир", "теодолит", "тахеометр", "рулетка", "секундомер", "барометр",
    "гигрометр", "психрометр", "анемометр", "термогигрометр", "иономер",
    "спектрофотометр", "хроматограф", "тензодатчик", "прибор", "сигнализатор",
    "газоанализатор", "влагомер", "плотномер", "анализатор", "микроскоп",
    "люксметр", "колориметр", "стенд", "источник", "нагрузка", "фотометр",
    "маност", "дилатометр", "кассет", "хромел", "высот", "шумомер",
)
COMPANY_HINTS = (
    "ооо", "ао ", "пао", "зао", "фбу", "фгуп", "нпп", "нпо", "цсм", "ниии",
    "купол", "элемер", "метлер", "толедо", "шириус", "петролайн", "ит", "риии",
)
MONTHS_RU = {1: "январь", 2: "февраль", 3: "март", 4: "апрель", 5: "май",
             6: "июнь", 7: "июль", 8: "август", 9: "сентябрь",
             10: "октябрь", 11: "ноябрь", 12: "декабрь"}

def _last_day(y, m):
    import calendar
    return calendar.monthrange(y, m)[1]

def parse_date(tok):
    """tok → (метка, start_iso, end_iso) или None."""
    tok = tok.strip()
    if re.fullmatch(r"(19[5-9]\d|20[0-4]\d)", tok):
        return (f"{tok} год (весь)", f"{tok}-01-01", f"{tok}-12-31")
    m = re.fullmatch(r"(\d{1,2})[.\-/](\d{4})", tok)
    if m:
        mo, y = int(m.group(1)), int(m.group(2))
        if 1 <= mo <= 12 and 1950 <= y <= 2099:
            return (f"{MONTHS_RU[mo]} {y}", f"{y}-{mo:02d}-01", f"{y}-{mo:02d}-{_last_day(y, mo):02d}")
    m = re.fullmatch(r"(\d{1,2})[.\-/](\d{1,2})[.\-/](\d{4})", tok)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            import datetime
            datetime.date(y, mo, d)
        except ValueError:
            return None
        iso = f"{y}-{mo:02d}-{d:02d}"
        return (tok, iso, iso)
    return None

def has_letters_digits(tok):
    return bool(re.search(r"[А-Яа-яЁёA-Za-z]", tok)) and bool(re.search(r"\d", tok))

def parse_query(text):
    f = OrderedDict([("зав№", ""), ("тип", ""), ("наименование", ""),
                     ("производитель", ""), ("дата", None), ("год выпуска", "")])
    parts = [p.strip() for p in re.split(r"[,;\n]", text or "") if p.strip()]
    for tok in parts:
        low = tok.lower()
        if low.startswith("год выпуска"):
            y = re.search(r"\d{4}", tok)
            if y:
                f["год выпуска"] = y.group(0)
            continue
        d = parse_date(tok)
        if d:
            if not f["дата"]:
                f["дата"] = {"label": d[0], "start": d[1], "end": d[2]}
            continue
        if re.fullmatch(r"\d{3,}", tok):
            if not f["зав№"]:
                f["зав№"] = tok
            continue
        if re.fullmatch(r"\d+", tok):
            if not f["зав№"]:
                f["зав№"] = tok
            continue
        if any(h in low for h in COMPANY_HINTS):
            if not f["производитель"]:
                f["производитель"] = tok
            continue
        if any(n in low for n in NOUNS):
            if not f["наименование"]:
                f["наименование"] = tok
            continue
        if has_letters_digits(tok):
            if not f["тип"]:
                f["тип"] = tok
            continue
        if re.fullmatch(r"[А-Яа-яЁёA-Za-z\- ]{2,8}", tok):
            if not f["тип"]:
                f["тип"] = tok
                continue
        if not f["наименование"]:
            f["наименование"] = tok
        elif not f["тип"]:
            f["тип"] = tok
    if f["год выпуска"] and not f["дата"]:
        f["дата"] = {"label": f"{f['год выпуска']} год (весь)",
                     "start": f"{f['год выпуска']}-01-01",
                     "end": f"{f['год выпуска']}-12-31"}
    return f

CERT_RE = re.compile(
    r"С\s*[-–—]\s*([А-ЯЁA-Z]{1,6})\s*/\s*(\d{2}[.\-]\d{2}[.\-]\d{4})\s*/\s*(\d{6,})",
    re.IGNORECASE)

def recognize_cert(text):
    m = CERT_RE.search(text or "")
    if not m:
        return None
    return {"docnum": f"С-{m.group(1)}/{m.group(2)}/{m.group(3)}",
            "num": m.group(3), "date": m.group(2)}

# ─────────────────────────── HTTP ───────────────────────────────

async def req(session, method, path, *, params=None, json_body=None):
    for attempt in range(4):
        try:
            async with session.request(method, path, params=params,
                                       json=json_body) as r:
                status = r.status
                try:
                    body = await r.text()
                except Exception:
                    body = ""
                if status in (502, 503, 504) and attempt < 3:
                    await asyncio.sleep(1.5 * (attempt + 1))
                    continue
                return status, body
        except (asyncio.TimeoutError, aiohttp.ClientError, OSError) as e:
            if attempt < 3:
                await asyncio.sleep(1.0 + attempt)
                continue
            return 0, repr(e)
    return 0, "unreachable"

def mk_sessions():
    ses_max = aiohttp.ClientSession(
        base_url=MAX_API,
        timeout=aiohttp.ClientTimeout(total=40),
        headers={"Authorization": f"Bearer {TOKEN}",
                 "Content-Type": "application/json",
                 "Accept": "application/json"})
    ses_ar = aiohttp.ClientSession(
        base_url=FGIS,
        timeout=aiohttp.ClientTimeout(total=35),
        headers={"User-Agent": UA, "Accept": "application/json",
                 "Accept-Language": "ru-RU,ru;q=0.9"})
    return ses_max, ses_ar

# ─────────────────────────── MAX: отправка ──────────────────────

def buttons_row(cb_payload):
    return [{"type": "callback", "text": "✅ Найти", "payload": cb_payload},
            {"type": "link", "text": "Назад", "url": BACK_LINK}]

HELP_TEXT = (
    "👋 Это бот поиска сведений о поверке СИ в ФГИС «АРШИН» и типов СИ в Госреестре.\n\n"
    "Пришлите запрос через запятую: зав. №, тип, наименование, производитель, год/дата.\n"
    "Примеры:\n"
    "• 10313157, РМТ 79, 2024\n"
    "• Весы, ВВС, 2026\n"
    "• 12222, манометр, 10.2025\n\n"
    "По номеру свидетельства (С-ВСП/16-08-2024/363438522) бот сразу выдаст запись.\n\n"
    "Совет: по зав. № надёжный поиск — вместе с годом поверки.")

async def send_message(ses, chat_id, text, buttons=None):
    payload = {"text": trim(text)}
    if buttons:
        payload["attachments"] = [{"type": "inline_keyboard",
                                   "payload": {"buttons": [buttons]}}]
    status, body = await req(ses, "POST", "/messages",
                             params={"chat_id": str(chat_id)},
                             json_body=payload)
    if status != 200:
        log.error(f"[MAX] send: status={status} body={body[:200]}")
        return None
    try:
        return json.loads(body).get("message", {}).get("body", {}).get("mid")
    except Exception:
        return None

async def edit_message(ses, chat_id, mid, text):
    status, body = await req(ses, "PATCH", "/messages",
                             params={"chat_id": str(chat_id),
                                     "message_id": mid},
                             json_body={"text": trim(text)})
    return status == 200

async def answer_callback(ses, callback_id, text="✅ Принято, ищу"):
    if not callback_id:
        return True
    variants = [
        {"notification": {"text": text}},
        {"notification": text},
        {"message": {"text": text}},
    ]
    last = None
    for v in variants:
        status, body = await req(ses, "POST", "/answers",
                                 params={"callback_id": callback_id},
                                 json_body=v)
        if status == 200:
            return True
        last = (status, body)
    if last:
        log.warning(f"[MAX] answer не прошёл: status={last[0]} body={last[1][:150]}")
    return False

# ─────────────────────────── карточки ───────────────────────────

def vri_card(it):
    vri_id = (it.get("vri_id") or "").strip()
    num = vri_id.replace("-", "") if "-" in vri_id else vri_id
    link = f"{FGIS}/cm/results/{vri_id}" if vri_id else ""
    doc = it.get("result_docnum") or "-"
    lines = ["✅ Поверка действительна" if it.get("applicability") else "⚠️ Запись о поверке"]
    lines.append(f"Свидетельство: {doc}")
    lines.append(f"Тип: {it.get('mit_notation') or '-'} (№ Госреестра {it.get('mit_number') or '-'})")
    lines.append(f"Наименование: {it.get('mit_title') or '-'}")
    if it.get("mi_modification") and it.get("mi_modification") != "Нет модификации":
        lines.append(f"Модификация: {it['mi_modification']}")
    lines.append(f"Зав. №: {clean_num(it.get('mi_number')) or '-'}")
    lines.append(f"Кто поверил: {it.get('org_title') or '-'}")
    lines.append(f"Дата поверки: {fmt_iso(it.get('verification_date')) or '-'}")
    lines.append(f"Действительно до: {fmt_iso(it.get('valid_date')) or '-'}")
    if link:
        lines.append(f"🔗 Запись о поверке: {link}")
    return "\n".join(lines)

def mit_card(it):
    num = it.get("number") or "-"
    lines = ["🏛 Госреестр СИ",
             f"№ Госреестра: {num}",
             f"Наименование: {it.get('title') or '-'}",
             f"Обозначение типа: {it.get('notation') or '-'}",
             f"Производитель: {it.get('manufacturers') or '-'}",
             f"Действителен до: {fmt_iso(it.get('valid_to')) or '-'}",
             f"🔗 Карточка типа: {FGIS}/cm/er/it/{num}"]
    return "\n".join(lines)

def results_text(count, items, maker, mode):
    head = f"🔎 Найдено записей: {count} (показаны первые {min(10, len(items))})\n\n" if count > len(items) else f"🔎 Найдено записей: {count}\n\n"
    cards = [maker(x) for x in items[:10]]
    return trim(head + "\n\n".join(cards))

def cert_text(c):
    return ("🔗 Найдена запись по номеру свидетельства:\n"
            f"📄 № свидетельства: {c['docnum']}\n"
            f"📅 Дата поверки: {c['date']}\n"
            f"🔗 Запись о поверке: {FGIS}/cm/results/1-{c['num']}")

# ─────────────────────────── поиск АРШИН ────────────────────────

ARSHIN_LOCK = asyncio.Lock()
LAST_REQ = [0.0]

async def arshin_get(ses, path, params):
    async with ARSHIN_LOCK:
        wait = 0.6 - (time.monotonic() - LAST_REQ[0])
        if wait > 0:
            await asyncio.sleep(wait)
        status, body = await req(ses, "GET", path, params=params)
        LAST_REQ[0] = time.monotonic()
    log.info(f"[ARSHIN] GET {path} {params}")
    log.info(f"[ARSHIN] status={status}")
    log.info(f"[ARSHIN] BODY: {body[:1200]}")
    if status != 200:
        return None
    try:
        return json.loads(body).get("result", {})
    except Exception:
        return None

async def vri_cascade(ses, f):
    dates = f.get("дата")
    d_params = {}
    if dates:
        d_params = {"verification_date_start": dates["start"],
                    "verification_date_end": dates["end"]}
    base = {}
    if f["зав№"]:
        base["mi_number"] = f["зав№"]
    steps = []
    if f["зав№"] and f["тип"]:
        for v in notations(f["тип"]):
            steps.append({"mi_number": f["зав№"], "mit_notation": v})
    if f["зав№"] and not f["тип"]:
        steps.append({"mi_number": f["зав№"]})
    if f["тип"]:
        for v in notations(f["тип"]):
            steps.append({"mit_notation": v})
    if f["наименование"]:
        steps.append({"search": f["наименование"]})
    if f["тип"]:
        steps.append({"search": f["тип"]})
    if f["зав№"]:
        steps.append({"search": f["зав№"]})
    if dates:
        steps.append(dict(d_params))
    if not steps:
        return "Пришлите хотя бы один признак: зав. №, тип, наименование или год поверки."
    for st in steps:
        params = {"rows": 20}
        params.update(st)
        if dates:
            params.update(d_params)
        res = await arshin_get(ses, "/eapi/vri", params)
        if res is None:
            continue
        items = res.get("items") or []
        if items:
            return results_text(res.get("count", len(items)), items, vri_card, "vri")
        if not dates and st.get("dates-only"):
            pass
    if f["зав№"] and not dates:
        return (f"Записей с зав. № {f['зав№']} не найдено.\n"
                "💡 Добавьте год поверки — по номеру без периода АРШИН ищет неустойчиво.")
    return "По запросу ничего не найдено. Проверьте написание типа и номер."

async def mit_cascade(ses, f):
    searches = []
    if f["тип"]:
        for v in notations(f["тип"]):
            searches.append(v)
    if f["наименование"]:
        searches.append(f["наименование"])
    if f["производитель"] and not f["тип"]:
        searches.append(f["производитель"])
    if not searches:
        return "Укажите обозначение типа (например, РМТ) или наименование СИ."
    noun_low = (f["наименование"] or "").lower()
    for s in searches:
        res = await arshin_get(ses, "/eapi/mit", {"rows": 20, "search": s})
        if res is None:
            continue
        items = res.get("items") or []
        if items and noun_low:
            flt = [i for i in items
                   if noun_low in ((i.get("title", "") + " " + i.get("notation", "")).lower())]
            if flt:
                items = flt
        if items:
            return results_text(res.get("count", len(items)), items, mit_card, "mit")
    return "В Госреестре ничего не найдено. Попробуйте только обозначение типа."

# ─────────────────────────── счётчик канала ─────────────────────

class Counter:
    def __init__(self):
        self.count = 0
        self.form_mid = None
        self.warned = False
        try:
            with open(os.path.join(DATA_DIR, "counter.json"), encoding="utf-8") as fh:
                data = json.load(fh)
            self.count = int(data.get("count") or 0)
            self.form_mid = data.get("form_mid") or None
        except Exception:
            pass

    def save(self):
        try:
            os.makedirs(DATA_DIR, exist_ok=True)
            with open(os.path.join(DATA_DIR, "counter.json"), "w", encoding="utf-8") as fh:
                json.dump({"count": self.count, "form_mid": self.form_mid}, fh)
        except Exception:
            pass

    def form_text(self):
        return ("📊 Сведения о поверке СИ в АРШИН\n"
                f"Обращений к боту: {self.count}\n\n"
                "Пришлите боту в личный чат данные СИ (зав. №, тип, год) — он проверит "
                "поверку в ФГИС «АРШИН» и покажет карточку.\n"
                "https://max.ru/channel_metrology_ru")

    async def bump(self, ses):
        self.count += 1
        self.save()
        if self.form_mid:
            ok = await edit_message(ses, CHANNEL_CHAT_ID, self.form_mid, self.form_text())
            if not ok:
                self._warn("не обновляется")
            return
        await self.publish(ses)

    async def publish(self, ses):
        status, body = await req(ses, "POST", "/messages",
                                 params={"chat_id": CHANNEL_CHAT_ID},
                                 json_body={"text": self.form_text()})
        if status == 200:
            try:
                self.form_mid = json.loads(body).get("message", {}).get("body", {}).get("mid")
            except Exception:
                self.form_mid = None
            self.save()
            log.info(f"[CHANNEL] форма опубликована: mid={self.form_mid} счётчик={self.count}")
        else:
            log.error(f"[CHANNEL] ошибка публикации: status={status} body={body[:200]} "
                      "(проверьте права бота на канал: публикация и редактирование сообщений)")

    def _warn(self, what):
        if not self.warned:
            self.warned = True
            log.warning(f"[CHANNEL] счётчик {what}: chat_id={CHANNEL_CHAT_ID}, "
                        f"form_mid={self.form_mid}. Задайте CHANNEL_CHAT_ID в Bothhost — "
                        "бот опубликует форму и запомнит её.")

async def channel_startup(ses, counter):
    if not CHANNEL_CHAT_ID:
        log.warning("[CHANNEL] CHANNEL_CHAT_ID не задан — счётчик отключён")
        return
    form_mid = CHANNEL_FORM_MID
    if form_mid:
        counter.form_mid = form_mid
        log.info(f"[CHANNEL] форма задана переменной: mid={form_mid}")
    else:
        status, body = await req(ses, "GET", "/messages",
                                 params={"chat_id": CHANNEL_CHAT_ID,
                                         "forward_limit": 30})
        if status != 200:
            log.warning(f"[CHANNEL] скан канала: status={status} body={body[:150]}")
        else:
            try:
                msgs = json.loads(body).get("messages", [])
            except Exception:
                msgs = []
            for m in reversed(msgs):
                b = m.get("body") or {}
                text = b.get("text") or ""
                if "Обращений к боту" in text:
                    counter.form_mid = b.get("mid")
                    mm = re.search(r"Обращений к боту:\s*(\d+)", text)
                    if mm:
                        counter.count = max(counter.count, int(mm.group(1)))
                    break
        if counter.form_mid:
            log.info(f"[CHANNEL] форма найдена в канале: mid={counter.form_mid} счётчик={counter.count}")
        else:
            log.info("[CHANNEL] форма в канале не найдена — бот опубликует новую при первом обращении")
    log.info(f"[CHANNEL] итог старта: form_mid={counter.form_mid or '(пусто)'} счётчик={counter.count}")

# ─────────────────────────── состояние чатов ────────────────────

CHAT_MODE = {}
STORE = OrderedDict()
STORE_ORDER = deque(maxlen=300)
SEEN = deque(maxlen=500)

# ─────────────────────────── обработчики ────────────────────────

async def handle_message(ses_max, ses_ar, counter, chat_id, text, mid, chat_type):
    if chat_type and chat_type != "dialog":
        return
    low = (text or "").strip().lower()
    if low in ("/start", "start", "старт", "/help", "помощь", "помоги"):
        CHAT_MODE[chat_id] = CHAT_MODE.get(chat_id, "vri")
        await send_message(ses_max, chat_id, HELP_TEXT,
                           [{"type": "callback", "text": "🔎 Поверка (АРШИН)", "payload": "mode:vri"},
                            {"type": "callback", "text": "🏛 Госреестр СИ", "payload": "mode:mit"}])
        return
    cert = recognize_cert(text)
    if cert:
        log.info(f"[CERT] распознан номер свидетельства: {cert['docnum']}")
        await counter.bump(ses_max)
        await send_message(ses_max, chat_id, cert_text(cert) +
                           "\n\nЕсли ссылка не откроется — пришлите зав. № и год, найдём по базе.")
        return
    if not re.search(r"[А-Яа-яЁёA-Za-z0-9]", text or ""):
        return
    f = parse_query(text)
    label = "; ".join(f"{k}: {v['label'] if isinstance(v, dict) else v}"
                      for k, v in f.items()
                      if (v.get("label") if isinstance(v, dict) else v))
    if not label:
        label = "признаков не найдено"
    STORE[mid] = {"fields": f, "mode": CHAT_MODE.get(chat_id, "vri")}
    STORE_ORDER.append(mid)
    if len(STORE) > 300:
        for k in list(STORE)[:100]:
            STORE.pop(k, None)
    mode_name = "Поверка (АРШИН)" if CHAT_MODE.get(chat_id, "vri") == "vri" else "Госреестр СИ"
    await send_message(
        ses_max, chat_id,
        f"Распознано ({mode_name}): {label}\nНажмите «✅ Найти» для запуска поиска.",
        buttons_row(f"find:{mid}"))

async def handle_callback(ses_max, ses_ar, counter, callback_id, payload,
                          chat_id, message):
    if payload and payload.startswith("find:"):
        await answer_callback(ses_max, callback_id)
        ref = payload[5:]
        entry = STORE.get(ref)
        if not entry:
            await send_message(ses_max, chat_id,
                               "Запрос не найден — пришлите данные ещё раз.")
            return
        f = entry["fields"]
        mode = entry.get("mode") or CHAT_MODE.get(chat_id, "vri")
        await counter.bump(ses_max)
        if mode == "vri":
            text = await vri_cascade(ses_ar, f)
        else:
            text = await mit_cascade(ses_ar, f)
        mid = await send_message(ses_max, chat_id, text, buttons_row(f"find:{ref}"))
        log.info(f"[MAX] ответ: длина текста {len(text)}")
        return
    if payload in ("mode:vri", "mode:mit"):
        await answer_callback(ses_max, callback_id)
        CHAT_MODE[chat_id] = payload.split(":")[1]
        name = "Поверка (АРШИН)" if CHAT_MODE[chat_id] == "vri" else "Госреестр СИ"
        await send_message(ses_max, chat_id,
                           f"Режим: {name}.\n{HELP_TEXT}",
                           [{"type": "callback", "text": "🔎 Поверка (АРШИН)", "payload": "mode:vri"},
                            {"type": "callback", "text": "🏛 Госреестр СИ", "payload": "mode:mit"}])
        return
    if payload:
        await answer_callback(ses_max, callback_id)

# ─────────────────────────── полл ───────────────────────────────

async def poll_loop(ses_max, ses_ar, counter):
    marker = 0
    while True:
        params = {"time": int(time.time())}
        if marker:
            params["marker"] = marker
        status, body = await req(ses_max, "GET", "/updates", params=params)
        if status != 200:
            log.warning(f"[MAX] /updates: status={status} body={body[:150]}")
            await asyncio.sleep(3)
            continue
        try:
            data = json.loads(body)
        except Exception:
            await asyncio.sleep(3)
            continue
        marker = data.get("marker", marker)
        updates = data.get("updates") or []
        log.info(f"[MAX] получено обновлений: {len(updates)}")
        for upd in updates:
            uid = upd.get("update_id")
            if uid in SEEN:
                continue
            SEEN.append(uid)
            try:
                ut = upd.get("update_type")
                if ut == "message_created":
                    msg = upd.get("message") or {}
                    rec = msg.get("recipient") or {}
                    b = msg.get("body") or {}
                    await handle_message(ses_max, ses_ar, counter,
                                         rec.get("chat_id"), b.get("text") or "",
                                         b.get("mid"), rec.get("chat_type"))
                elif ut == "message_callback":
                    cb = upd.get("callback") or {}
                    msg = upd.get("message") or {}
                    rec = msg.get("recipient") or {}
                    log.info(f"[MAX] нажата кнопка: payload={cb.get('payload')!r} chat_id={rec.get('chat_id')}")
                    await handle_callback(ses_max, ses_ar, counter,
                                          cb.get("callback_id"), cb.get("payload"),
                                          rec.get("chat_id"), msg)
                elif ut == "bot_started":
                    chat_id = upd.get("chat_id")
                    payload = upd.get("payload")
                    log.info(f"[MAX] bot_started: chat_id={chat_id} payload={payload!r}")
                    if payload in ("vri", "mit"):
                        CHAT_MODE[chat_id] = payload
                    else:
                        CHAT_MODE.setdefault(chat_id, "vri")
                    await send_message(ses_max, chat_id, HELP_TEXT,
                                       [{"type": "callback", "text": "🔎 Поверка (АРШИН)", "payload": "mode:vri"},
                                        {"type": "callback", "text": "🏛 Госреестр СИ", "payload": "mode:mit"}])
            except Exception as e:
                import traceback
                log.error("[MAX] обработка обновления упала:\n" + traceback.format_exc())

# ─────────────────────────── старт ──────────────────────────────

async def main():
    log.info(f"[PROBE] {BUILD} старт")
    if not TOKEN:
        log.error("[PROBE] MAX_TOKEN не задан — запуск невозможен")
        return
    ses_max, ses_ar = mk_sessions()
    counter = Counter()
    try:
        status, body = await req(ses_max, "GET", "/me")
        log.info(f"[PROBE] /me: status={status} body={body[:200]}")
        if status != 200:
            log.error("[PROBE] токен невалиден или сервер недоступен — проверьте MAX_TOKEN")
            await ses_max.close()
            await ses_ar.close()
            return
        status, body = await req(ses_max, "GET", "/updates",
                                 params={"marker": 0, "time": 0})
        log.info(f"[PROBE] /updates: status={status} body={body[:300]}")
        try:
            marker = json.loads(body).get("marker", 0)
        except Exception:
            marker = 0
        await channel_startup(ses_max, counter)
        await poll_loop(ses_max, ses_ar, counter)
    except Exception:
        import traceback
        log.error("[PROBE] старт упал:\n" + traceback.format_exc())
    finally:
        await ses_max.close()
        await ses_ar.close()

if __name__ == "__main__":
    asyncio.run(main())
