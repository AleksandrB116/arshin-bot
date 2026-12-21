# -*- coding: utf-8 -*-
"""
ARSHIN MAX Bot — BUILD 2026-12-21-7
Бот «Сведения о поверке СИ в АРШИН» для платформы MAX.
Поиск поверок (VRI) и типов СИ (Госреестр, MIT) через ФГИС «АРШИН».
Распознавание номера свидетельства, счётчик обращений в канале.
"""

import asyncio
import json
import logging
import os
import re
import time
import traceback
from datetime import datetime, timedelta
from urllib.parse import urlencode

import aiohttp

# ---------------------------------------------------------------- лог
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s,%(f)03d INFO %(message)s".replace("%(f)03d", "%03d"),
                    datefmt="%Y-%m-%d %H:%M:%S")
logging.Formatter.converter = None
logging.Formatter.formatTime = None
log = logging.getLogger("app")

BUILD = "2026-12-21-7"

TOKEN = os.getenv("MAX_TOKEN") or os.getenv("AUTH_TOKEN") or ""
CHANNEL_CHAT_ID = os.getenv("CHANNEL_CHAT_ID", "")
CHANNEL_FORM_MID = os.getenv("CHANNEL_FORM_MID", "")
DATA_DIR = os.getenv("DATA_DIR", "/app/data")

BASE = "https://botapi.max.ru"
ARSHIN = "https://fgis.gost.ru/fundmetrology/eapi"

# ---------------------------------------------------------------- состояние
ST = {
    "counter": 0,            # счётчик обращений
    "form_mid": None,        # mid закреплённой формы в канале
    "warned_no_channel": False,
    "form_restored": False,
}

PENDING = {}      # mid формы -> поля распознанного запроса
LAST_FIND = {}    # chat_id -> ts последнего поиска (антидабл)

THROTTLE = 0.6    # троттлинг между запросами к ФГИС
_last_req = [0.0]


# ================================================================ HTTP
async def req(session, method, path, params=None, json_body=None, base=BASE):
    """Универсальный HTTP с ретраем 5xx и логом. Возвращает (status, text)."""
    # троттлинг только для ФГИС
    if base == ARSHIN:
        dt = time.monotonic() - _last_req[0]
        if dt < THROTTLE:
            await asyncio.sleep(THROTTLE - dt)
        _last_req[0] = time.monotonic()

    url = base + path
    p = dict(params or {})
    if base == BASE and TOKEN:
        p.setdefault("access_token", TOKEN)

    headers = {
        "User-Agent": "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/126.0 Safari/537.36",
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "ru-RU,ru;q=0.9",
    }
    if json_body is not None:
        headers["Content-Type"] = "application/json"

    attempt = 0
    while True:
        attempt += 1
        try:
            async with session.request(
                    method, url, params=p,
                    json=json_body if json_body is not None else None,
                    headers=headers, timeout=aiohttp.ClientTimeout(total=30)) as r:
                text = await r.text(errors="replace")
                status = r.status
        except asyncio.TimeoutError:
            status, text = 0, ""
        except Exception as e:
            status, text = 0, str(e)

        if status in (502, 503, 504) and attempt <= 3:
            await asyncio.sleep(1.5 * attempt)
            continue
        return status, text


# ================================================================ MAX API
async def me(session):
    return await req(session, "GET", "/me")


async def get_updates(session, mark, ts):
    return await req(session, "GET", "/updates",
                     params={"mark": mark, "time": ts})


async def answer_callback(session, callback_id):
    """Ответ на нажатие кнопки. callback_id — в query, тело — notification."""
    if not callback_id:
        return
    status, body = await req(session, "POST", "/answers",
                             params={"callback_id": callback_id},
                             json_body={"notification": "✅ Принято, ищу"})
    if status != 200:
        # фолбэк: message-формат
        status, body = await req(session, "POST", "/answers",
                                 params={"callback_id": callback_id},
                                 json_body={"message": {"text": "✅ Принято, ищу"}})
        if status != 200:
            log.warning(f"[MAX] answer не прошёл: status={status} body={body[:120]}")


async def send_raw(session, chat_id, text, buttons=None, mark=None):
    """Отправка сообщения. text обрезается до 4000 символов."""
    body = {"text": (text or "")[:4000]}
    if buttons:
        body["attachments"] = [{"type": "inline_keyboard",
                                "payload": {"buttons": buttons}}]
    params = {"chat_id": chat_id}
    if mark is not None:
        params["mark"] = mark
    status, resp = await req(session, "POST", "/messages",
                             params=params, json_body=body)
    if status != 200:
        log.error(f"[MAX] send не прошёл: status={status} body={resp[:200]}")
        return None
    try:
        return json.loads(resp).get("message", {}).get("body", {}).get("mid")
    except Exception:
        return None


async def edit_message(session, mid, text):
    """Редактирование сообщения (PATCH /messages)."""
    params = {"message_id": mid}
    status, resp = await req(session, "PATCH", "/messages",
                             params=params,
                             json_body={"text": (text or "")[:4000]})
    if status != 200:
        log.error(f"[CHANNEL] редактирование формы не прошло: "
                  f"status={status} body={resp[:200]}")
        return False
    return True


# ================================================================ ФГИС АРШИН
async def arshin(session, endpoint, params):
    p = dict(params)
    p.setdefault("rows", 20)
    qs = urlencode(p, quote_via=lambda *a, **k: a[0])
    q = urlencode(p)
    log.info(f"[ARSHIN] GET /eapi/{endpoint} {p}")
    status, body = await req(session, "GET", f"/{endpoint}" if not endpoint.startswith("/") else endpoint,
                             params=p, base=ARSHIN)
    log.info(f"[ARSHIN] status={status}")
    log.info(f"[ARSHIN] BODY: {body[:1200]}")
    if status != 200:
        return None
    try:
        return json.loads(body).get("result", {})
    except Exception:
        return None


def vri_to_card(it):
    """Карточка записи о поверке."""
    doc = it.get("result_docnum", "")
    vid = it.get("vri_id", "")
    link = f"https://fgis.gost.ru/fundmetrology/cm/results/{vid}" if vid else None
    lines = [
        f"✅ {it.get('mit_notation') or it.get('mit_title', '')} № {it.get('mi_number', '')}",
        f"Зав. №: {it.get('mi_number', '-')}",
        f"Тип: {it.get('mit_notation', '-')}",
        f"Наименование: {it.get('mit_title', '-')}",
        f"Госреестр: № {it.get('mit_number', '-')}",
        f"Поверитель: {it.get('org_title', '-')}",
        f"Поверка: {it.get('verification_date', '-')}",
        f"Действует до: {it.get('valid_date', '-')}",
        f"Свидетельство: {doc or '-'}",
    ]
    if link:
        lines.append(f"🔗 [Запись о поверке]({link})")
    return "\n".join(lines), doc


def mit_to_card(it):
    """Карточка типа СИ из Госреестра — реальные поля ФГИС."""
    num = it.get("number", "")
    link = f"https://fgis.gost.ru/fundmetrology/cm/er/it/{num}" if num else None
    vt = (it.get("valid_to") or "")
    status = "действует" if (not vt or vt >= datetime.utcnow().strftime("%Y-%m-%d")) else f"действие до {vt}"
    lines = [
        f"📌 {it.get('notation') or num}",
        f"№ Госреестра: {num}",
        f"Наименование: {it.get('title', '-')}",
        f"Обозначение: {it.get('notation', '-')}",
        f"Производитель: {it.get('manufacturers', '-')}",
        f"Статус: {status}",
    ]
    if link:
        lines.append(f"🔗 [Карточка типа]({link})")
    return "\n".join(lines)


# ================================================================ парсер
MONTHS = {"январ": 1, "феврал": 2, "март": 3, "апрел": 4, "ма": 5, "июн": 6,
          "июл": 7, "август": 8, "сентябр": 9, "октябр": 10, "ноябр": 11, "декабр": 12}

TOKEN_TYPE_HINTS = re.compile(r"^[А-ЯA-Z]{2,5}([- ]?\d+)?$", re.I)


def _looks_like_year(s):
    m = re.fullmatch(r"(\d{4})", (s or "").strip())
    if not m:
        return False
    y = int(m.group(1))
    return 1990 <= y <= 2040


def year_to_range(year):
    return f"{year}-01-01", f"{year}-12-31"


def month_to_range(y, m):
    first = datetime(y, m, 1)
    nxt = datetime(y + 1, 1, 1) if m == 12 else datetime(y, m + 1, 1)
    return first.strftime("%Y-%m-%d"), (nxt - timedelta(days=1)).strftime("%Y-%m-%d")


CERT_RE = re.compile(r"[СCcCcСc][- ]?[А-ЯA-Z]{2,5}[/\- ]\d{2}[-./ ]\d{2}[-./ ]\d{4}[/\- ](\d{6,})")


def parse_date_token(tok):
    """Разбор значения даты: год, месяц.год, точная дата. Возвращает (start, end, label) или None."""
    tok = tok.strip().strip(",;")
    # точная дата dd.mm.yyyy
    m = re.fullmatch(r"(\d{1,2})[./-](\d{1,2})[./-](\d{4})", tok)
    if m:
        d, mo, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
        if 1 <= d <= 31 and 1 <= mo <= 12 and 1990 <= y <= 2040:
            s = datetime(y, mo, d).strftime("%Y-%m-%d")
            return s, s, tok
        return None
    # месяц.год
    m = re.fullmatch(r"(\d{1,2})[./-](\d{4})", tok)
    if m:
        mo, y = int(m.group(1)), int(m.group(2))
        if 1 <= mo <= 12 and 1990 <= y <= 2040:
            s, e = month_to_range(y, mo)
            return s, e, tok
        return None
    # год
    m = re.fullmatch(r"(\d{4})", tok)
    if m and 1990 <= int(m.group(1)) <= 2040:
        y = int(m.group(1))
        s, e = year_to_range(y)
        return s, e, tok
    return None


def parse_query(text):
    """Разбор свободного запроса на поля: зав№, тип, наименование, дата, производитель."""
    t = (text or "").strip()
    result = {}

    # даты из текста
    fields = re.split(r"[,;]+", t)
    fields = [f.strip() for f in fields if f.strip()]

    for f in fields:
        # точная дата dd.mm.yyyy
        m = re.fullmatch(r"(\d{1,2})[./-](\d{1,2})[./-](\d{4})", f)
        if m:
            result["дата"] = f
            continue
        # месяц.год
        m = re.fullmatch(r"(\d{1,2})[./-](\d{4})", f)
        if m:
            result["дата"] = f
            continue
        # год
        if _looks_like_year(f):
            result["дата"] = f
            continue
        # месяц словом: октябрь 2025
        m = re.fullmatch(r"([а-яё]+)[ .]+(\d{4})", f, re.I)
        if m:
            key = m.group(1).lower()[:6]
            for k, v in MONTHS.items():
                if key.startswith(k[:4]):
                    result["дата"] = f"{v:02d}.{m.group(2)}"
                    break
            if "дата" in result:
                continue
        # зав. номер: чистое число или с префиксом №
        if re.fullmatch(r"№?\s*\d{4,}", f):
            result.setdefault("зав№", re.sub(r"№\s*", "", f))
            continue
        # номер свидетельства
        if CERT_RE.search(f):
            continue  # обработан раньше детектором
        # тип: цифры+буквы или полностью заглавная аббревиатура (ВВС, РМТ 79)
        # слово со строчными буквами — наименование (Весы, манометр, элемер)
        if re.search(r"\d", f):
            result.setdefault("тип", f)
            continue
        if re.fullmatch(r"[А-ЯЁA-Z]{2,5}([\s\-]?\d+)?", f):
            result.setdefault("тип", f)
            continue
        # наименование / производитель
        if not result.get("наименование"):
            result["наименование"] = f
        elif not result.get("производитель"):
            result["производитель"] = f

    # год, попавший не в «дата» (например, «Рмт 79, 2024» без запятой)
    for f_, val in list(result.items()):
        if val and _looks_like_year(val) and "год выпуска" not in fields:
            if f_ == "дата":
                continue
            if "дата" in result and "дата" not in result:
                pass
            if "дата" not in result:
                result["дата"] = val
            del result[f_]

    # если есть и тип и дата — год к дате не втип
    if "тип" in result and _looks_like_year(result["тип"]):
        v = result.pop("тип")
        if "дата" not in result:
            result["дата"] = v

    return result


def detect_certificate(text):
    """Извлечение номера свидетельства из произвольного текста."""
    m = CERT_RE.search(text or "")
    if not m:
        return None
    num = m.group(1)
    return m.group(0), num


# ================================================================ каскады поиска
def notation_variants(s):
    s = (s or "").strip()
    out = []
    up = s.upper()
    out.append(up)
    # «рмт 79» -> «РМТ 79», «РМТ79», «РМТ-79»
    m = re.fullmatch(r"([А-ЯA-Z]{2,6})[\s\-]?(\d+)", up)
    if m:
        a, b = m.group(1), m.group(2)
        out.append(f"{a} {b}")
        out.append(f"{a}{b}")
        out.append(f"{a}-{b}")
    # дефисная форма
    if "-" in up:
        out.append(up.replace("-", " "))
        out.append(up.replace("-", ""))
    uniq = []
    for x in out:
        if x and x not in uniq:
            uniq.append(x)
    return uniq


async def vri_search(session, fields):
    """Каскад поиска поверок с полнотекстовыми фолбэками."""
    mnum = fields.get("зав№")
    mit = fields.get("тип")
    title = fields.get("наименование")
    org = fields.get("производитель")
    date_start, date_end, _ = date_range_from(fields)

    # 1) точный запрос
    if mnum and mit:
        for v in notation_variants(mit):
            p = {"mi_number": mnum, "mit_notation": v, "rows": 20}
            if date_start:
                p["verification_date_start"] = date_start
                p["verification_date_end"] = date_end
            r = await arshin(session, "vri", p)
            if r and r.get("count"):
                return r, p

    # 2) только номер
    if mnum:
        p = {"mi_number": mnum, "rows": 20}
        if date_start:
            p["verification_date_start"] = date_start
            p["verification_date_end"] = date_end
        r = await arshin(session, "vri", p)
        if r and r.get("count"):
            return r, p
        # полнотекстовый по номеру
        r = await arshin(session, "vri", {"search": mnum, "rows": 20})
        if r and r.get("count"):
            items = [it for it in r.get("items", []) if (it.get("mi_number") or "") == mnum]
            if items:
                return {"count": len(items), "items": items}, {"search": mnum}
        # не нашли точного совпадения по номеру — без свалки чужих карточек
        return None, {"подсказка": "год"}

    # 3) по типу (обязательно с датой, иначе — 86 млн)
    if mit:
        for v in notation_variants(mit):
            p = {"mit_notation": v, "rows": 20}
            if date_start:
                p["verification_date_start"] = date_start
                p["verification_date_end"] = date_end
            r = await arshin(session, "vri", p)
            if r and r.get("count"):
                return r, p
        r = await arshin(session, "vri", {"search": mit, "rows": 20})
        if r and r.get("count"):
            return r, {"search": mit}

    # 4) по наименованию
    if title:
        p = {"search": title, "rows": 20}
        if date_start:
            p["verification_date_start"] = date_start
            p["verification_date_end"] = date_end
        r = await arshin(session, "vri", p)
        if r and r.get("count"):
            return r, p

    return None, {}


def date_range_from(fields):
    d = fields.get("дата")
    if not d:
        return None, None, None
    r = parse_date_token(d)
    if not r:
        return None, None, None
    return r[0], r[1], r[2]


async def mit_search(session, fields):
    """Каскад поиска типа в Госреестре — полнотекстовый search по всем полям."""
    mit = fields.get("тип")
    title = fields.get("наименование")
    org = fields.get("производитель")

    variants = []
    if mit:
        variants += notation_variants(mit)
    if title:
        variants.append(title)
        if mit:
            variants.append(f"{mit} {title}")

    for q in variants:
        r = await arshin(session, "mit", {"rows": 20, "search": q})
        if r and r.get("count"):
            return r, q

    # производитель отдельно
    if org:
        r = await arshin(session, "mit", {"rows": 20, "search": org})
        if r and r.get("count"):
            return r, org
    return None, None


# ================================================================ карточки
def cards_text_vri(items, max_n=10):
    parts = []
    for it in items[:max_n]:
        c, doc = vri_to_card(it)
        parts.append(c)
    return "\n\n―――――――――\n\n".join(parts)


# ================================================================ канал / счётчик
FORM_MARK = "Обращений к боту:"


def form_text(n):
    return f"📊 Обращений к боту: {n}\n\nБот ищет сведения о поверке СИ в ФГИС «АРШИН».\nКак пользоваться: в личном диалоге с ботом напишите тип, зав. №, год или номер свидетельства."


async def publish_form(session):
    if not CHANNEL_CHAT_ID:
        return
    status, resp = await req(session, "POST", "/messages",
                             params={"chat_id": CHANNEL_CHAT_ID},
                             json_body={"text": form_text(ST["counter"])})
    if status != 200:
        log.error(f"[CHANNEL] ошибка публикации: status={status} body={resp[:200]}")
        return
    mid = None
    try:
        mid = json.loads(resp).get("message", {}).get("body", {}).get("mid")
    except Exception:
        pass
    ST["form_mid"] = mid
    log.info(f"[CHANNEL] форма опубликована: mid={mid} счётчик={ST['counter']}")


async def restore_form(session):
    """При старте: если CHANNEL_FORM_MID задан — тянем это сообщение.
    Иначе сканируем последние 30 сообщений канала и ищем форму."""
    if not CHANNEL_CHAT_ID:
        return
    mids = []
    if CHANNEL_FORM_MID:
        mids = [CHANNEL_FORM_MID]
    else:
        status, resp = await req(session, "GET", "/messages",
                                 params={"chat_id": CHANNEL_CHAT_ID,
                                         "forward": 30, "backward": 30})
        if status != 200:
            log.info("[CHANNEL] старт: список сообщений канала недоступен "
                     f"(status={status})")
            return
        try:
            data = json.loads(resp)
            msgs = data.get("messages") or []
            mids = [m.get("message", {}).get("body", {}).get("mid")
                    for m in msgs]
            mids = [m for m in mids if m]
        except Exception:
            return
    for mid in mids[-30:]:
        status, resp = await req(session, "GET", "/messages",
                                 params={"chat_id": CHANNEL_CHAT_ID,
                                         "message_ids": mid})
        if status != 200:
            continue
        try:
            data = json.loads(resp)
            m = (data.get("messages") or [{}])[0]
            txt = m.get("message", {}).get("body", {}).get("text", "")
        except Exception:
            continue
        if FORM_MARK in txt:
            mm = re.search(r"Обращений к боту:\s*(\d+)", txt)
            ST["counter"] = int(mm.group(1)) if mm else 0
            ST["form_mid"] = mid
            ST["form_restored"] = True
            log.info(f"[CHANNEL] форма найдена в канале: mid={mid} "
                     f"счётчик={ST['counter']}")
            return


async def bump_counter(session):
    """Увеличить счётчик и обновить форму."""
    if not CHANNEL_CHAT_ID:
        if not ST["warned_no_channel"]:
            ST["warned_no_channel"] = True
            log.info("[CHANNEL] счётчик не обновляется: chat_id не задан. "
                     "Задайте CHANNEL_CHAT_ID в Bothhost — бот опубликует форму.")
        return
    if not ST["form_mid"]:
        await publish_form(session)
        if not ST["form_mid"]:
            return
    ST["counter"] += 1
    ok = await edit_message(session, ST["form_mid"], form_text(ST["counter"]))
    if ok:
        log.info(f"[CHANNEL] форма обновлена: счётчик={ST['counter']}")


# ================================================================ обработка
BTN_FIND = [[{"payload": "find:vri", "text": "✅ Найти", "type": "callback"},
             {"url": "https://max.ru/channel_metrology_ru", "text": "Назад", "type": "link"}]]

BTN_MIT = [[{"payload": "find:mit", "text": "✅ Найти", "type": "callback"},
            {"url": "https://max.ru/channel_metrology_ru", "text": "Назад", "type": "link"}]]


def recognize_text(fields):
    parts = []
    if fields.get("зав№"):
        parts.append(f"зав№: {fields['зав№']}")
    if fields.get("тип"):
        parts.append(f"тип: {fields['тип']}")
    if fields.get("наименование"):
        parts.append(f"наименование: {fields['наименование']}")
    if fields.get("производитель"):
        parts.append(f"производитель: {fields['производитель']}")
    if fields.get("дата"):
        d = fields["дата"]
        r = parse_date_token(d)
        if r:
            label = r[2]
            if _looks_like_year(label):
                label = f"{label} год (весь)"
            else:
                m = re.fullmatch(r"(\d{1,2})[./-](\d{4})", label)
                if m:
                    label = f"месяц {m.group(1)}.{m.group(2)}"
            parts.append(f"дата: {label}")
    return "Распознано: " + "; ".join(parts) + \
        "\nНажмите «✅ Найти» для запуска поиска."


async def on_message(session, ev):
    msg = ev.get("message", {})
    chat = msg.get("recipient", {})
    chat_id = chat.get("chat_id")
    body = msg.get("body", {})
    mid = body.get("mid")
    text = body.get("text") or ""
    sender = msg.get("sender", {})
    if sender.get("is_bot"):
        return

    log.info(f"[MAX] сообщение: chat_id={chat_id} user={sender.get('user_id')} text={text}")

    # детектор свидетельства — до парсера, ловит номер в любом контексте
    cert = detect_certificate(text)
    if cert:
        full, num = cert
        log.info(f"[CERT] распознан номер свидетельства: {full}")
        card = (f"🔗 Найдена запись по номеру свидетельства:\n"
                f"📄 № свидетельства: {full}\n"
                f"🔗 [Запись о поверке](https://fgis.gost.ru/fundmetrology/cm/results/1-{num})\n\n"
                f"Если ссылка не открывается — пришлите зав. № прибора и год поверки.")
        await send_raw(session, chat_id, card)
        await bump_counter(session)
        return

    fields = parse_query(text)
    if not fields:
        await send_raw(session, chat_id, "Не понял запрос. Примеры:\n"
                                         "«10313157, РМТ 79, 2024» — зав. №, тип, год\n"
                                         "«Рмт 79, элемер» — тип и производитель (Госреестр)\n"
                                         "«С-ВСП/16-08-2024/363438522» — номер свидетельства")
        return

    PENDING[mid] = fields
    await send_raw(session, chat_id, recognize_text(fields), buttons=BTN_FIND)


async def do_find(session, chat_id, fields, mode):
    d_start, d_end, dlabel = date_range_from(fields)

    if mode == "vri":
        res, used = await vri_search(session, fields)
        if not res:
            if used.get("подсказка") == "год":
                await send_raw(session, chat_id,
                               "Записей с этим № не найдено. Добавьте год поверки, "
                               "например: «10313157, рмт 79, 2024»")
                return
            await send_raw(session, chat_id, "Ничего не найдено.")
            return
        cnt = res.get("count", 0)
        items = res.get("items", [])
        if cnt == 0:
            await send_raw(session, chat_id, "Ничего не найдено.")
            return
        if cnt > 100000:
            await send_raw(session, chat_id,
                           "Слишком широкий запрос — найдено больше 100 000 записей. "
                           "Уточните зав. №, тип или наименование.")
            return
        txt = cards_text_vri(items)
        await send_raw(session, chat_id, f"Найдено записей: {cnt}\n\n{txt}")
        log.info(f"[MAX] ответ: {min(len(items), 10)} карточек, длина текста {len(txt)}")
        await bump_counter(session)
        return

    if mode == "mit":
        res, q = await mit_search(session, fields)
        if not res or not res.get("count"):
            await send_raw(session, chat_id, "Ничего не найдено в Госреестре.")
            return
        items = res.get("items", [])
        parts = [mit_to_card(it) for it in items[:10]]
        txt = f"Найдено типов: {res.get('count')}\n\n" + "\n\n―――――――――\n\n".join(parts)
        await send_raw(session, chat_id, txt)
        log.info(f"[MAX] ответ: {len(parts)} карточек, длина текста {len(txt)}")
        await bump_counter(session)
        return


async def on_callback(session, ev):
    cb = ev.get("callback", {})
    cb_id = cb.get("callback_id")
    payload = cb.get("payload", "")
    user = cb.get("user", {})
    chat_id = (cb.get("message") or {}).get("recipient", {}).get("chat_id")
    src_mid = ((cb.get("message") or {}).get("body") or {}).get("mid")
    log.info(f"[MAX] нажата кнопка: payload={payload!r} chat_id={chat_id}")
    await answer_callback(session, cb_id)

    now_t = time.monotonic()
    if LAST_FIND.get(chat_id, 0) and now_t - LAST_FIND[chat_id] < 1.0:
        log.info("[MAX] дубль нажатия — пропущен")
        return
    LAST_FIND[chat_id] = now_t

    if payload == "find:vri":
        fields = PENDING.get(src_mid) or PENDING.get(list(PENDING.keys())[-1] if PENDING else None) or {}
        if not fields:
            await send_raw(session, chat_id, "Напишите запрос заново, я его забыл 🙂")
            return
        await do_find(session, chat_id, fields, "vri")
    elif payload == "find:mit":
        fields = PENDING.get(src_mid) or {}
        if not fields:
            await send_raw(session, chat_id, "Напишите запрос заново, я его забыл 🙂")
            return
        await do_find(session, chat_id, fields, "mit")


async def on_bot_started(session, ev):
    chat_id = ev.get("chat_id")
    log.info(f"[MAX] bot_started: chat_id={chat_id}")
    welcome = ("Здравствуйте! Я помогу узнать сведения о поверке средства измерений "
               "в ФГИС «АРШИН».\n\nПримеры запросов:\n"
               "• 10313157, РМТ 79, 2024 — зав. №, тип, год поверки\n"
               "• Рмт 79, элемер — тип и производитель (Госреестр)\n"
               "• С-ВСП/16-08-2024/363438522 — номер свидетельства")
    await send_raw(session, chat_id, welcome)


# ================================================================ main
async def long_poll(session):
    mark = 0
    ts = 0
    while True:
        try:
            status, body = await get_updates(session, mark, ts)
            if status != 200:
                log.warning(f"[MAX] /updates: status={status} body={body[:150]}")
                await asyncio.sleep(3)
                continue
            try:
                data = json.loads(body)
            except Exception:
                log.error("[MAX] /updates: не разобрать JSON")
                await asyncio.sleep(3)
                continue
            upd = data.get("updates", [])
            log.info(f"[MAX] получено обновлений: {len(upd)}")
            for u in upd:
                mark = max(mark, u.get("update_id", 0))
                ut = u.get("update_type")
                try:
                    if ut == "message_created":
                        await on_message(session, u)
                    elif ut == "message_callback":
                        await on_callback(session, u)
                    elif ut == "bot_started":
                        await on_bot_started(session, u)
                except Exception:
                    log.error("[MAX] ошибка обработки события:\n" + traceback.format_exc())
        except Exception:
            log.error("[MAX] полл упал:\n" + traceback.format_exc())
            await asyncio.sleep(3)


async def main():
    log.info(f"[PROBE] BUILD {BUILD} старт")
    if not TOKEN:
        log.error("[PROBE] MAX_TOKEN не задан — бот не запустится")
        return

    # восстановление счётчика/формы
    ST["form_mid"] = CHANNEL_FORM_MID or None
    log.info(f"[CHANNEL] старт: chat_id={CHANNEL_CHAT_ID} "
             f"form_mid={ST['form_mid'] or '(не задан)'} счётчик={ST['counter']}")

    async with aiohttp.ClientSession() as session:
        # проба связи
        try:
            status, body = await me(session)
            log.info(f"[PROBE] /me: status={status} body={body[:200]}")
            if status != 200:
                log.error("[PROBE] токен невалиден или сервер недоступен — "
                          "проверьте MAX_TOKEN")
                return
            # восстановление формы из канала
            await restore_form(session)
            log.info(f"[CHANNEL] итог старта: form_mid={ST['form_mid'] or '(пусто)'} "
                     f"счётчик={ST['counter']}")
            # проба /updates
            status, body = await get_updates(session, 0, 0)
            log.info(f"[PROBE] /updates: status={status} body={body[:300]}")
        except Exception:
            log.error("[PROBE] связь с MAX не установлена:\n" + traceback.format_exc())
            return

        await long_poll(session)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
