
# -*- coding: utf-8 -*-
"""
Сведения о поверке СИ в ФГИС «АРШИН» — бот для MAX
BUILD 2026-12-21-6
"""
import asyncio, json, logging, os, re, time, calendar
import aiohttp

BUILD = "2026-12-21-6"

TOKEN = os.environ.get("MAX_TOKEN", "")
MAX_BASE = os.environ.get("MAX_BASE", "https://botapi.max.ru")
FGIS_BASE = os.environ.get("FGIS_BASE", "https://fgis.gost.ru/fundmetrology")
CHANNEL_CHAT_ID = os.environ.get("CHANNEL_CHAT_ID", "")
CHANNEL_FORM_MID = os.environ.get("CHANNEL_FORM_MID", "")

CHANNEL_URL = "https://max.ru/channel_metrology_ru"
RESULTS_LIMIT = 10
GUARD_COUNT = 100000
UA = "Mozilla/5.0 (compatible; ARSHIN-Bot/1.0; MAX-bot)"
THROTTLE = 0.6

logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("bot")

ST_PATH = "counter.json"

def load_state():
    try:
        with open(ST_PATH, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return {"count": 0, "form_mid": ""}

STATE = load_state()

# ---------------------------------------------------------------- HTTP

async def max_req(session, method, path, params=None, json_body=None):
    p = dict(params or {})
    p["access_token"] = TOKEN
    url = MAX_BASE + path
    for attempt in range(3):
        try:
            async with session.request(method, url, params=p, json=json_body) as r:
                body = await r.text()
                if r.status in (502, 503, 504) and attempt < 2:
                    await asyncio.sleep(1.0)
                    continue
                return r.status, body
        except asyncio.TimeoutError:
            return 0, "timeout"
        except Exception as e:
            log.error(f"[MAX] ошибка запроса: {e}")
            return 0, str(e)
    return 0, "retries exhausted"

async def fgis_req(session, path, params):
    url = FGIS_BASE + path
    headers = {"User-Agent": UA, "Accept": "application/json"}
    if STATE.get("_last_call"):
        delta = time.time() - STATE["_last_call"]
        if delta < THROTTLE:
            await asyncio.sleep(THROTTLE - delta)
    STATE["_last_call"] = time.time()
    for attempt in range(3):
        try:
            async with session.get(url, params=params, headers=headers) as r:
                body = await r.text()
                if r.status in (502, 503, 504) and attempt < 2:
                    await asyncio.sleep(1.5)
                    continue
                return r.status, body
        except asyncio.TimeoutError:
            return 0, "timeout"
        except Exception as e:
            log.error(f"[ARSHIN] ошибка запроса: {e}")
            return 0, str(e)
    return 0, "retries exhausted"

# ---------------------------------------------------------------- парсер запросов

YEAR_RE = re.compile(r"^\d{4}$")
MY_RE = re.compile(r"^(\d{1,2})[.\-](\d{4})$")
DMY_RE = re.compile(r"^(\d{1,2})[.\-](\d{1,2})[.\-](\d{4})$")
NUM_RE = re.compile(r"^\d{4,15}$")
CERT_RE = re.compile(r"С[\s\-]*[-–]?[\s/]*([А-ЯA-Z]{1,4})[\s/]*(\d{2}[.\-]\d{2}[.\-]\d{4})[\s/]*(\d{4,20})", re.IGNORECASE)

def looks_type(s):
    """тип СИ: обозначение с цифрами (ДКГ-07Д, РМТ 79, Ц42704), латиница (EFT M4)
    или кириллическая капс-аббревиатура (РМТ, СГУ). Обычные слова
    («манометр», «Весы», «элемер») — не тип."""
    s = s.strip()
    if not s or len(s) > 20:
        return False
    if any(YEAR_RE.fullmatch(t) or MY_RE.fullmatch(t.replace("-", ".")) for t in s.split()):
        return False
    if re.search(r"\d", s):
        return True
    letters = s.replace(" ", "").replace("-", "")
    if not letters.isalpha():
        return False
    if letters.isascii():
        return True
    return s.isupper() and len(s) <= 6

def date_range(s):
    """год -> (год-01-01, год-12-31); мм.гггг -> весь месяц; дд.мм.гггг -> день"""
    s = s.strip().replace("-", ".")
    m = YEAR_RE.fullmatch(s)
    if m:
        return f"{s}-01-01", f"{s}-12-31"
    m = MY_RE.fullmatch(s)
    if m:
        mm, yy = int(m[1]), int(m[2])
        if not (1 <= mm <= 12):
            return None, None
        last = calendar.monthrange(yy, mm)[1]
        return f"{yy}-{mm:02d}-01", f"{yy}-{mm:02d}-{last:02d}"
    m = DMY_RE.fullmatch(s)
    if m:
        d, mo, y = int(m[1]), int(m[2]), int(m[3])
        if not (1 <= mo <= 12 and 1 <= d <= 31):
            return None, None
        iso = f"{y}-{mo:02d}-{d:02d}"
        return iso, iso
    return None, None

def parse_date_text(s):
    st, en = date_range(s)
    if st is None:
        return s
    y = st[:4]
    if s.count(".") == 1 or ("." in s and len(s.split(".")[0]) <= 2):
        return f"{s.split('.')[1]} год, месяц {int(s.split('.')[0]):02d}"
    return f"{y} год (весь)"

def type_variants(t):
    base = t.strip()
    out = [base]
    up = base.upper()
    if up != base:
        out.append(up)
    flat = up.replace(" ", "").replace("-", "")
    if flat != up:
        out.append(flat)
    out.append(up.replace(" ", "-"))
    dedup = []
    for v in out:
        if v and v not in dedup:
            dedup.append(v)
    return dedup

def parse_query(text, mode):
    f = {"зав№": "", "тип": "", "наименование": "", "поверитель": "", "дата": ""}
    for part in [p.strip() for p in text.split(",") if p.strip()]:
        toks = part.split()
        if any(YEAR_RE.fullmatch(t) or MY_RE.fullmatch(t) or DMY_RE.fullmatch(t.replace("-", ".")) for t in toks):
            if not f["дата"]:
                f["дата"] = part
            continue
        if len(toks) == 1 and NUM_RE.fullmatch(toks[0]):
            if not f["зав№"]:
                f["зав№"] = toks[0]
            continue
        joined = " ".join(toks)
        if looks_type(joined):
            if not f["тип"]:
                f["тип"] = joined
            elif not f["наименование"]:
                f["наименование"] = joined
        else:
            if mode == "vri":
                if not f["наименование"]:
                    f["наименование"] = joined
                elif not f["поверитель"]:
                    f["поверитель"] = joined
            else:
                if not f["тип"]:
                    f["тип"] = joined
                elif not f["поверитель"]:
                    f["поверитель"] = joined
    return f

# ---------------------------------------------------------------- каскады

async def vri_cascade(session, f):
    base = {}
    if f["зав№"]:
        base["mi_number"] = f["зав№"]
    if f["дата"]:
        st, en = date_range(f["дата"])
        if st:
            base["verification_date_start"] = st
            base["verification_date_end"] = en or st
    steps = []
    if f["тип"]:
        for v in type_variants(f["тип"]):
            steps.append({**base, "mit_notation": v})
        steps.append({**base, "search": f["тип"]})
    if f["наименование"]:
        steps.append({**base, "mit_notation": f["наименование"]})
        steps.append({**base, "search": f["наименование"]})
    if f["поверитель"]:
        steps.append({**base, "search": f["поверитель"]})
    if base:
        steps.append(dict(base))
    if f["зав№"]:
        steps.append({"search": f["зав№"]})

    zero_with_number = False
    for params in steps:
        params["rows"] = 20
        log.info(f"[ARSHIN] GET /eapi/vri {params}")
        status, body = await fgis_req(session, "/eapi/vri", params)
        if status != 200:
            log.warning(f"[ARSHIN] status={status} {body[:200]}")
            continue
        log.info(f"[ARSHIN] status={status}")
        log.info(f"[ARSHIN] BODY: {body[:1200]}")
        try:
            data = json.loads(body)
            res = data.get("result", {})
            count = int(res.get("count", 0))
            items = res.get("items", [])
        except Exception:
            continue
        if count > GUARD_COUNT:
            return "guard", []
        if count == 0:
            if "mi_number" in params:
                zero_with_number = True
            continue
        return params, items[:RESULTS_LIMIT]
    if zero_with_number and f["зав№"] and not f["дата"]:
        return "hint_year", []
    return None, []

async def mit_cascade(session, f):
    steps = []
    if f["тип"]:
        for v in type_variants(f["тип"]):
            steps.append({"search": v})
    if f["наименование"]:
        steps.append({"search": f["наименование"]})
    if f["поверитель"]:
        steps.append({"search": f["поверитель"]})
    for params in steps:
        params["rows"] = 20
        log.info(f"[ARSHIN] GET /eapi/mit {params}")
        status, body = await fgis_req(session, "/eapi/mit", params)
        if status != 200:
            log.warning(f"[ARSHIN] status={status} {body[:200]}")
            continue
        log.info(f"[ARSHIN] status={status}")
        log.info(f"[ARSHIN] BODY: {body[:1200]}")
        try:
            data = json.loads(body)
            res = data.get("result", {})
            items = res.get("items", [])
        except Exception:
            continue
        if items:
            return params, items[:RESULTS_LIMIT]
    return None, []

# ---------------------------------------------------------------- карточки

def esc(s):
    return (s or "").replace("<", "&lt;").replace(">", "&gt;")

def fmt_vri_card(it):
    lines = [
        f"🏢 {esc(it.get('org_title') or '-')}",
        f"📋 {esc(it.get('mit_title') or '-')} ({esc(it.get('mit_number') or '-')})",
        f"🔖 Обозначение: {esc(it.get('mit_notation') or '-')}",
        f"⚙️ Модификация: {esc(it.get('mi_modification') or '-')}",
        f"🔢 Зав. №: {esc(it.get('mi_number') or '-')}",
        f"📅 Поверка: {esc(it.get('verification_date') or '-')} — действительна до {esc(it.get('valid_date') or '-')}",
    ]
    doc = it.get("result_docnum") or ""
    if doc:
        lines.append(f"🧾 № свидетельства: {esc(doc)}")
    vid = it.get("vri_id") or ""
    if vid:
        lines.append(f"🔗 [Запись о поверке]({FGIS_BASE}/cm/results/{vid})")
    return "\n".join(lines)

def fmt_mit_card(it):
    num = it.get("number") or ""
    lines = [
        f"📋 {esc(it.get('title') or '-')}",
        f"🔖 Обозначение: {esc(it.get('notation') or '-')}",
        f"🏷 № Госреестра: {esc(num or '-')}",
        f"🏭 Производитель: {esc(it.get('manufacturers') or '-')}",
        f"📅 Действителен до: {esc(it.get('valid_to') or '-')}",
    ]
    if num:
        lines.append(f"🔗 [Карточка типа]({FGIS_BASE}/cm/er/it/{num})")
    return "\n".join(lines)

def cert_card(num):
    return (f"🔗 Найдена запись по номеру свидетельства:\n"
            f"📄 № свидетельства: {num}\n"
            f"🔗 [Запись о поверке]({FGIS_BASE}/cm/results/1-{num})\n\n"
            f"Если ссылка не открылась — проверьте номер в ФГИС вручную.")

# ---------------------------------------------------------------- MAX: отправка

async def send_raw(session, chat_id, text, attachments=None):
    params = {"chat_id": chat_id}
    status, body = await max_req(session, "POST", "/messages",
                                 params=params,
                                 json_body={"text": text[:4000],
                                            "attachments": attachments or []})
    if status not in (200, 201):
        log.error(f"[MAX] отправка не прошла: status={status} {body[:200]}")
        return None
    try:
        return json.loads(body).get("message", {}).get("body", {}).get("mid")
    except Exception:
        return None

async def answer_callback(session, callback_id):
    if not callback_id:
        return
    status, body = await max_req(session, "POST", "/answers",
                                 params={"callback_id": callback_id},
                                 json_body={"notification": "✅ Принято, ищу"})
    if status not in (200, 201):
        log.warning(f"[MAX] POST /answers: status={status} body={body[:200]}")

# ---------------------------------------------------------------- счётчик/форма

FORM_TEXT = "Обращений к боту: {n}"

def bump_counter(n=1):
    STATE["count"] = STATE.get("count", 0) + n
    try:
        with open(ST_PATH, "w", encoding="utf-8") as f:
            json.dump({"count": STATE["count"], "form_mid": STATE.get("form_mid", "")}, f)
    except Exception:
        pass
    return STATE["count"]

async def update_channel_form(session):
    chat_id = CHANNEL_CHAT_ID or STATE.get("chat_id")
    if not chat_id:
        log.warning("[CHANNEL] счётчик не обновляется: chat_id не задан. "
                    "Задайте CHANNEL_CHAT_ID в Bothhost — бот опубликует форму и запомнит её.")
        return
    STATE["chat_id"] = chat_id
    mid = CHANNEL_FORM_MID or STATE.get("form_mid") or ""
    text = FORM_TEXT.format(n=bump_counter(0))
    if mid:
        status, body = await max_req(session, "PATCH", "/messages",
                                     params={"chat_id": chat_id, "message_id": mid},
                                     json_body={"text": text})
        if status in (200, 201):
            log.info(f"[CHANNEL] форма обновлена: счётчик {STATE['count']}")
            return
        log.warning(f"[CHANNEL] редактирование формы не прошло: status={status} {body[:200]}")
    n = bump_counter(1)
    text = FORM_TEXT.format(n=n)
    new_mid = await send_raw(session, chat_id, text)
    if new_mid:
        STATE["form_mid"] = new_mid
        log.info(f"[CHANNEL] форма опубликована: mid={new_mid} счётчик {n}")
    else:
        log.warning("[CHANNEL] публикация формы не удалась — проверьте права бота в канале")

async def restore_channel_form(session):
    chat_id = CHANNEL_CHAT_ID
    if not chat_id:
        return
    if CHANNEL_FORM_MID:
        STATE["form_mid"] = CHANNEL_FORM_MID
        log.info(f"[CHANNEL] form_mid из окружения: {CHANNEL_FORM_MID}")
        return
    status, body = await max_req(session, "GET", f"/chats/{chat_id}/messages", params={"limit": 30})
    if status == 200:
        try:
            data = json.loads(body)
            msgs = data.get("messages", [])
            for m in reversed(msgs):
                t = (m.get("message", {}).get("body", {}) or {}).get("text", "")
                if "Обращений к боту:" in t:
                    STATE["form_mid"] = m["message"]["body"]["mid"]
                    try:
                        STATE["count"] = int(re.findall(r"Обращений к боту:\s*(\d+)", t)[0])
                    except Exception:
                        pass
                    log.info(f"[CHANNEL] форма найдена в канале: mid={STATE['form_mid']} счётчик {STATE['count']}")
                    return
        except Exception as e:
            log.warning(f"[CHANNEL] скан канала не удался: {e}")
    log.info("[CHANNEL] форма в канале не найдена — бот опубликует новую при первом обращении")

# ---------------------------------------------------------------- сценарии

def form_prompt(mode):
    if mode == "vri":
        return ("🔍 Поиск сведений о поверке.\n"
                "Формат: зав. №, тип, наименование, год (месяц или дата) через запятую — можно любую часть.\n"
                "Примеры: «12227, ДКГ-07Д, 2025», «10313157, 2024».\n"
                "💡 По зав. № надёжнее указывать год поверки.\n"
                "Можно прислать № свидетельства (С-ВСП/16-08-2024/363438522) — выдам прямую ссылку.")
    return ("📚 Поиск типа СИ в Госреестре.\n"
            "Формат: тип, наименование, производитель через запятую.\n"
            "Пример: «РМТ 79, Элемер».")

def recognized_text(f, mode):
    fields = []
    if f["зав№"]:
        fields.append(f"зав№: {f['зав№']}")
    if f["тип"]:
        fields.append(f"тип: {f['тип']}")
    if f["наименование"]:
        fields.append(f"наименование: {f['наименование']}")
    if f["поверитель"]:
        fields.append(f"поверитель: {f['поверитель']}")
    if f["дата"]:
        fields.append(f"дата: {parse_date_text(f['дата'])}")
    body = "; ".join(fields) if fields else "не распознано"
    return (f"Распознано: {body}\nНажмите «✅ Найти» для запуска поиска.",)

async def run_search(session, chat_id, f, mode):
    if mode == "vri":
        params, items = await vri_cascade(session, f)
        if params == "guard":
            await send_raw(session, chat_id,
                           "Слишком много записей. Уточните зав. №, тип или наименование.")
            return
        if params == "hint_year":
            await send_raw(session, chat_id,
                           f"Записей с зав. № {f['зав№']} не найдено.\n"
                           "Добавьте год поверки — без него поиск по номеру ненадёжен.")
            return
        if not items:
            await send_raw(session, chat_id, "По вашему запросу ничего не найдено.")
            return
        cards = [fmt_vri_card(i) for i in items]
    else:
        params, items = await mit_cascade(session, f)
        if not items:
            await send_raw(session, chat_id, "По вашему запросу ничего не найдено.")
            return
        cards = [fmt_mit_card(i) for i in items]
    text = f"Найдено записей: {len(cards)}\n\n" + "\n\n———————\n\n".join(cards)
    log.info(f"[MAX] ответ: {len(cards)} карточек, длина текста {len(text)}")
    await send_tracked(session, chat_id, text)

async def send_tracked(session, chat_id, text):
    await send_raw(session, chat_id, text)
    await update_channel_form(session)

# ---------------------------------------------------------------- обработка событий

PENDING = {}   # chat_id -> dict(mode, fields)
ST = {}        # chat_id -> {"last": ts}

async def on_message_created(session, chat_id, text):
    m = CERT_RE.search(text)
    if m:
        log.info(f"[CERT] распознан номер свидетельства: {m[0].strip()}")
        await send_raw(session, chat_id, cert_card(m[3]))
        await update_channel_form(session)
        return
    f = parse_query(text, "vri")
    PENDING[chat_id] = {"mode": "vri", "fields": f}
    body, = recognized_text(f, "vri")
    await send_raw(session, chat_id, body, attachments=[{
        "type": "inline_keyboard",
        "payload": {"buttons": [[
            {"type": "callback", "text": "✅ Найти", "payload": "find:vri"},
            {"type": "link", "text": "Назад", "url": CHANNEL_URL},
        ]]}
    }])

async def on_callback(session, payload, chat_id, callback_id):
    await answer_callback(session, callback_id)
    now = time.time()
    last = ST.get(chat_id, {}).get("last", 0)
    if now - last < 1.5:
        log.info("[MAX] повторный клик — пропущен (антидабл)")
        return
    p = PENDING.get(chat_id)
    if not p:
        await send_raw(session, chat_id, "Сначала пришлите запрос для поиска.")
        return
    ST.setdefault(chat_id, {})["last"] = now
    await run_search(session, chat_id, p["fields"], p["mode"])

# ---------------------------------------------------------------- главный цикл

async def main():
    log.info(f"[PROBE] BUILD {BUILD} старт")
    log.info("[CHANNEL] старт: "
             f"chat_id={CHANNEL_CHAT_ID or '(не задан)'} form_mid={CHANNEL_FORM_MID or STATE.get('form_mid', '') or '(не задан)'} "
             f"счётчик={STATE.get('count', 0)}")
    async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=30)) as session:
        if CHANNEL_CHAT_ID:
            await restore_channel_form(session)
        log.info(f"[CHANNEL] итог старта: form_mid={STATE.get('form_mid') or '(пусто)'} счётчик={STATE.get('count', 0)}")
        mark = None
        while True:
            params = {"timeout": 25, "limit": 100}
            if mark:
                params["marker"] = mark
            status, body = await max_req(session, "GET", "/updates", params=params)
            if status != 200:
                await asyncio.sleep(2)
                continue
            try:
                data = json.loads(body)
            except Exception:
                await asyncio.sleep(2)
                continue
            updates = data.get("updates", [])
            if updates:
                mark = data.get("marker") or mark
                log.info(f"[MAX] получено обновлений: {len(updates)}")
                for u in updates:
                    try:
                        await handle(session, u)
                    except Exception as e:
                        log.error(f"[MAX] ошибка обработки события: {e}")
            else:
                log.info("[MAX] получено обновлений: 0")
                await asyncio.sleep(1)

async def handle(session, u):
    t = u.get("update_type")
    if t == "message_callback":
        cb = u.get("callback", {})
        chat_id = (cb.get("message", {}).get("recipient", {}) or {}).get("chat_id")
        log.info(f"[MAX] нажата кнопка: payload={cb.get('payload')!r} chat_id={chat_id}")
        log.info(f"[MAX] событие: {json.dumps(u, ensure_ascii=False)[:600]}")
        await on_callback(session, cb.get("payload", ""), chat_id, cb.get("callback_id"))
    elif t == "message_created":
        msg = u.get("message", {})
        chat_id = (msg.get("recipient", {}) or {}).get("chat_id")
        text = (msg.get("body", {}) or {}).get("text", "")
        log.info(f"[MAX] событие: {json.dumps(u, ensure_ascii=False)[:600]}")
        log.info(f"[MAX] сообщение: chat_id={chat_id} text={text}")
        await on_message_created(session, chat_id, text)
    elif t == "bot_started":
        payload = u.get("payload") or ""
        chat_id = u.get("chat_id")
        mode = "mit" if payload == "mit" else "vri"
        log.info(f"[MAX] bot_started: chat_id={chat_id} payload={payload!r}")
        await send_raw(session, chat_id, form_prompt(mode))

if __name__ == "__main__":
    asyncio.run(main())
