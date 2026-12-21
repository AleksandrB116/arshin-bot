# -*- coding: utf-8 -*-
"""
Бот MAX -> ФГИС "АРШИН" (BUILD 2026-12-21-5).
Сценарий: меню (Сведения о поверке СИ / Госреестр СИ) -> ввод данных через запятую ->
кнопка "Найти" -> каскадный поиск в АРШИНе -> карточки результатов.
Отдельно: распознавание номера свидетельства -> карточка со ссылкой на запись.
Счётчик обращений: закреплённая форма в канале (CHANNEL_CHAT_ID / CHANNEL_FORM_MID).
Авторизация MAX: заголовок Authorization (токен НЕ передаётся в URL).
"""

import os
import re
import time
import json
import asyncio
import logging
import socket
import ssl
from datetime import datetime

import aiohttp

BUILD = "2026-12-21-5"

# ----------------------------------------------------------------------------
# SSL-контексты
# ----------------------------------------------------------------------------
def _ctx_unverified():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx

def _ctx_seclevel(level: int):
    try:
        ctx = _ctx_unverified()
        ctx.set_ciphers("DEFAULT@SECLEVEL=%d" % level)
        return ctx
    except Exception:
        return _ctx_unverified()

_INSECURE_SSL_CTX = _ctx_unverified()

# ----------------------------------------------------------------------------
# Конфигурация
# ----------------------------------------------------------------------------
MAX_API = "https://platform-api2.max.ru"
TOKEN = os.getenv("MAX_BOT_TOKEN", "")
CHANNEL_URL = os.getenv("CHANNEL_URL", "https://max.ru/")
ARSHIN_DEBUG = os.getenv("ARSHIN_DEBUG", "0") == "1"
ARSHIN_PROXY = os.getenv("ARSHIN_PROXY", "").strip()
ARSHIN_TIMEOUT = float(os.getenv("ARSHIN_TIMEOUT", "60"))
RESULTS_LIMIT = 10
ARSHIN_BASE = "https://fgis.gost.ru/fundmetrology"
CHANNEL_CHAT_ID = os.getenv("CHANNEL_CHAT_ID", "").strip()
CHANNEL_FORM_MID = os.getenv("CHANNEL_FORM_MID", "").strip()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("arshin-bot")

if not TOKEN:
    log.error("ОШИБКА: не задан MAX_BOT_TOKEN — ожидание...")
    while not TOKEN:
        time.sleep(30)
        TOKEN = os.getenv("MAX_BOT_TOKEN", "")

# ----------------------------------------------------------------------------
# Клиент Bot API MAX
# ----------------------------------------------------------------------------
class MaxClient:
    def __init__(self, token: str):
        self.base = MAX_API
        self.headers = {"Authorization": token}

    async def _request(self, method, path, params=None, payload=None, tries=3, poll=False):
        url = f"{self.base}{path}"
        conn = aiohttp.TCPConnector(ssl=_INSECURE_SSL_CTX)
        async with aiohttp.ClientSession(headers=self.headers, connector=conn) as session:
            for attempt in range(tries):
                try:
                    to = aiohttp.ClientTimeout(total=35 if poll else 30)
                    if method == "GET":
                        async with session.get(url, params=params, timeout=to) as r:
                            body = await r.text()
                            if r.status == 401 and "verify.token" in body:
                                log.error("[MAX] 401 verify.token: токен неверен")
                                return None
                            if r.status >= 500:
                                await asyncio.sleep(1 + attempt)
                                continue
                            return json.loads(body) if body else {}
                    elif method == "PATCH":
                        async with session.patch(url, params=params, json=payload, timeout=to) as r:
                            body = await r.text()
                            if r.status >= 400:
                                log.warning("[MAX] PATCH %s: status=%s body=%s", path, r.status, body[:300])
                                return None
                            return json.loads(body) if body else {}
                    else:
                        async with session.post(url, params=params, json=payload, timeout=to) as r:
                            body = await r.text()
                            if r.status >= 500:
                                await asyncio.sleep(1 + attempt)
                                continue
                            if r.status >= 400:
                                log.warning("[MAX] POST %s: status=%s body=%s", path, r.status, body[:300])
                                return None
                            return json.loads(body) if body else {}
                except asyncio.TimeoutError:
                    if poll:
                        return {}
                    log.warning("[MAX] %s: тайм-аут (попытка %d)", path, attempt + 1)
                    await asyncio.sleep(1 + attempt)
                except (aiohttp.ClientError, json.JSONDecodeError) as e:
                    log.warning("[MAX] запрос не удался (%s), попытка %d: %s: %s",
                                path, attempt + 1, type(e).__name__, e)
                    await asyncio.sleep(1 + attempt)
        return None

    async def get_updates(self, marker):
        params = {"types": "message_created,message_callback,bot_started", "limit": 100, "timeout": 25}
        if marker:
            params["marker"] = marker
        return await self._request("GET", "/updates", params, poll=True)

    async def send(self, chat_id, text, keyboard=None):
        payload = {"text": text[:4000]}
        if keyboard:
            payload["attachments"] = [
                {"type": "inline_keyboard", "payload": {"buttons": keyboard}}
            ]
        return await self._request("POST", "/messages", {"chat_id": chat_id}, payload)

    async def edit(self, chat_id, message_id, text):
        payload = {"message_id": str(message_id), "text": text[:4000]}
        return await self._request("PATCH", "/messages", {"chat_id": chat_id}, payload)

    async def answer(self, callback_id):
        if not callback_id:
            return None
        return await self._request("POST", "/answers", {"callback_id": callback_id}, payload={})

# ----------------------------------------------------------------------------
# Диагностика сети при старте
# ----------------------------------------------------------------------------
async def run_probes():
    ip, country, org = None, "?", "?"
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=10)) as s:
            async with s.get("https://ipinfo.io/json") as r:
                d = await r.json()
                ip = d.get("ip"); country = d.get("country", "?"); org = d.get("org", "?")
    except Exception as e:
        log.info("[PROBE] публичный IP узнать не удалось: %s", type(e).__name__)
    if ip:
        log.info("[PROBE] публичный IP контейнера: %s (%s), хостер: %s", ip, country, org)
    try:
        loop = asyncio.get_event_loop()
        t0 = time.monotonic()
        infos = await loop.getaddrinfo("fgis.gost.ru", 443)
        addr = infos[0][4][0] if infos else "?"
        log.info("[PROBE] DNS ок за %.1f с: fgis.gost.ru -> %s", time.monotonic() - t0, addr)
    except Exception as e:
        log.error("[PROBE] DNS не разрешился: %s", type(e).__name__)
        return
    try:
        t0 = time.monotonic()
        fut = loop.open_connection("fgis.gost.ru", 443)
        reader, writer = await asyncio.wait_for(fut, timeout=10)
        log.info("[PROBE] TCP 443 ок за %.1f с — соединение с АРШИН установлено",
                 time.monotonic() - t0)
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass
    except Exception as e:
        log.error("[PROBE] TCP-соединение не установлено — пакеты до сервера не доходят "
                  "(файрвол/блокировка исходящих/сервер игнорирует IP контейнера): %s",
                  type(e).__name__)

# ----------------------------------------------------------------------------
# Клиент ФГИС "АРШИН"
# ----------------------------------------------------------------------------
_last_call = [0.0]

async def _arshin_attempt(session, url, params, ssl_arg, timeout_s):
    async with session.get(url, params=params,
                           timeout=aiohttp.ClientTimeout(total=timeout_s),
                           ssl=ssl_arg) as r:
        text = await r.text()
        log.info("[ARSHIN] status=%s", r.status)
        if ARSHIN_DEBUG:
            log.info("[ARSHIN] BODY: %s", text[:2000])
        if r.status != 200:
            return {"error": f"HTTP {r.status}"}
        try:
            return json.loads(text)
        except json.JSONDecodeError:
            return {"error": "не-JSON ответ"}

async def arshin_get(path, params):
    now = time.monotonic()
    wait = max(0.0, 0.6 - (now - _last_call[0]))
    if wait:
        await asyncio.sleep(wait)
    _last_call[0] = time.monotonic()
    url = f"{ARSHIN_BASE}{path}"
    log.info("[ARSHIN] GET %s %s", path, params)

    ssl_variants = [
        ("SECLEVEL=1", _ctx_seclevel(1)),
        ("SECLEVEL=0", _ctx_seclevel(0)),
        ("без проверки", _INSECURE_SSL_CTX),
    ]
    conn = aiohttp.TCPConnector()
    async with aiohttp.ClientSession(
            headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                     "Accept": "application/json"},
            connector=conn,
            proxy=(ARSHIN_PROXY or None)) as session:
        for name, ctx in ssl_variants:
            try:
                return await _arshin_attempt(session, url, params, ctx, ARSHIN_TIMEOUT)
            except asyncio.TimeoutError:
                log.warning("[ARSHIN] попытка %s: тайм-аут %.0f с", name, ARSHIN_TIMEOUT)
            except aiohttp.ClientError as e:
                log.warning("[ARSHIN] попытка %s: %s: %s", name, type(e).__name__, e)
        return {"error": "сервер не отвечает (сеть/TLS)"}

def _items_of(resp):
    if not isinstance(resp, dict):
        return []
    if resp.get("error"):
        return []
    r = resp.get("result")
    if isinstance(r, dict):
        items = r.get("items") or r.get("results") or []
    else:
        items = resp.get("items") or resp.get("results") or []
    return items if isinstance(items, list) else []

def _count_of(resp):
    if isinstance(resp, dict):
        r = resp.get("result")
        if isinstance(r, dict):
            return int(r.get("count") or 0)
        return int(resp.get("count") or 0)
    return 0

def _err_of(resp):
    if isinstance(resp, dict):
        return resp.get("error") or ""
    return ""

def type_variants(t):
    """Варианты написания типа: как есть, ВЕРХНИЙ, слитно, без дефисов, со вставкой пробела."""
    t = (t or "").strip()
    out, seen = [], set()
    def add(v):
        v = v.strip()
        if not v or v in out:
            return
        out.append(v)
        u = v.upper()
        if u != v and u not in out:
            out.append(u)
    if not t:
        return out
    add(t)
    nospace = t.replace(" ", "").replace("-", "").replace(".", "")
    add(nospace)
    m = re.match(r"^([А-Яа-яЁёA-Za-z]+)(\d.*)$", t)
    if m:
        add(f"{m.group(1)} {m.group(2)}")
    return out

async def search_vri(data):
    """Каскад поисков по реестру поверок. Возвращает (items, err, hint)."""
    year = data["дата"][:4] if data.get("дата") else None
    num = (data.get("зав№") or "").strip()
    typ = (data.get("тип") or "").strip()
    results, last_err, hint = [], "", ""
    tried = set()

    def base_params():
        p = {"rows": 20}
        if num:
            p["mi_number"] = num
        if year:
            p["year"] = year
        if data.get("дата"):
            p["verification_date_start"] = data["дата"]
            p["verification_date_end"] = data["дата"]
        return p

    async def try_params(p):
        nonlocal results, last_err, hint
        key = json.dumps(p, sort_keys=True)
        if key in tried or len(p) <= 1:  # только rows — слишком широкий запрос
            if len(p) <= 1:
                hint = hint or "too_many"
            return bool(results)
        tried.add(key)
        resp = await arshin_get("/eapi/vri", p)
        items = _items_of(resp)
        if items:
            results = items
            return True
        last_err = _err_of(resp) or last_err
        if _count_of(resp) > 100000:
            hint = hint or "too_many"
        return False

    # 1) атрибутивный поиск: зав№ + даты/год + тип (варианты написания)
    for v in (type_variants(typ) or [None]):
        p = base_params()
        if v:
            p["mit_notation"] = v
        if await try_params(p):
            return results, "", ""

    # 2) то же без типа
    if typ:
        if await try_params(base_params()):
            return results, "", ""

    # 3) без дат и года
    p = {k: v for k, v in base_params().items()
         if k not in ("year", "verification_date_start", "verification_date_end")}
    if await try_params(p):
        return results, "", ""

    # 4) полнотекстовый поиск по зав№
    if num:
        for yr in ([year, None] if year else [None]):
            p = {"search": num, "rows": 20}
            if yr:
                p["year"] = yr
            if await try_params(p):
                return results, "", ""
        # зав№ без даты у АРШИНа работает неустойчиво — не сваливаемся в поиск по типу
        return results, last_err, (hint or "add_year")

    # 5) полнотекстовый поиск по типу (только когда зав№ не задан)
    for v in type_variants(typ):
        if await try_params({"search": v, "rows": 20}):
            return results, "", ""

    return results, last_err, hint

async def search_mit(data):
    """Госреестр типов: полнотекстовый search по всем заполненным полям и вариантам типа."""
    filled = {k: v for k, v in data.items() if v}
    if not filled or list(filled) == ["год выпуска"]:
        return [], "", "уточните"
    queries, seen = [], set()
    for v in type_variants(data.get("тип", "")):
        queries.append(v)
    for key in ("наименование", "производитель", "госреестр"):
        v = (data.get(key) or "").strip()
        if v:
            queries.append(v)
    last_err = ""
    for q in queries:
        q = q.strip()
        if not q or q.lower() in seen:
            continue
        seen.add(q.lower())
        resp = await arshin_get("/eapi/mit", {"search": q, "rows": 20})
        items = _items_of(resp)
        if items:
            return items, "", ""
        last_err = _err_of(resp) or last_err
    return [], last_err, ""

def fmt_date(s):
    try:
        return datetime.strptime(s[:10], "%Y-%m-%d").strftime("%d.%m.%Y")
    except Exception:
        return s or "—"

def sort_results(items, data):
    def score(it):
        blob = json.dumps(it, ensure_ascii=False).lower()
        return sum(1 for v in data.values() if v and str(v).lower() in blob)
    def dt(it):
        for k in ("verification_date", "valid_date"):
            if it.get(k):
                return str(it[k])
        return ""
    return sorted(items, key=lambda it: (-score(it), dt(it)), reverse=True)[:RESULTS_LIMIT]

def vri_card(it):
    vri_id = it.get("vri_id") or it.get("id") or ""
    num = it.get("result_docnum") or it.get("arshin_number") or ""
    lines = [
        "—" * 24,
        f"Зав. №: {it.get('mi_number') or '—'}",
        f"Тип: {it.get('mi_modification') or it.get('mit_notation') or '—'}",
        f"Наименование: {it.get('mi_title') or it.get('mit_title') or '—'}",
        f"Поверитель: {it.get('org_title') or '—'}",
        f"Дата поверки: {fmt_date(it.get('verification_date') or '')}",
        f"Действительна до: {fmt_date(it.get('valid_date') or '')}",
        f"№ госреестра: {it.get('mit_number') or it.get('reg_number') or '—'}",
    ]
    res = it.get("applicability")
    if res is not None:
        ok = res in (True, 1, "1", "true", "True", "Пригоден")
        lines.append("Результат: пригоден" if ok else f"Результат: {res}")
    if num:
        lines.append(f"№ свидетельства: {num}")
    if vri_id:
        lines.append(f"[Запись о поверке]({ARSHIN_BASE}/cm/results/{vri_id})")
    return "\n".join(lines)

def mit_card(it):
    reg = it.get("number") or it.get("reg_number") or ""
    title = it.get("title") or it.get("mi_title") or "—"
    notation = it.get("notation") or it.get("mi_notation") or it.get("mi_modification") or "—"
    manuf = it.get("manufacturers") or it.get("manufacturer") or "—"
    valid_to = fmt_date(it.get("valid_to") or "")
    lines = [
        "—" * 24,
        f"№ Госреестра: {reg or '—'}",
        f"Наименование: {title}",
        f"Обозначение типа: {notation}",
        f"Производитель: {manuf}",
    ]
    if valid_to and valid_to != "—":
        lines.append(f"Действителен до: {valid_to}")
    if reg:
        lines.append(f"[Карточка типа в реестре]({ARSHIN_BASE}/cm/er/it/{reg})")
    return "\n".join(lines)

# ----------------------------------------------------------------------------
# Распознавание номера свидетельства
# ----------------------------------------------------------------------------
CERT_RE = re.compile(
    r"[СсCc]\s*[-–—]\s*([А-Яа-яA-Za-zЁё]{1,10})\s*/\s*(\d{2}[.\-]\d{2}[.\-]\d{4})\s*/\s*(\d{4,12})"
)

def cert_card(text):
    m = CERT_RE.search(text or "")
    if not m:
        return None
    code, dstr, num = m.group(1), m.group(2), m.group(3)
    num_norm = re.sub(r"\D", "", num)
    try:
        dd, mm, yy = re.split(r"[.\-]", dstr)
        d = f"{dd}.{mm}.{yy}"
    except Exception:
        d = dstr
    docnum = f"С-{code}/{dstr}/{num}"
    log.info("[CERT] распознан номер свидетельства: %s", docnum)
    return "\n".join([
        "🔗 Найдена запись по номеру свидетельства",
        f"№ свидетельства: {docnum}",
        f"Дата поверки: {d}",
        f"[Открыть запись о поверке]({ARSHIN_BASE}/cm/results/1-{num_norm})",
        "",
        "Если ссылка не открывается — пришлите зав. № прибора и год поверки.",
    ])

# ----------------------------------------------------------------------------
# Парсер ввода
# ----------------------------------------------------------------------------
VRI_FIELDS = ["зав№", "тип", "наименование", "поверитель", "дата"]
MIT_FIELDS = ["тип", "наименование", "производитель", "год выпуска", "госреестр"]

def _norm(s):
    return s.strip().lower().replace(".", "").replace("№", "").replace(" ", "")

FIELD_ALIASES = {
    "зав": "зав№", "завн": "зав№", "заводской": "зав№", "заводскойномер": "зав№",
    "тип": "тип", "типси": "тип",
    "наименование": "наименование", "си": "наименование",
    "поверитель": "поверитель", "орг": "поверитель",
    "дата": "дата", "датаповерки": "дата",
    "производитель": "производитель", "завод": "производитель",
    "год": "год выпуска", "годвыпуска": "год выпуска",
    "госреестр": "госреестр", "нгосреестра": "госреестр",
    "регномер": "госреестр", "номер": "госреестр",
}

def _looks_like_date(s):
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%d.%m.%y"):
        try:
            datetime.strptime(s.strip(), fmt)
            return True
        except ValueError:
            continue
    return False

def _looks_like_year(s):
    return bool(re.fullmatch(r"(19|20)\d{2}", (s or "").strip()))

def _looks_like_regnum(s):
    s = (s or "").strip()
    if "-" in s:
        return bool(re.fullmatch(r"\d{4,7}-\d{1,3}", s))
    return bool(re.fullmatch(r"\d{5,7}", s))

_ORG_FORM = re.compile(r"^(ПАО|ОАО|ООО|АО|ЗАО|ФГУП|ФГБУ|ФГБУН|НИИ|ГНЦ)\b", re.IGNORECASE)

def _strip_prefix(val, field):
    pref = re.sub(r"[^\w№а-яА-ЯёЁ\- ]", "", field).strip()
    m = re.match(r"^\s*([А-Яа-яёЁ]{2,15}(?:№|\.)?\s+)(.+)$", val)
    if m and _norm(m.group(1)) == _norm(pref):
        return m.group(2).strip()
    return val

def parse_input(raw, fields):
    raw = raw.strip().strip("·").strip()
    result = {}
    has_colon = any(":" in c for c in raw.split(","))
    if has_colon:
        for chunk in raw.split(","):
            chunk = chunk.strip()
            if not chunk:
                continue
            if ":" in chunk:
                key, _, val = chunk.partition(":")
                val = val.strip()
                target = FIELD_ALIASES.get(_norm(key))
                if target is None:
                    for f in fields:
                        if _norm(f) == _norm(key):
                            target = f
                            break
                if target and val and val != "-":
                    result[target] = val
            else:
                m = re.match(r"^([А-Яа-яёЁ]{2,15}(?:№|\.)?)\s+(.+)$", chunk)
                if m:
                    target = FIELD_ALIASES.get(_norm(m.group(1)))
                    if target is None:
                        for f in fields:
                            if _norm(f) == _norm(m.group(1)):
                                target = f
                                break
                    if target in fields and m.group(2).strip() not in ("", "-"):
                        result[target] = m.group(2).strip()
    else:
        parts = [p.strip() for p in raw.split(",")]
        for f, val in zip(fields, parts):
            val = _strip_prefix(val, f)
            if val not in ("", "-"):
                result[f] = val

    # умные поправки: значения, попавшие не в свои поля
    for f, val in list(result.items()):
        if val and _looks_like_date(val) and f != "дата" and "дата" in fields:
            if "дата" not in result:
                result["дата"] = val
            del result[f]
    if "госреестр" in fields:
        for f, val in list(result.items()):
            if val and f != "госреестр" and _looks_like_regnum(val) and "госреестр" not in result:
                result["госреестр"] = val
                del result[f]
    for f, val in list(result.items()):
        if val and _looks_like_year(val) and f != "год выпуска" and "год выпуска" in fields:
            if "год выпуска" not in result:
                result["год выпуска"] = val
            del result[f]
    for f, val in list(result.items()):
        if val and _looks_like_year(val) and "год выпуска" not in fields:
            if f == "дата":
                continue
            if "дата" in fields and "дата" not in result:
                result["дата"] = val
            del result[f]
    if "производитель" in fields and not result.get("производитель"):
        for f in ("наименование", "тип"):
            v = (result.get(f) or "").strip()
            if v and _ORG_FORM.search(v):
                result["производитель"] = v
                del result[f]
                break
    if "тип" in fields and not result.get("тип"):
        v = (result.get("наименование") or "").strip()
        if v and " " not in v:
            result["тип"] = v
            del result["наименование"]
    if "зав№" in fields and "тип" in fields:
        v1, v2 = result.get("зав№"), result.get("тип")
        if v1 and v2 and not any(ch.isdigit() for ch in v1) and v2.replace("-", "").isdigit():
            result["зав№"], result["тип"] = v2, v1
    if "зав№" in fields and "тип" in fields:
        v1, v2 = result.get("зав№"), result.get("тип")
        if not v1 and v2 and v2.replace("-", "").isdigit():
            result["зав№"] = v2
            del result["тип"]
    return result

def normalize(data):
    out = dict(data)
    if out.get("зав№"):
        out["зав№"] = re.sub(r"^\s*зав\.?\s*№?\s*", "", out["зав№"], flags=re.IGNORECASE).strip()
    if out.get("дата"):
        d = out["дата"].strip()
        try:
            out["дата"] = datetime.strptime(d, "%d.%m.%Y").strftime("%Y-%m-%d")
        except ValueError:
            pass
    if out.get("год выпуска"):
        y = out["год выпуска"].strip()
        if y.isdigit() and len(y) == 2:
            out["год выпуска"] = ("20" if int(y) < 50 else "19") + y
    return out

# ----------------------------------------------------------------------------
# Счётчик обращений (канал)
# ----------------------------------------------------------------------------
counter = 0
form_mid = ""
_channel_warned = [False]
FORM_TEXT = "📊 Обращений к боту: {n}"
FORM_MARK = "Обращений к боту:"

def _extract_mid(msg):
    if not isinstance(msg, dict):
        return ""
    m = msg.get("message") or {}
    body = m.get("body") or {}
    for cand in (body.get("mid"), m.get("mid"), msg.get("mid")):
        if cand:
            return str(cand)
    return ""

async def channel_init(client):
    global counter, form_mid
    if not CHANNEL_CHAT_ID:
        log.warning("[CHANNEL] CHANNEL_CHAT_ID не задан — счётчик отключён. "
                    "Задайте переменную в Bothhost.")
        return
    log.info("[CHANNEL] старт: chat_id=%s form_mid(env)=%r", CHANNEL_CHAT_ID, CHANNEL_FORM_MID)
    if CHANNEL_FORM_MID:
        form_mid = CHANNEL_FORM_MID
    # ищем форму среди последних сообщений канала
    try:
        hist = await client._request("GET", f"/chats/{CHANNEL_CHAT_ID}/messages", {"count": 30})
        msgs = []
        if isinstance(hist, dict):
            msgs = hist.get("messages") or []
        elif isinstance(hist, list):
            msgs = hist
        for m in reversed(msgs or []):
            body = (m.get("body") or {})
            text = body.get("text") or ""
            if FORM_MARK in text:
                if not form_mid:
                    form_mid = str(body.get("mid") or m.get("mid") or "")
                mm = re.search(r"Обращений к боту:\s*(\d+)", text)
                if mm:
                    counter = int(mm.group(1))
                log.info("[CHANNEL] форма найдена в канале: mid=%s счётчик=%d", form_mid, counter)
                break
    except Exception as e:
        log.warning("[CHANNEL] скан истории не удался: %s: %s", type(e).__name__, e)
    if not form_mid:
        msg = await client.send(CHANNEL_CHAT_ID, FORM_TEXT.format(n=counter))
        form_mid = _extract_mid(msg)
        if form_mid:
            log.info("[CHANNEL] опубликована новая форма: mid=%s", form_mid)
        else:
            log.warning("[CHANNEL] публикация формы не удалась (нет прав на канал?) — "
                        "задайте CHANNEL_FORM_MID вручную")
    log.info("[CHANNEL] итог старта: chat_id=%s form_mid=%s счётчик=%d",
             CHANNEL_CHAT_ID, form_mid or "—", counter)

async def channel_bump(client):
    global counter
    counter += 1
    if not (CHANNEL_CHAT_ID and form_mid):
        if not _channel_warned[0]:
            log.warning("[CHANNEL] счётчик не обновляется: chat_id=%s, form_mid=%s. "
                        "Задайте CHANNEL_CHAT_ID в Bothhost — бот опубликует форму и запомнит её.",
                        CHANNEL_CHAT_ID or "—", form_mid or "None")
            _channel_warned[0] = True
        return
    resp = await client.edit(CHANNEL_CHAT_ID, form_mid, FORM_TEXT.format(n=counter))
    if resp is not None:
        log.info("[CHANNEL] форма обновлена: счётчик %d", counter)

# ----------------------------------------------------------------------------
# Состояния и интерфейс
# ----------------------------------------------------------------------------
MODE_NONE, MODE_INPUT = 0, 1
user_state = {}

BLANK = ("введите известные данные СИ через запятую (минимум 2 поля), "
         "неизвестные — пропустите запятой:\n{fields}\n\nПример: {example}\n\n"
         "Совет: по зав. № ищите вместе с годом поверки. Можно прислать номер "
         "свидетельства (например, С-ВСП/16-08-2024/363438522) — бот откроет запись.")

def form_text(fields):
    return BLANK.format(fields=", ".join(fields), example=", ".join(fields))

def kbd(form_msg_id, ready):
    label = "✅ Найти" if ready else "Найти (заполните минимум 2 поля)"
    return [[
        {"type": "callback", "text": label, "payload": "find:" + form_msg_id},
        {"type": "link", "text": "Назад", "url": CHANNEL_URL},
    ]]

def result_text(items, kind):
    header = "Результаты поиска (ФГИС «АРШИН»):\n"
    cards = [vri_card(it) if kind == "vri" else mit_card(it) for it in items]
    return header + "\n".join(cards)

MENU_KBD = [[
    {"type": "callback", "text": "Сведения о поверке СИ", "payload": "menu:vri"},
    {"type": "callback", "text": "Госреестр СИ", "payload": "menu:mit"},
]]

async def show_menu(client, chat_id):
    await client.send(chat_id, "Выберите направление поиска в ФГИС «АРШИН»:", MENU_KBD)

async def show_form(client, chat_id, kind):
    fields = VRI_FIELDS if kind == "vri" else MIT_FIELDS
    st = user_state.get(chat_id) or {}
    st.update(mode=MODE_INPUT, kind=kind, fields=fields, data={})
    user_state[chat_id] = st
    msg = await client.send(chat_id, form_text(fields), kbd("", False))
    st["form_msg_id"] = _extract_mid(msg)
    return st

async def handle_text(client, chat_id, text):
    # номер свидетельства — приоритетнее всего
    card = cert_card(text)
    if card:
        await client.send(chat_id, card)
        await channel_bump(client)
        return
    st = user_state.get(chat_id)
    if st and st.get("mode") == MODE_INPUT:
        data = parse_input(text, st["fields"])
        filled = sum(1 for v in data.values() if v)
        if filled < 2:
            await client.send(chat_id,
                              f"Заполнено полей: {filled}, нужно минимум 2.\n" + form_text(st["fields"]),
                              kbd(st.get("form_msg_id", ""), False))
            return
        st["data"] = data
        summary = "; ".join(f"{k}: {v}" for k, v in data.items())
        await client.send(chat_id,
                          f"Распознано: {summary}\nНажмите «✅ Найти» для запуска поиска.",
                          kbd(st.get("form_msg_id", ""), True))
        return
    await show_menu(client, chat_id)

async def handle_callback(client, chat_id, payload):
    if payload.startswith("menu:"):
        await show_form(client, chat_id, payload.split(":", 1)[1])
        return
    if payload.startswith("find:"):
        st = user_state.get(chat_id)
        if not st or not st.get("data"):
            await show_menu(client, chat_id)
            return
        kind = st["kind"]
        data = normalize(st["data"])
        await client.send(chat_id, "Ищу в ФГИС «АРШИН»…")
        if kind == "vri":
            items, err, hint = await search_vri(data)
        else:
            items, err, hint = await search_mit(data)
        if not items:
            if kind == "vri" and hint == "add_year" and data.get("зав№"):
                msg = (f"Записей с зав. № {data['зав№']} не найдено.\n"
                       "Поиск по зав. № надёжен вместе с годом поверки — добавьте год и повторите.")
            elif hint == "too_many":
                msg = "Найдено слишком много записей (>100 тыс). Уточните зав. №, тип или наименование."
            elif kind == "mit" and hint == "уточните":
                msg = "Одного года мало — укажите тип, наименование, производителя или № госреестра."
            else:
                msg = "Ничего не нашлось, уточните пожалуйста данные"
                if err:
                    msg += f"\nПричина: {err}"
            await client.send(chat_id, msg,
                              [[{"type": "callback", "text": "Заполнить форму заново",
                                 "payload": f"menu:{kind}"}]])
            await channel_bump(client)
            return
        text = result_text(sort_results(items, data), kind)
        await client.send(chat_id, text)
        log.info("[MAX] ответ: %d карточек, длина текста %d",
                 min(len(items), RESULTS_LIMIT), len(text[:4000]))
        await channel_bump(client)

# ----------------------------------------------------------------------------
# Главный цикл
# ----------------------------------------------------------------------------
async def main():
    client = MaxClient(TOKEN)
    me = None
    while not isinstance(me, dict):
        me = await client._request("GET", "/me")
        if not isinstance(me, dict):
            log.warning("/me не отвечает — повтор через 15 с")
            await asyncio.sleep(15)
    log.info("BUILD %s", BUILD)
    log.info("Бот: %s (@%s)", me.get("name", ""), me.get("username", ""))
    log.info("Бот запущен, жду обновления...")

    asyncio.create_task(run_probes())
    asyncio.create_task(channel_init(client))

    marker = None
    last_beat = time.monotonic()
    while True:
        try:
            updates = await client.get_updates(marker)
        except Exception as e:
            log.warning("[MAX] цикл опроса: %s: %s", type(e).__name__, e)
            await asyncio.sleep(3)
            continue
        if not updates:
            if time.monotonic() - last_beat > 300:
                log.info("[MAX] опрос жив: обновлений нет (heartbeat)")
                last_beat = time.monotonic()
            await asyncio.sleep(1)
            continue
        marker = updates.get("marker", marker)
        events = updates.get("updates", [])
        log.info("[MAX] получено обновлений: %d", len(events))
        for ev in events:
            typ = ev.get("update_type")
            log.info("[MAX] событие: %s", json.dumps(ev, ensure_ascii=False)[:1200])
            try:
                if typ == "message_created":
                    msg = ev.get("message") or {}
                    chat_id = ((msg.get("recipient") or {}).get("chat_id")
                               or (msg.get("sender") or {}).get("user_id"))
                    text = (msg.get("body") or {}).get("text", "")
                    if chat_id is not None and text:
                        await handle_text(client, chat_id, text)
                elif typ == "message_callback":
                    cb = ev.get("callback") or {}
                    msg = ev.get("message") or {}
                    payload = cb.get("payload", "")
                    chat_id = ((msg.get("recipient") or {}).get("chat_id")
                               or (((cb.get("message") or {}).get("recipient") or {}).get("chat_id"))
                               or (cb.get("user") or {}).get("user_id"))
                    log.info("[MAX] нажата кнопка: callback_id=%s payload=%r chat_id=%s",
                             cb.get("callback_id"), payload, chat_id)
                    if chat_id is None:
                        continue
                    try:
                        await client.answer(cb.get("callback_id", ""))
                    except Exception:
                        pass
                    await handle_callback(client, chat_id, payload)
                elif typ == "bot_started":
                    kind = (ev.get("payload") or "").strip()
                    chat_id = ev.get("chat_id")
                    if chat_id is None:
                        continue
                    log.info("[MAX] bot_started: chat_id=%s payload=%r", chat_id, kind)
                    if kind in ("vri", "mit"):
                        await show_form(client, chat_id, kind)
                    else:
                        await show_menu(client, chat_id)
            except Exception:
                log.exception("Ошибка обработки обновления")

if __name__ == "__main__":
    asyncio.run(main())
