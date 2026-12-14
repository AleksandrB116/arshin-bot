# -*- coding: utf-8 -*-
"""
Бот MAX -> ФГИС "АРШИН".
Сценарий: закреплённая стартовая форма в канале -> диплинк ?start=vri|mit ->
личный диалог -> форма ввода -> поиск в АРШИНе -> результаты -> автоочистка.
Прямые обращения без канала обслуживаются только для владельца (OWNER_ID).
Счётчик обращений хранится в файле и восстанавливается из закреплённой формы.
Авторизация MAX: заголовок Authorization (токен НЕ передаётся в URL).
"""

import os
import re
import time
import json
import asyncio
import logging
import ssl
from datetime import datetime, timedelta

import aiohttp

# ----------------------------------------------------------------------------
# SSL-контексты
# ----------------------------------------------------------------------------
def _ctx_unverified():
    ctx = ssl.create_default_context()
    ctx.check_hostname = False
    ctx.verify_mode = ssl.CERT_NONE
    return ctx

def _ctx_seclevel(level):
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
CHANNEL_URL = os.getenv("CHANNEL_URL", "https://max.ru/channel_metrology_ru")
CHANNEL_CHAT_ID = int(os.getenv("CHANNEL_CHAT_ID", "0") or 0)
OWNER_ID = int(os.getenv("OWNER_ID", "0") or 0)
CLEANUP_MINUTES = float(os.getenv("CLEANUP_MINUTES", "15"))
COUNTER_FILE = os.getenv("COUNTER_FILE", "counter.json")
CHANNELS_FILE = os.getenv("CHANNELS_FILE", "channels.json")
ARSHIN_DEBUG = os.getenv("ARSHIN_DEBUG", "0") == "1"
ARSHIN_PROXY = os.getenv("ARSHIN_PROXY", "").strip()
ARSHIN_TIMEOUT = float(os.getenv("ARSHIN_TIMEOUT", "60"))
RESULTS_LIMIT = 5
ARSHIN_BASE = "https://fgis.gost.ru/fundmetrology"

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
    def __init__(self, token):
        self.base = MAX_API
        self.headers = {"Authorization": token}

    async def _request(self, method, path, params=None, payload=None, tries=3, poll=False):
        url = f"{self.base}{path}"
        conn = aiohttp.TCPConnector(ssl=_INSECURE_SSL_CTX)
        async with aiohttp.ClientSession(headers=self.headers, connector=conn) as session:
            for attempt in range(tries):
                try:
                    to = aiohttp.ClientTimeout(total=35 if poll else 30)
                    http = getattr(session, method.lower())
                    async with http(url, params=params, json=payload if payload is not None else None,
                                    timeout=to) as r:
                        body = await r.text()
                        if r.status == 401 and "verify.token" in body:
                            log.error("[MAX] 401 verify.token: токен неверен")
                            return None
                        if r.status >= 500:
                            await asyncio.sleep(1 + attempt)
                            continue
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
        params = {"types": ("message_created,message_callback,bot_started,"
                            "bot_added,bot_removed,dialog_cleared,dialog_removed"),
                  "limit": 100, "timeout": 25}
        if marker:
            params["marker"] = marker
        return await self._request("GET", "/updates", params, poll=True)

    async def send(self, chat_id, text, keyboard=None, notify=True):
        payload = {"text": text[:4000], "notify": notify}
        if keyboard:
            payload["attachments"] = [
                {"type": "inline_keyboard", "payload": {"buttons": keyboard}}
            ]
        return await self._request("POST", "/messages", {"chat_id": chat_id}, payload)

    async def edit_message(self, message_id, text, keyboard=None):
        payload = {"text": text[:4000], "format": "markdown"}
        if keyboard:
            payload["attachments"] = [
                {"type": "inline_keyboard", "payload": {"buttons": keyboard}}
            ]
        return await self._request("PUT", "/messages", {"message_id": message_id}, payload)

    async def delete_message(self, message_id):
        return await self._request("DELETE", "/messages", {"message_id": message_id})

    async def get_pinned(self, chat_id):
        return await self._request("GET", f"/chats/{chat_id}/pin")

    async def pin_message(self, chat_id, message_id):
        return await self._request("PUT", f"/chats/{chat_id}/pin", {"message_id": message_id})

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
        log.info("[PROBE] публичный IP узнать не удалось: %s: %s", type(e).__name__, e)
    if ip:
        log.info("[PROBE] публичный IP контейнера: %s (%s), хостер: %s", ip, country, org)
    try:
        loop = asyncio.get_event_loop()
        t0 = time.monotonic()
        infos = await loop.getaddrinfo("fgis.gost.ru", 443)
        addr = infos[0][4][0] if infos else "?"
        log.info("[PROBE] DNS ок за %.1f с: fgis.gost.ru -> %s", time.monotonic() - t0, addr)
    except Exception as e:
        log.error("[PROBE] DNS не разрешился: %s: %s", type(e).__name__, e)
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
                  "(файрвол/блокировка исходящих/сервер игнорирует IP контейнера): %s: %s",
                  type(e).__name__, e)

# ----------------------------------------------------------------------------
# Счётчик обращений
# ----------------------------------------------------------------------------
class Counter:
    def __init__(self, path):
        self.path = path
        self.value = 0
        self._load()

    def _load(self):
        try:
            if os.path.exists(self.path):
                with open(self.path, "r", encoding="utf-8") as f:
                    self.value = int(json.load(f).get("count", 0))
                log.info("[COUNTER] загружен из файла: %d", self.value)
        except Exception as e:
            log.warning("[COUNTER] файл не прочитан: %s: %s", type(e).__name__, e)

    def save(self):
        try:
            with open(self.path, "w", encoding="utf-8") as f:
                json.dump({"count": self.value}, f)
        except Exception as e:
            log.warning("[COUNTER] не удалось сохранить: %s: %s", type(e).__name__, e)

    def increment(self):
        self.value += 1
        self.save()
        return self.value

    def set(self, n):
        if n > self.value:
            self.value = n
            self.save()

counter = Counter(COUNTER_FILE)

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

def _err_of(resp):
    if isinstance(resp, dict):
        return resp.get("error") or ""
    return ""

def type_variants(t):
    t = (t or "").strip()
    if not t:
        return [""]
    if " " in t or "-" in t:
        return [t]
    letters = re.sub(r"[^0-9A-Za-zА-Яа-яЁё]", "", t)
    if letters and any(ch.isdigit() for ch in letters) and len(letters) > 1:
        m = re.match(r"^([^0-9]+)([0-9].*)$", t)
        if m:
            return [m.group(1) + " " + m.group(2), m.group(1) + "-" + m.group(2), t]
    return [t]

def _norm_serial(v):
    s = re.sub(r"[\s\u00a0]+", "", str(v or "")).upper()
    if s.isdigit():
        return str(int(s))
    return s

def _serial_match(a, b):
    return _norm_serial(a) == _norm_serial(b) if a and b else False

def _words_in(text, value):
    """True, если каждое значимое слово значения встречается в тексте (регистр не важен)."""
    t = str(text or "").lower()
    words = [w for w in re.findall(r"[а-яёa-z0-9]{3,}", str(value or "").lower())]
    if not words:
        return True
    return all(w in t for w in words)

async def search_vri(data):
    """Каскад поисков по реестру поверок. Возвращает (items, err, info)."""
    last_err = ""
    ser = data.get("зав№", "")
    tvals = type_variants(data.get("тип", ""))
    vstart, vend = data.get("_vstart", ""), data.get("_vend", "")
    info = {"total": 0, "after_serial": None, "after_refine": None}

    attempts = []
    if ser or tvals or vstart:
        for t in tvals:
            p = {"rows": 20}
            if ser:
                p["mi_number"] = ser
            if t:
                p["mi_modification"] = t
            if vstart:
                p["verification_date_start"] = vstart
                p["verification_date_end"] = vend
            attempts.append(p)
        if ser:
            p = {"rows": 20, "mi_number": ser}
            if vstart:
                p["verification_date_start"] = vstart
                p["verification_date_end"] = vend
            attempts.append(p)
            attempts.append({"rows": 20, "mi_number": ser})
            attempts.append({"search": ser, "rows": 20})
            if vstart:
                attempts.append({"search": ser, "rows": 20, "year": vstart[:4]})

    items = []
    for p in attempts:
        resp = await arshin_get("/eapi/vri", p)
        items = _items_of(resp)
        if items:
            break
        last_err = _err_of(resp)

    if not items and not ser:
        # страховка: полнотекстовый по типу/наименованию
        for q in (data.get("тип"), data.get("наименование")):
            if not q:
                continue
            resp = await arshin_get("/eapi/vri", {"search": q, "rows": 20})
            items = _items_of(resp)
            if items:
                break
            last_err = _err_of(resp)

    if not items:
        return [], last_err, info

    info["total"] = _total_of(_items_of.__doc__ and None) or info.get("total", 0)
    return items, last_err, info

def _total_of(_):
    return 0

async def search_vri_full(data):
    """Обёртка: возвращает (items, err, info) с точным фильтром по зав№ и локальным уточнением."""
    items, err, info = await search_vri(data)
    if not items:
        return items, err, info
    ser = data.get("зав№", "")
    if ser:
        strict = [it for it in items if _serial_match(it.get("mi_number"), ser)]
        info["after_serial"] = len(strict)
        items = strict
        if not items:
            return [], err, info
    if items and (data.get("наименование") or data.get("поверитель")):
        refined = [it for it in items
                   if (not data.get("наименование") or _words_in(it.get("mit_title"), data["наименование"])
                       or _words_in(it.get("mit_notation"), data["наименование"]))
                   and (not data.get("поверитель") or _words_in(it.get("org_title"), data["поверитель"]))]
        info["after_refine"] = len(refined)
        if refined:
            items = refined
    if not info.get("total"):
        info["total"] = info.get("after_refine") or info.get("after_serial") or len(items)
    return items, err, info

def _total_of(_):
    return 0

async def search_mit(data):
    """Госреестр типов: полнотекстовый search по ключевым полям."""
    last_err = ""
    for key in ("госреестр", "тип", "наименование", "производитель"):
        q = data.get(key)
        if not q:
            continue
        resp = await arshin_get("/eapi/mit", {"search": q, "rows": 20})
        items = _items_of(resp)
        if items:
            return items, ""
        last_err = _err_of(resp)
    return [], last_err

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
        f"Тип: {it.get('mi_modification') or '—'}",
        f"Наименование: {it.get('mi_title') or '—'}",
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
    reg = it.get("reg_number") or it.get("number") or ""
    lines = [
        "—" * 24,
        f"№ госреестра: {reg or '—'}",
        f"Тип: {it.get('mi_modification') or it.get('notation') or '—'}",
        f"Наименование: {it.get('mi_title') or it.get('title') or '—'}",
        f"Производитель: {it.get('manufacturer') or it.get('mi_manufacturer') or '—'}",
    ]
    return "\n".join(lines)

# ----------------------------------------------------------------------------
# Парсер ввода
# ----------------------------------------------------------------------------
VRI_FIELDS = ["зав№", "тип", "наименование", "поверитель", "дата"]
MIT_FIELDS = ["тип", "наименование", "производитель", "год выпуска", "госреестr"]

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

_MONTHS = {
    "январ": 1, "феврал": 2, "март": 3, "апрел": 4, "ма": 5, "июн": 6,
    "июл": 7, "август": 8, "сентябр": 9, "октябр": 10, "ноябр": 11, "декабр": 12,
}

def _clean_date_str(s):
    s = (s or "").strip().lower().rstrip(".")
    s = re.sub(r"\s*(?:г|год|года|году)\s*$", "", s).strip()
    return s

def parse_date_input(s):
    """-> (человекочитаемо, дата_от ISO, дата_до ISO) или None."""
    s0 = _clean_date_str(s)
    if not s0:
        return None
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%d.%m.%y"):
        try:
            d = datetime.strptime(s0, fmt)
            iso = d.strftime("%Y-%m-%d")
            return d.strftime("%d.%m.%Y"), iso, iso
        except ValueError:
            pass
    m = re.fullmatch(r"(\d{1,2})\.(\d{4})", s0)
    if m:
        mo, y = int(m.group(1)), int(m.group(2))
        if 1 <= mo <= 12:
            start = datetime(y, mo, 1)
            end = (datetime(y + (mo == 12), mo % 12 + 1, 1) - timedelta(days=1))
            return f"{mo:02d}.{y}", start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
    for stem, num in _MONTHS.items():
        if s0.startswith(stem):
            ym = re.search(r"(19|20)\d{2}", s0)
            if ym:
                y = int(ym.group())
                start = datetime(y, num, 1)
                end = (datetime(y + (num == 12), num % 12 + 1, 1) - timedelta(days=1))
                return f"{num:02d}.{y}", start.strftime("%Y-%m-%d"), end.strftime("%Y-%m-%d")
    m = re.search(r"(19|20)\d{2}", s0)
    if m:
        y = int(m.group())
        return f"{y} год (весь)", f"{y}-01-01", f"{y}-12-31"
    return None

def _is_year(s):
    return bool(re.fullmatch(r"(19|20)\d{2}", _clean_date_str(s)))

def _looks_like_regnum(s):
    s = (s or "").strip()
    if "-" in s:
        return bool(re.fullmatch(r"\d{4,7}-\d{1,3}", s))
    return bool(re.fullmatch(r"\d{5,7}", s))

def _is_digits(v):
    return bool(re.fullmatch(r"\d[\d\s\-]{1,15}", (v or "").strip()))

_ORG_RE = re.compile(r"(фбу|фгбу|фгуп|ооо|оао|зао|пао|\bао\b|ниии|нии|гнц|\bцсм\b|"
                     r"центр\s+стандартизации|метрологи|метролог)", re.IGNORECASE)

def _is_org(v):
    return bool(_ORG_RE.search(v or ""))

def _is_notation(v):
    """Похоже на обозначение типа: код, аббревиатура, цифры; НЕ обычное слово."""
    v = (v or "").strip()
    if not v or " " in v:
        return False
    letters = re.sub(r"[^0-9A-Za-zА-Яа-яЁё\-]", "", v)
    if not letters:
        return False
    if any(ch.isdigit() for ch in letters):
        return True
    if letters.isupper() and len(letters) <= 12:
        return True
    if not any(ch in "аеёиоуыэюяaeiouy" for ch in letters.lower()):
        return True
    return False

_CLASS_TO_FIELDS = {
    "дата": ["дата"],
    "год": ["год выпуска"],
    "рег№": ["госреестр", "зав№"],
    "цифры": ["зав№", "госреестр"],
    "орг": ["поверитель", "производитель", "наименование"],
    "нотация": ["тип", "производитель", "наименование", "зав№"],
    "текст": ["наименование", "поверитель", "производитель", "тип"],
}

def _classify(val, is_mit):
    d = parse_date_input(val)
    if d:
        if is_mit and _is_year(val):
            return "год"
        return "дата"
    if _looks_like_regnum(val):
        return "рег№"
    if _is_org(val):
        return "орг"
    if _is_digits(val):
        return "цифры"
    if _is_notation(val):
        return "нотация"
    if is_mit and re.fullmatch(r"[А-ЯЁA-Z]{2,15}", (val or "").strip()):
        return "орг"  # одиночное капс-слово: производитель (ЭЛЕМЕР, ОВЕН)
    return "текст"

def _best_field(val, fields, result, is_mit):
    klass = _classify(val, is_mit)
    for f in _CLASS_TO_FIELDS[klass]:
        if f in fields and f not in result:
            return f
    for f in fields:
        if f in ("дата", "год выпуска"):
            continue
        if f not in result:
            return f
    return None

_PREFIX_RE = re.compile(
    r"^(зав(?:одской)?\s*(?:номер|№?\.?|н)?|тип|наименование|си|поверитель|орг|"
    r"производитель|дата(?:поверки)?|год(?:выпуска)?|госреестр|"
    r"н(?:омер)?\s*госреестра|регномер|номер)\s*[№:.]?\s*", re.IGNORECASE)

def _strip_prefix(val):
    for _ in range(2):
        m = _PREFIX_RE.match(val)
        if m:
            val = val[m.end():].strip()
        else:
            break
    return val

def parse_input(raw, fields):
    raw = raw.strip().strip("·").strip()
    result = {}
    is_mit = "год выпуска" in fields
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
        for val in parts:
            val = _strip_prefix(val)
            if val not in ("", "-"):
                target = _best_field(val, fields, result, is_mit)
                if target:
                    result[target] = val

    # даты с любой точностью -> "дата" (или "год выпуска" в Госреестре)
    if "дата" in fields:
        for f, val in list(result.items()):
            if val and f != "дата" and parse_date_input(val) and not _is_year(val):
                if "дата" not in result:
                    result["дата"] = val
                del result[f]
    if "год выпуска" in fields and not result.get("год выпуска"):
        for f, val in list(result.items()):
            if val and _is_year(val):
                result["год выпуска"] = val
                del result[f]
                break
    # полные даты, попавшие в поля без "дата" (Госреестр) — отбрасываем
    for f, val in list(result.items()):
        if val and f not in ("дата", "год выпуска") and parse_date_input(val) and not _is_year(val):
            del result[f]
    return result

def _norm(s):
    return (s or "").strip().lower().replace(".", "").replace("№", "").replace(" ", "")

def normalize(data):
    out = dict(data)
    if out.get("зав№"):
        out["зав№"] = re.sub(r"^\s*зав\.?\s*№?\s*", "", out["зав№"], flags=re.IGNORECASE).strip()
    if out.get("дата"):
        pd = parse_date_input(out["дата"])
        if pd:
            out["_vstart"], out["_vend"] = pd[1], pd[2]
    if out.get("год выпуска"):
        y = out["год выпуска"].strip()
        if y.isdigit() and len(y) == 2:
            out["год выпуска"] = ("20" if int(y) < 50 else "19") + y
    return out

# ----------------------------------------------------------------------------
# Состояния и интерфейс
# ----------------------------------------------------------------------------
MODE_NONE, MODE_INPUT = 0, 1
user_state = {}
own_msgs = {}          # chat_id -> [(ts, mid)] — свои сообщения (для автоочистки)
channels_state = {}    # chat_id -> {"mid": ...} — формы в каналах
bot_username = ""

def is_owner(user_id):
    return bool(OWNER_ID and user_id == OWNER_ID)

FORM_HINT = ("введите известные данные СИ через запятую (минимум 2 поля), "
             "неизвестные — пропустите запятой:\n{fields}\n\n"
             "Подсказки:\n"
             "• дату можно указать с точностью до года (2024), месяца (11.2024) "
             "или дня (16.08.2024)\n"
             "• регистр букв не важен, наименование и поверителя можно писать не полностью\n"
             "• можно явно: тип: РМТ 79, поверитель: ФБУ ЦСМ Татарстан\n\n"
             "Пример: {example}")

def form_text(fields):
    example = ("10313157, РМТ 79, 2024" if fields is VRI_FIELDS
               else "77865-20, ЭЛЕМЕР, 2020")
    return FORM_HINT.format(fields=", ".join(fields), example=example)

def welcome_text():
    return ("🔬 Бот «Сведения о поверке СИ в АРШИН»\n"
            "Проверка поверки средства измерений и поиск типа СИ в Госреестре.\n\n"
            "Выберите направление поиска:")

def start_form_text():
    return (welcome_text() + "\n\n"
            "Как пользоваться:\n"
            "1. Нажмите нужную кнопку — бот откроется в личном диалоге\n"
            "2. Введите известные данные через запятую (минимум 2 поля)\n"
            "3. Получите результаты со ссылкой на запись в ФГИС «АРШИН»\n\n"
            f"📊 Обращений к боту: {counter.value}")

GATE_TEXT = ("Этот бот работает только через канал «Метрология.рф» 📖\n\n"
             "Откройте канал и воспользуйтесь закреплённой стартовой формой: "
             "«Проверить поверку» или «Госреестр СИ».\n\n" + CHANNEL_URL)

CLEAN_REMINDER = ("🗑 Переписка очищена.\n"
                  "Новый поиск — через закреплённую форму в канале.\n"
                  "Чтобы убрать диалог из списка чатов полностью: откройте профиль бота "
                  "→ «Удалить и остановить».")

def channel_kbd():
    base = f"https://max.ru/{bot_username}" if bot_username else CHANNEL_URL
    return [[
        {"type": "link", "text": "🔍 Проверить поверку",
         "url": base + ("?start=vri" if bot_username else "")},
        {"type": "link", "text": "📖 Госреестр СИ",
         "url": base + ("?start=mit" if bot_username else "")},
    ]]

def menu_kbd():
    return [[
        {"type": "callback", "text": "Сведения о поверке СИ", "payload": "menu:vri"},
        {"type": "callback", "text": "Госреестр СИ", "payload": "menu:mit"},
    ]]

def result_kbd(kind):
    return [[
        {"type": "callback", "text": "Заполнить форму заново", "payload": "menu:" + kind},
        {"type": "callback", "text": "🗑 Очистить переписку", "payload": "clean"},
    ]]

def extract_mid(resp):
     """Достаёт mid из ответа API: терпит и dict, и str, и вложенные варианты."""
    if resp is None:
        return ""
    if isinstance(resp, str):
        try:
            resp = json.loads(resp)
        except Exception:
            return ""
    if not isinstance(resp, dict):
        return ""
    m = resp.get("message") or resp
    if isinstance(m, str):
        try:
            m = json.loads(m)
        except Exception:
            m = {}
    if not isinstance(m, dict):
        return ""
    body = m.get("body")
    if isinstance(body, dict):
        mid = body.get("mid") or m.get("mid") or ""
    else:
        mid = m.get("mid") or ""
    return str(mid or "")

async def send_tracked(client, chat_id, text, keyboard=None):
    resp = await client.send(chat_id, text, keyboard)
    mid = extract_mid(resp)
    if mid:
        own_msgs.setdefault(chat_id, []).append((time.monotonic(), mid))
    return resp

def form_kbd(kind, ready):
    label = "✅ Найти" if ready else "Найти (заполните минимум 2 поля)"
    return [[
        {"type": "callback", "text": label, "payload": "find:" + kind},
        {"type": "link", "text": "Назад", "url": CHANNEL_URL},
    ]]

async def show_menu(client, chat_id):
    await send_tracked(client, chat_id, welcome_text(), menu_kbd())

async def show_form(client, chat_id, kind):
    fields = VRI_FIELDS if kind == "vri" else MIT_FIELDS
    st = user_state.get(chat_id) or {}
    st.update(mode=MODE_INPUT, kind=kind, fields=fields, data={})
    user_state[chat_id] = st
    msg = await send_tracked(client, chat_id, form_text(fields), form_kbd(kind, False))
    st["form_msg_id"] = extract_mid(msg)
    return st

async def handle_text(client, chat_id, text, sender_id):
    if OWNER_ID and not is_owner(sender_id):
        await send_tracked(client, chat_id, GATE_TEXT)
        return
    if text.strip() == "/start":
        await show_menu(client, chat_id)
        return
    st = user_state.get(chat_id)
    if st and st.get("mode") == MODE_INPUT:
        data = parse_input(text, st["fields"])
        filled = sum(1 for v in data.values() if v)
        if filled < 2:
            await send_tracked(client, chat_id,
                               f"Заполнено полей: {filled}, нужно минимум 2.\n" + form_text(st["fields"]),
                               form_kbd(st["kind"], False))
            return
        st["data"] = data
        summary = "; ".join(f"{k}: {v}" for k, v in data.items())
        await send_tracked(client, chat_id,
                           f"Распознано: {summary}\nНажмите «✅ Найти» для запуска поиска.",
                           form_kbd(st["kind"], True))
        return
    await show_menu(client, chat_id)

def result_text(items, kind, info):
    total = info.get("total") or len(items)
    header = ""
    if total > RESULTS_LIMIT:
        header = (f"Найдено записей: {total}. Выданы первые {len(items)} — "
                  f"стоит уточнить дополнительные данные (тип, дату, поверителя), "
                  f"чтобы сузить поиск.\n\n")
    elif info.get("after_refine") is not None and info["after_refine"] < info.get("after_serial") or 0:
        header = (f"После уточнения по вашим данным совпадений: {len(items)}\n\n")
    cards = [vri_card(it) if kind == "vri" else mit_card(it) for it in items]
    return header + "Результаты поиска (ФГИС «АРШИН»):\n" + "\n".join(cards)

async def handle_callback(client, chat_id, payload, sender_id):
    if payload.startswith("menu:"):
        await show_form(client, chat_id, payload.split(":", 1)[1])
        return
    if payload == "clean":
        user_state.pop(chat_id, None)
        for ts, mid in own_msgs.pop(chat_id, []):
            await client.delete_message(mid)
            await asyncio.sleep(0.6)
        await send_tracked(client, chat_id, CLEAN_REMINDER)
        return
    if payload.startswith("find:"):
        st = user_state.get(chat_id)
        kind = payload.split(":", 1)[1]
        if not st or not st.get("data") or st.get("kind") != kind:
            if OWNER_ID and not is_owner(sender_id):
                await send_tracked(client, chat_id, GATE_TEXT)
            else:
                await show_form(client, chat_id, kind)
            return
        data = normalize(st["data"])
        await send_tracked(client, chat_id, "Ищу в ФГИС «АРШИН»…")
        if kind == "vri":
            items, err, info = await search_vri_full(data)
        else:
            items, err = await search_mit(data)
            info = {"total": len(items)}
        counter.increment()
        asyncio.create_task(update_channel_counter(client))
        if not items:
            msg = "Ничего не нашлось, уточните пожалуйста данные"
            if kind == "vri" and info.get("after_serial") == 0:
                msg = (f"Записи с точным заводским номером {data.get('зав№', '')} не найдены "
                       f"(сервер вернул {info.get('total', 0)} совпадений по остальным полям — скрыты)")
            if err:
                msg += f"\nПричина: {err}"
            await send_tracked(client, chat_id, msg, result_kbd(kind))
            return
        await send_tracked(client, chat_id, result_text(sort_results(items, data), kind, info),
                           result_kbd(kind))

# ----------------------------------------------------------------------------
# Каналы: публикация и закрепление стартовой формы
# ----------------------------------------------------------------------------
def save_channels():
    try:
        with open(CHANNELS_FILE, "w", encoding="utf-8") as f:
            json.dump({str(k): v for k, v in channels_state.items()}, f)
    except Exception as e:
        log.warning("[CHANNEL] не удалось сохранить: %s: %s", type(e).__name__, e)

def load_channels():
    try:
        if os.path.exists(CHANNELS_FILE):
            with open(CHANNELS_FILE, "r", encoding="utf-8") as f:
                return {int(k): v for k, v in json.load(f).items()}
    except Exception:
        pass
    return {}

async def publish_channel_form(client, chat_id):
    resp = await send_tracked(client, chat_id, start_form_text(), channel_kbd())
    mid = extract_mid(resp)
    if not mid:
        log.warning("[CHANNEL] не удалось опубликовать форму: chat_id=%s", chat_id)
        return
    channels_state[chat_id] = {"mid": mid}
    save_channels()
    pin = await client.pin_message(chat_id, mid)
    ok = isinstance(pin, dict) and pin.get("success", True)
    if ok:
        log.info("[CHANNEL] форма опубликована и закреплена: chat_id=%s (запомните ID)", chat_id)
    else:
        log.warning("[CHANNEL] закрепление не удалось (нужно право «Закреплять сообщения»): %s — "
                    "закрепите пост вручную, удержанием", pin)

async def update_channel_counter(client):
    if not counter.value:
        return
    for chat_id, info in list(channels_state.items()):
        mid = info.get("mid")
        if not mid:
            continue
        resp = await client.edit_message(mid, start_form_text())
        if isinstance(resp, dict) and resp.get("success") is False:
            log.warning("[CHANNEL] счётчик не обновлён (нужно право «Редактировать сообщения»): %s",
                        resp.get("message"))
            return

async def restore_channel_state(client):
    global channels_state
    channels_state = load_channels()
    ids = [CHANNEL_CHAT_ID] if CHANNEL_CHAT_ID else []
    ids += [c for c in channels_state if c not in ids]
    for cid in ids:
        pin = await client.get_pinned(cid)
        msg = (pin or {}).get("message") or {}
        body = msg.get("body") or {}
        text = body.get("text") or ""
        mid = body.get("mid") or msg.get("mid")
        if mid:
            channels_state[cid] = {"mid": mid}
        m = re.search(r"Обращений[^0-9]*(\d+)", text)
        if m:
            counter.set(int(m.group(1)))
            log.info("[COUNTER] восстановлен из закреплённой формы: %d", counter.value)

# ----------------------------------------------------------------------------
# Автоочистка диалогов
# ----------------------------------------------------------------------------
async def cleanup_loop(client):
    while True:
        try:
            await asyncio.sleep(60)
            now = time.monotonic()
            for chat_id, msgs in list(own_msgs.items()):
                keep = []
                for ts, mid in msgs:
                    if now - ts >= CLEANUP_MINUTES * 60:
                        await client.delete_message(mid)
                        await asyncio.sleep(0.6)
                        log.info("[CLEAN] удалено своё сообщение: chat_id=%s mid=%s", chat_id, mid)
                    else:
                        keep.append((ts, mid))
                own_msgs[chat_id] = keep
        except Exception:
            log.exception("[CLEAN] ошибка цикла очистки")

# ----------------------------------------------------------------------------
# Главный цикл
# ----------------------------------------------------------------------------
async def main():
    global bot_username
    client = MaxClient(TOKEN)
    me = None
    while not isinstance(me, dict):
        me = await client._request("GET", "/me")
        if not isinstance(me, dict):
            log.warning("/me не отвечает — повтор через 15 с")
            await asyncio.sleep(15)
    bot_username = me.get("username", "")
    log.info("Бот: %s (@%s)", me.get("name", ""), me.get("username", ""))
    log.info("Бот запущен, жду обновления...")

    asyncio.create_task(run_probes())
    asyncio.create_task(cleanup_loop(client))
    await restore_channel_state(client)
    if not channels_state:
        log.info("[CHANNEL] форм нет. Добавьте бота администратором в канал — "
                 "форма опубликуется и закрепится автоматически (или задайте CHANNEL_CHAT_ID)")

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
                    sender_id = (msg.get("sender") or {}).get("user_id")
                    if chat_id is not None and text:
                        await handle_text(client, chat_id, text, sender_id)
                elif typ == "message_callback":
                    cb = ev.get("callback") or {}
                    msg = ev.get("message") or {}
                    payload = cb.get("payload", "")
                    chat_id = ((msg.get("recipient") or {}).get("chat_id")
                               or (((cb.get("message") or {}).get("recipient") or {}).get("chat_id"))
                               or (cb.get("user") or {}).get("user_id"))
                    sender_id = (cb.get("user") or {}).get("user_id")
                    log.info("[MAX] нажата кнопка: callback_id=%s payload=%r chat_id=%s",
                             cb.get("callback_id"), payload, chat_id)
                    if chat_id is None:
                        continue
                    try:
                        await client.answer(cb.get("callback_id", ""))
                    except Exception:
                        pass
                    await handle_callback(client, chat_id, payload, sender_id)
                elif typ == "bot_started":
                    chat_id = ev.get("chat_id") or (ev.get("chat") or {}).get("chat_id") \
                              or (ev.get("user") or {}).get("user_id")
                    user_id = ev.get("user_id") or (ev.get("user") or {}).get("user_id") or chat_id
                    payload = (ev.get("payload") or ev.get("start_payload") or "").strip()
                    log.info("[MAX] запуск бота: chat_id=%s payload=%r", chat_id, payload)
                    if not chat_id:
                        continue
                    if payload in ("vri", "mit"):
                        await show_form(client, chat_id, payload)
                    elif OWNER_ID and not is_owner(user_id):
                        await send_tracked(client, chat_id, GATE_TEXT)
                    else:
                        await show_menu(client, chat_id)
                elif typ == "bot_added":
                    chat_id = ev.get("chat_id") or (ev.get("chat") or {}).get("chat_id")
                    if chat_id:
                        log.info("[CHANNEL] бот добавлен в чат: chat_id=%s", chat_id)
                        await publish_channel_form(client, chat_id)
                elif typ in ("bot_removed", "dialog_cleared", "dialog_removed"):
                    chat_id = ev.get("chat_id") or (ev.get("chat") or {}).get("chat_id") \
                              or ev.get("user_id")
                    log.info("[MAX] %s: chat_id=%s — состояние сброшено", typ, chat_id)
                    user_state.pop(chat_id, None)
                    own_msgs.pop(chat_id, None)
                    channels_state.pop(chat_id, None) if typ == "bot_removed" else None
                    if typ == "bot_removed":
                        save_channels()
                else:
                    log.info("[MAX] событие без обработки: %s", typ)
            except Exception:
                log.exception("Ошибка обработки обновления")

if __name__ == "__main__":
    asyncio.run(main())
