# -*- coding: utf-8 -*-
# Бот MAX -> ФГИС "АРШИН".
# Сценарий: меню (Сведения о поверке СИ / Госреестр СИ) -> экран ввода данных
# через запятую -> кнопки "Найти"/"Назад" -> поиск в АРШИНе -> выдача результатов.
# Авторизация MAX: заголовок Authorization (токен НЕ передаётся в URL).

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
CHANNEL_URL = os.getenv("CHANNEL_URL", "https://max.ru/")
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
# Клиент Bot API MAX — всегда без строгой проверки сертификата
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
                    else:
                        async with session.post(url, params=params, json=payload, timeout=to) as r:
                            body = await r.text()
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
        params = {"types": "message_created,message_callback", "limit": 100, "timeout": 25}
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

# ----------------------------------------------------------------------------
# Нормализация значений поиска
# ----------------------------------------------------------------------------
MONTHS = {
    "январь": 1, "января": 1, "февраль": 2, "февраля": 2, "март": 3, "марта": 3,
    "апрель": 4, "апреля": 4, "май": 5, "мая": 5, "июнь": 6, "июня": 6,
    "июль": 7, "июля": 7, "август": 8, "августа": 8, "сентябрь": 9, "сентября": 9,
    "октябрь": 10, "октября": 10, "ноябрь": 11, "ноября": 11, "декабрь": 12, "декабря": 12,
}

def type_variants(t):
    # "рмт79" / "РМТ 79" / "РМТ-79" -> ["РМТ 79", "РМТ-79", "РМТ79"]
    t = re.sub(r"\s+", " ", (t or "").strip()).upper().replace("Ё", "Е")
    if not t:
        return []
    m = re.fullmatch(r"([А-ЯA-Z]+)[\s\-]?(\d[\dA-Z]*)", t)
    if m:
        letters, digits = m.group(1), m.group(2)
        base = [f"{letters} {digits}", f"{letters}-{digits}", f"{letters}{digits}"]
        seen, out = set(), []
        for v in base:
            if v not in seen:
                seen.add(v)
                out.append(v)
        return out
    return [t]

def parse_date_range(s):
    # -> (start_iso, end_iso, display) либо None
    s = (s or "").strip().lower().replace("г.", " ").replace("год", " ").replace("г,", " ")
    s = re.sub(r"\s+", " ", s).strip(" .,")
    if not s:
        return None
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%d.%m.%y"):
        try:
            d = datetime.strptime(s, fmt)
            iso = d.strftime("%Y-%m-%d")
            return iso, iso, d.strftime("%d.%m.%Y")
        except ValueError:
            continue
    m = re.fullmatch(r"(\d{1,2})\.(\d{4})", s)
    if m and 1 <= int(m.group(1)) <= 12:
        mo, y = int(m.group(1)), int(m.group(2))
        a = datetime(y, mo, 1)
        b = (datetime(y + (mo == 12), 1 if mo == 12 else mo + 1, 1) - timedelta(days=1))
        return a.strftime("%Y-%m-%d"), b.strftime("%Y-%m-%d"), f"{m.group(1)}.{m.group(2)}"
    m = re.fullmatch(r"([а-яё]+)\s+(\d{4})", s)
    if m and m.group(1) in MONTHS:
        mo, y = MONTHS[m.group(1)], int(m.group(2))
        a = datetime(y, mo, 1)
        b = (datetime(y + (mo == 12), 1 if mo == 12 else mo + 1, 1) - timedelta(days=1))
        return a.strftime("%Y-%m-%d"), b.strftime("%Y-%m-%d"), f"{m.group(1)} {m.group(2)}"
    m = re.fullmatch(r"(19|20)\d{2}", s)
    if m:
        y = int(s)
        return f"{y}-01-01", f"{y}-12-31", f"{y} год (весь)"
    return None

def _looks_like_date(s):
    return parse_date_range(s) is not None

def _looks_like_regnum(s):
    s = (s or "").strip()
    if "-" in s:
        return bool(re.fullmatch(r"\d{4,7}-\d{1,3}", s))
    return bool(re.fullmatch(r"\d{5,7}", s))

_ORG_FORM = re.compile(
    r"\b(ПАО|ОАО|ООО|АО|ЗАО|ФГУП|ФБУП|ФГБУ|ФГБУН|ФБУ|НИИ|ГНЦ|ЦСМ)\b", re.IGNORECASE)

_TYPE_RE = re.compile(r"^[А-ЯЁа-яёA-Za-z][А-ЯЁа-яёA-Za-z\d\s\-\./]{0,15}$")

def _is_type_like(v):
    # код типа: "РМТ 79", "рмт79", "ТМ", "АМВУ-1", "СВК-15"
    v = (v or "").strip()
    if not v or len(v) > 20:
        return False
    letters = re.sub(r"[^А-ЯЁа-яёA-Za-z]", "", v)
    if len(letters) < 2:
        return False
    if any(c.isdigit() for c in v) or "-" in v:
        if _looks_like_date(v) or _looks_like_regnum(v):
            return False
        return bool(_TYPE_RE.fullmatch(v))
    return v.isupper() and len(v) <= 6

def _is_name_like(v):
    v = (v or "").strip()
    if not v or _is_type_like(v) or _looks_like_date(v) or _looks_like_regnum(v):
        return False
    if _ORG_FORM.search(v):
        return False
    return bool(re.search(r"[а-яёa-z]", v))

# ----------------------------------------------------------------------------
# Поиски
# ----------------------------------------------------------------------------
async def search_vri(data):
    last_err = ""
    num = (data.get("зав№") or "").strip()
    num_digits = re.sub(r"\D", "", num)
    variants = type_variants(data.get("тип") or "") if data.get("тип") else [None]
    org = data.get("поверитель")
    d1, d2 = data.get("дата_начало"), data.get("дата_конец")
    year = d1[:4] if d1 else None

    def base_params(mod, with_dates=True):
        p = {"rows": 20}
        if num:
            p["mi_number"] = num
        if mod:
            p["mi_modification"] = mod
        if org:
            p["org_title"] = org
        if with_dates and d1 and d2:
            p["verification_date_start"] = d1
            p["verification_date_end"] = d2
        elif with_dates and year:
            p["year"] = year
        return p

    results = []
    # 1) атрибутивный поиск: варианты типа, с датами и без
    if num or variants[0] or org:
        for mod in variants:
            for with_dates in (True, False):
                resp = await arshin_get("/eapi/vri", base_params(mod, with_dates))
                results = _items_of(resp)
                if results:
                    break
                last_err = _err_of(resp)
            if results:
                break

    # 2) только по зав. № (без типа/организации)
    if not results and num:
        for with_dates in (True, False):
            p = {"rows": 20, "mi_number": num}
            if with_dates and d1 and d2:
                p["verification_date_start"] = d1
                p["verification_date_end"] = d2
            elif with_dates and year:
                p["year"] = year
            resp = await arshin_get("/eapi/vri", p)
            results = _items_of(resp)
            if results:
                break
            last_err = _err_of(resp)

    # 3) полнотекстовый поиск по зав. №
    if not results and num:
        for yr in ([year, None] if year else [None]):
            p = {"search": num, "rows": 20}
            if yr:
                p["year"] = yr
            resp = await arshin_get("/eapi/vri", p)
            results = _items_of(resp)
            if results:
                break
            last_err = _err_of(resp)

    # 4) полнотекстовый по типу/наименованию — ТОЛЬКО если зав№ не задан
    if not results and not num:
        for q in (data.get("тип"), data.get("наименование")):
            if not q:
                continue
            resp = await arshin_get("/eapi/vri", {"search": q, "rows": 20})
            results = _items_of(resp)
            if results:
                break
            last_err = _err_of(resp)

    # 5) жёсткий фильтр по точному зав. №
    hidden = 0
    if num and num_digits:
        kept = [it for it in results
                if re.sub(r"\D", "", str(it.get("mi_number") or "")) == num_digits]
        hidden = len(results) - len(kept)
        results = kept
    return results, ("" if results else last_err), hidden

async def search_mit(data):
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

def _score(it, data):
    blob = json.dumps(it, ensure_ascii=False).lower()
    return sum(1 for v in data.values() if v and str(v).lower() in blob)

def _dt_key(it):
    for k in ("verification_date", "valid_date"):
        if it.get(k):
            return str(it[k])
    return ""

def sort_results(items, data):
    return sorted(items, key=lambda it: (-_score(it, data), _dt_key(it)))

def vri_card(it):
    vri_id = it.get("vri_id") or it.get("id") or ""
    num = it.get("result_docnum") or it.get("arshin_number") or ""
    lines = [
        "—" * 24,
        f"Зав. №: {it.get('mi_number') or '—'}",
        f"Тип: {it.get('mi_modification') or '—'}",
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
        # постоянная ссылка: cm/results/{номер записи}; индекс "1-" не пишется,
        # для старых записей (до 25.07.2020) индекс "2-" сохраняется
        ref = vri_id.split("-", 1)[-1] if str(vri_id).startswith("1-") else str(vri_id)
        lines.append(f"[Запись о поверке]({ARSHIN_BASE}/cm/results/{ref})")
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
    # прямых публичных ссылок на карточку типа в АРШИНе нет — не даём битую ссылку
    return "\n".join(lines)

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

def _strip_prefix(val, field):
    pref = re.sub(r"[^\w№а-яА-ЯёЁ\- ]", "", field).strip()
    m = re.match(r"^\s*([А-Яа-яёЁ]{2,15}(?:№|\.)?\s+)(.+)$", val)
    if m and _norm(m.group(1)) == _norm(pref):
        return m.group(2).strip()
    return val

def _smart_fix(result, fields):
    has = lambda f: f in fields

    # 1) даты — в своё поле
    if has("дата") and "дата" not in result:
        for f, val in list(result.items()):
            if f != "дата" and val and _looks_like_date(val):
                result["дата"] = val
                del result[f]
                break

    # 2) № госреестра — в своё поле
    if has("госреестр") and "госреестр" not in result:
        for f, val in list(result.items()):
            if f != "госреестр" and val and _looks_like_regnum(val):
                result["госреестр"] = val
                del result[f]
                break

    # 3) год выпуска — в своё поле
    if has("год выпуска") and "год выпуска" not in result:
        for f, val in list(result.items()):
            if f not in ("дата", "год выпуска") and val and re.fullmatch(r"(19|20)\d{2}", val.strip()):
                result["год выпуска"] = val
                del result[f]
                break

    # 4) организации — в поверитель/производитель (с обменом, если поле занято числом)
    org_field = "поверитель" if has("поверитель") else ("производитель" if has("производитель") else None)
    if org_field:
        if not result.get(org_field):
            for f, val in list(result.items()):
                if val and _ORG_FORM.search(val):
                    result[org_field] = val
                    del result[f]
                    break
        elif not _ORG_FORM.search(result.get(org_field) or ""):
            for f, val in list(result.items()):
                if f != org_field and val and _ORG_FORM.search(val):
                    old = result.get(org_field)
                    result[org_field] = val
                    del result[f]
                    if old and f not in result:
                        result[f] = old
                    break

    # 5) тип-подобные значения из чужих полей -> тип
    if has("тип"):
        if not result.get("тип"):
            for f in ("зав№", "наименование"):
                v = result.get(f)
                if v and _is_type_like(v):
                    result["тип"] = v
                    del result[f]
                    break
        elif not _is_type_like(result.get("тип") or ""):
            for f in ("зав№", "наименование"):
                v = result.get(f)
                if v and _is_type_like(v):
                    old_t = result["тип"]
                    result[f], result["тип"] = old_t, v
                    break

    # 6) чистые цифры -> зав№ (из наименования, затем из типа; с обменом при занятом зав№)
    if has("зав№"):
        if not result.get("зав№"):
            for f in ("наименование", "тип"):
                v = result.get(f)
                if v and re.fullmatch(r"[\d\s\-/]{2,}", v.strip()):
                    result["зав№"] = v
                    del result[f]
                    break
        else:
            v1 = result["зав№"]
            if not re.fullmatch(r"[\d\s\-/]{2,}", v1.strip()):
                for f in ("наименование", "тип"):
                    v = result.get(f)
                    if v and re.fullmatch(r"[\d\s\-/]{2,}", v.strip()):
                        result[f], result["зав№"] = v1, v
                        break

    # 7) фраза в типе -> наименование
    if has("тип") and has("наименование"):
        t = result.get("тип")
        if t and not _is_type_like(t) and not result.get("наименование"):
            result["наименование"] = t
            del result["тип"]

    # 8) наименование, застрявшее в зав№
    if has("наименование") and not result.get("наименование"):
        v = result.get("зав№")
        if v and _is_name_like(v):
            result["наименование"] = v
            del result["зав№"]

    return result

def parse_input(raw, fields):
    raw = (raw or "").strip().strip("·").strip()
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
                if target in fields and val and val != "-":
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
            if val:
                result[f] = val
    return _smart_fix(result, fields)

def normalize(data):
    out = dict(data)
    if out.get("зав№"):
        out["зав№"] = re.sub(r"^\s*зав\.?\s*№?\s*", "", out["зав№"], flags=re.IGNORECASE).strip()
    if out.get("дата"):
        dr = parse_date_range(out["дата"])
        out.pop("дата")
        if dr:
            out["дата_начало"], out["дата_конец"], out["дата_текст"] = dr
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

BLANK = ("введите известные данные СИ через запятую (минимум 2 поля), "
         "неизвестные — пропустите запятой:\n{fields}\n\nПример: {example}\n"
         "Дату можно писать с точностью до года или месяца: 2024, 11.2024, ноябрь 2024")

def form_text(fields):
    return BLANK.format(fields=", ".join(fields), example=", ".join(fields))

def kbd(form_msg_id, ready):
    label = "✅ Найти" if ready else "Найти (заполните минимум 2 поля)"
    return [[
        {"type": "callback", "text": label, "payload": "find:" + form_msg_id},
        {"type": "link", "text": "Назад", "url": CHANNEL_URL},
    ]]

def result_text(items, kind, data=None):
    total = len(items)
    sorted_items = sort_results(items, data or {})
    if total > RESULTS_LIMIT:
        header = (f"Найдено записей: {total}. Выданы первые {RESULTS_LIMIT} — "
                  "стоит уточнить дополнительные данные (тип, дату, поверителя), "
                  "чтобы сузить поиск:\n\n")
        shown = sorted_items[:RESULTS_LIMIT]
    else:
        header = "Результаты поиска (ФГИС «АРШИН»):\n"
        shown = sorted_items
    cards = [vri_card(it) if kind == "vri" else mit_card(it) for it in shown]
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
    if isinstance(msg, dict):
        m = msg.get("message") or msg
        body = m.get("body") or {}
        st["form_msg_id"] = str(body.get("mid") or m.get("mid") or "")
    return st

async def handle_text(client, chat_id, text):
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
        data_disp = dict(data)
        if data_disp.get("дата"):
            dr = parse_date_range(data_disp["дата"])
            if dr:
                data_disp["дата"] = dr[2]
        summary = "; ".join(f"{k}: {v}" for k, v in data_disp.items())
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
            items, err, hidden = await search_vri(data)
        else:
            items, err = await search_mit(data)
            hidden = 0
        if not items:
            msg = "Ничего не нашлось, уточните пожалуйста данные"
            if err:
                msg += f"\nПричина: {err}"
            if hidden:
                num = data.get("зав№") or ""
                msg += (f"\nСервер вернул {hidden} записей по другим полям, но точный "
                        f"зав. № {num} среди них не найден.")
            await client.send(chat_id, msg,
                              [[{"type": "callback", "text": "Заполнить форму заново",
                                 "payload": f"menu:{kind}"}]])
            return
        await client.send(chat_id, result_text(items, kind, data))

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
    log.info("Бот: %s (@%s)", me.get("name", ""), me.get("username", ""))
    log.info("Бот запущен, жду обновления...")

    asyncio.create_task(run_probes())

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
            except Exception:
                log.exception("Ошибка обработки обновления")

if __name__ == "__main__":
    asyncio.run(main())
