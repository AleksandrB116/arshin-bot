# -*- coding: utf-8 -*-
"""
Бот MAX -> ФГИС "АРШИН".
Сценарий: меню (Сведения о поверке СИ / Госреестр СИ) -> экран ввода данных
через запятую -> кнопки "Найти" / "Назад" -> поиск в АРШИНе -> выдача результатов.
Авторизация MAX: заголовок Authorization (токен НЕ передаётся в URL).
"""

import os
import re
import time
import json
import asyncio
import logging
import calendar
import ssl
from datetime import datetime

import aiohttp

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
RESULTS_LIMIT = 5
ARSHIN_BASE = "https://fgis.gost.ru/fundmetrology"

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("arshin-bot")

if not TOKEN:
    log.error("ОШИБКА: не задан MAX_BOT_TOKEN — ожидание...")
    # не выходим: платформа перезапускает процесс, токен мог появиться позже
    while not TOKEN:
        time.sleep(30)
        TOKEN = os.getenv("MAX_BOT_TOKEN", "")

# ----------------------------------------------------------------------------
# Клиент Bot API MAX — всегда без строгой проверки сертификата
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
        log.info("[PROBE] публичный IP узнать не удалось: %s", type(e).__name__)
    if ip:
        log.info("[PROBE] публичный IP контейнера: %s (%s), хостер: %s", ip, country, org)
    try:
        t0 = time.monotonic()
        infos = await asyncio.get_running_loop().getaddrinfo("fgis.gost.ru", 443)
        addr = infos[0][4][0] if infos else "?"
        log.info("[PROBE] DNS ок за %.1f с: fgis.gost.ru -> %s", time.monotonic() - t0, addr)
    except Exception as e:
        log.error("[PROBE] DNS не разрешился: %s: %s", type(e).__name__, e)
        return
    try:
        t0 = time.monotonic()
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("fgis.gost.ru", 443), timeout=10)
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

def type_variants(t):
    """Варианты написания типа для поиска: «рмт79» -> РМТ 79 / РМТ-79 / РМТ79."""
    if not t:
        return []
    t = (t or "").strip().upper().replace("Ё", "Е")
    t = re.sub(r"\s+", " ", t)
    m = re.match(r"^([А-ЯA-Z]+)[\-\s]*(\d+([/-]\d+)?)$", t)
    if m:
        prefix, tail = m.group(1), m.group(2)
        seen = []
        for v in (f"{prefix} {tail}", f"{prefix}-{tail}", f"{prefix}{tail}"):
            if v not in seen:
                seen.append(v)
        return seen
    return [t]

_MONTH_NAMES = {
    "янв": 1, "фев": 2, "мар": 3, "апр": 4, "май": 5, "мая": 5,
    "июн": 6, "июл": 7, "авг": 8, "сен": 9, "окт": 10, "ноя": 11, "дек": 12,
}

def _clean_date_str(s):
    s = (s or "").strip().lower()
    s = re.sub(r"[.,;]+$", "", s)
    s = re.sub(r"\s*г(од|ода)?\.?\s*$", "", s).strip()
    return s

def expand_date(s):
    """Дата в диапазон start/end (ISO). Понимает: дд.мм.гггг, гггг-мм-дд,
    мм.гггг, гггг, «2023 г.», «ноябрь 2023». Возвращает ("", ""), если не распознано."""
    s = _clean_date_str(s)
    if not s:
        return "", ""
    if re.fullmatch(r"\d{2}\.\d{2}\.\d{4}", s):
        try:
            d = datetime.strptime(s, "%d.%m.%Y")
            return d.strftime("%Y-%m-%d"), d.strftime("%Y-%m-%d")
        except ValueError:
            return "", ""
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s, s
    m = re.fullmatch(r"(\d{1,2})\.(\d{4})", s)
    if m:
        mo, y = int(m.group(1)), int(m.group(2))
        if 1 <= mo <= 12:
            last = calendar.monthrange(y, mo)[1]
            return f"{y}-{mo:02d}-01", f"{y}-{mo:02d}-{last:02d}"
    m = re.fullmatch(r"(19|20)\d{2}", s)
    if m:
        y = s
        return f"{y}-01-01", f"{y}-12-31"
    m = re.match(r"([а-яё]+)\s+((19|20)\d{2})$", s)
    if m:
        mo = _MONTH_NAMES.get(m.group(1)[:3])
        if mo:
            y = m.group(2)
            last = calendar.monthrange(int(y), mo)[1]
            return f"{y}-{mo:02d}-01", f"{y}-{mo:02d}-{last:02d}"
    return "", ""

def date_label(s):
    """Человекочитаемая подпись распознанной даты."""
    start, end = expand_date(s)
    if not start:
        return s or "—"
    if start == end:
        return datetime.strptime(start, "%Y-%m-%d").strftime("%d.%m.%Y")
    if start[5:] == "01-01" and end[5:] == "12-31":
        return f"{start[:4]} год (весь)"
    return f"{datetime.strptime(start, '%Y-%m-%d').strftime('%m.%Y')} (месяц)"

async def search_vri(data):
    """Каскад поисков по реестру поверок."""
    last_err = ""
    d_start, d_end = expand_date(data.get("дата", ""))

    def with_dates(extra):
        params = {"rows": 20}
        params.update(extra)
        if d_start:
            params["verification_date_start"] = d_start
        if d_end:
            params["verification_date_end"] = d_end
        return params

    base = {}
    if data.get("зав№"):
        base["mi_number"] = data["зав№"]
    if data.get("поверитель"):
        base["org_title"] = data["поверитель"]

    # 1) атрибутивный поиск: по каждому варианту написания типа,
    #    сначала с датами, затем без
    variants = type_variants(data.get("тип", "")) if data.get("тип") else [None]
    results = []
    if base or data.get("тип"):
        for tv in variants:
            p = dict(base)
            if tv:
                p["mi_modification"] = tv
            if not p:
                continue
            for use_dates in (True, False):
                q = with_dates(p) if use_dates else p
                resp = await arshin_get("/eapi/vri", q)
                results = _items_of(resp)
                if results:
                    return results, ""
                last_err = _err_of(resp)

    # 2) страховка: только по зав.№, без типа и дат
    if not results and data.get("зав№"):
        resp = await arshin_get("/eapi/vri", {"rows": 20, "mi_number": data["зав№"]})
        results = _items_of(resp)
        if results:
            return results, ""
        last_err = _err_of(resp)

    # 3) полнотекстовый поиск по зав.№
    if not results and data.get("зав№"):
        resp = await arshin_get("/eapi/vri", {"search": data["зав№"], "rows": 20})
        results = _items_of(resp)
        if results:
            return results, ""
        last_err = _err_of(resp)

    # 4) полнотекстовый по типу/наименованию
    if not results:
        for q in (data.get("тип"), data.get("наименование")):
            if not q:
                continue
            resp = await arshin_get("/eapi/vri", {"search": q, "rows": 20})
            results = _items_of(resp)
            if results:
                return results, ""
            last_err = _err_of(resp)

    return [], last_err

async def search_mit(data):
    """Госреестр типов: только полнотекстовый search."""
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
    blob_hay = {k: (v or "").strip().lower() for k, v in data.items()}
    def score(it):
        blob = json.dumps(it, ensure_ascii=False).lower()
        return sum(1 for v in blob_hay.values() if v and v in blob)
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
        lines.append(f"[Запись о поверке]({ARSHIN_BASE}/cm/results/1/{vri_id})")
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
    if reg:
        lines.append(f"[Карточка типа]({ARSHIN_BASE}/cm/er/it/{reg})")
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

def _looks_like_date(s):
    s = _clean_date_str(s)
    for fmt in ("%d.%m.%Y", "%Y-%m-%d", "%d.%m.%y", "%m.%Y"):
        try:
            datetime.strptime(s, fmt)
            return True
        except ValueError:
            continue
    return False

def _looks_like_year(s):
    s = _clean_date_str(s)
    return bool(re.fullmatch(r"(19|20)\d{2}", s))

def _looks_like_regnum(s):
    s = (s or "").strip()
    if "-" in s:
        return bool(re.fullmatch(r"\d{4,7}-\d{1,3}", s))
    return bool(re.fullmatch(r"\d{5,7}", s))

def _looks_like_type_code(v):
    """Похоже на код типа: РМТ79, АМВУ-1, ТМ-2, РДЦ 100 — но не «манометр»."""
    v = (v or "").strip().upper().replace("Ё", "Е")
    if not v:
        return False
    if re.match(r"^[А-ЯA-Z]{2,}[\-\s]?\d+([/-]\d+)?$", v):
        return True
    return bool(re.search(r"\d", v)) and len(v.split()) == 1

def _type_like(v):
    """Похоже на тип СИ: код с цифрами (РМТ 79, АМВУ-1) или краткое сокращение (ТМ, АМУ)."""
    v = (v or "").strip().upper().replace("Ё", "Е")
    if not v:
        return False
    if re.match(r"^[А-ЯA-Z]+\s?\d+([/-]\d+)?$", v):
        return True
    if len(v) <= 12 and re.match(r"^[А-ЯA-Z][А-ЯA-Z\- ]+$", v):
        return True
    return False

_ORG_FORM = re.compile(r"^(ПАО|ОАО|ООО|АО|ЗАО|ФГУП|ФГБУ|ФГБУН|ФБУ|ФГАУ|ФГБОУ|ФГАОУ|НИИ|ГНЦ|ЦСМ)\b", re.IGNORECASE)

def _strip_prefix(val, field):
    # срезаем "зав№", "тип", "год" и т.п., случайно попавшие в значение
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
                # ключ без двоеточия: "зав№ 123456"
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

    # умные поправки: значения, попавшие не в свои поля.
    # Порядок важен: сначала полные даты, потом № госреестра, потом годы,
    # потом распределение тип/наименование.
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
        if val and f != "зав№" and _looks_like_year(val) and "год выпуска" in fields:
            if "год выпуска" not in result:
                result["год выпуска"] = val
            del result[f]
    # четырёхзначный год без поля "год выпуска" -> это дата поверки (год)
    for f, val in list(result.items()):
        if val and f != "зав№" and _looks_like_year(val) and "год выпуска" not in fields:
            if "дата" not in result:
                result["дата"] = val
            del result[f]
    # наименование/тип с формой организации -> в "поверитель" (VRI)
    # или "производитель" (MIT/Госреестр), если поле свободно
    org_target = None
    if "поверитель" in fields and not result.get("поверитель"):
        org_target = "поверитель"
    elif "производитель" in fields and not result.get("производитель"):
        org_target = "производитель"
    if org_target:
        for f in ("наименование", "тип"):
            v = (result.get(f) or "").strip()
            if v and _ORG_FORM.search(v):
                result[org_target] = v
                del result[f]
                break
    # значение в "тип", не похожее на тип (наименование) -> в "наименование", если то пусто
    if "наименование" in fields and not result.get("наименование"):
        v = (result.get("тип") or "").strip()
        if v and not _type_like(v):
            result["наименование"] = v
            del result["тип"]
    # однословное значение в "наименование", похожее на КОД типа
    # (РДЦ-100, РМТ79, АМВУ-1) -> в "тип", если тип пуст.
    # Обычные слова («манометр») остаются в наименовании.
    if "тип" in fields and not result.get("тип"):
        v = (result.get("наименование") or "").strip()
        if v and " " not in v and _looks_like_type_code(v):
            result["тип"] = v
            del result["наименование"]
    # перепутанные местами тип (буквы) и зав.№ (цифры)
    if "зав№" in fields and "тип" in fields:
        v1, v2 = result.get("зав№"), result.get("тип")
        if v1 and v2 and not any(ch.isdigit() for ch in v1) and v2.replace("-", "").isdigit():
            result["зав№"], result["тип"] = v2, v1
    # цифры остались в "тип", когда "зав№" пуст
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
    if out.get("тип"):
        # регистр не важен при поиске; приводим к верхнему для аккуратности вывода
        out["тип"] = out["тип"].strip().upper().replace("Ё", "Е")
    if out.get("наименование"):
        out["наименование"] = out["наименование"].strip()
    if out.get("поверитель"):
        out["поверитель"] = out["поверитель"].strip()
    if out.get("производитель"):
        out["производитель"] = out["производитель"].strip()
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
         "неизвестные — пропустите запятой:\n{fields}\n\n"
         "Пример: {example}\n"
         "Дата: можно полную (03.11.2026), месяц (11.2026) или только год (2026).")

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
        # подпись даты — с расшифровкой диапазона, если введён только год/месяц
        summary = []
        for k, v in data.items():
            if k == "дата":
                summary.append(f"{k}: {date_label(v)}")
            else:
                summary.append(f"{k}: {v}")
        await client.send(chat_id,
                          f"Распознано: {'; '.join(summary)}\n"
                          "Нажмите «✅ Найти» для запуска поиска.",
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
            items, err = await search_vri(data)
        else:
            items, err = await search_mit(data)
        if not items:
            msg = "Ничего не нашлось, уточните пожалуйста данные"
            if err:
                msg += f"\nПричина: {err}"
            await client.send(chat_id, msg,
                              [[{"type": "callback", "text": "Заполнить форму заново",
                                 "payload": f"menu:{kind}"}]])
            return
        await client.send(chat_id, result_text(sort_results(items, data), kind))

# ----------------------------------------------------------------------------
# Главный цикл
# ----------------------------------------------------------------------------
async def main():
    client = MaxClient(TOKEN)
    me = None
    # не выходим при сбое /me — ждём сеть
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
