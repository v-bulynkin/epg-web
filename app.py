#!/usr/bin/env python3
"""
EPG Web — лёгкий веб-сервис для просмотра телепрограммы (XMLTV).

Настройки задаются переменными окружения (в Kubernetes — через ConfigMap):

  EPG_URL              ссылка на архив с программой: http(s)-URL, file://-URL
                       или локальный путь. gzip-сжатие (.gz) определяется
                       автоматически по сигнатуре файла.
  EPG_REFRESH          интервал автообновления с единицами измерения:
                       1w / 3d / 30h / 180m (минуты, часы, дни, недели);
                       без суффикса считается в часах. Только целые числа:
                       дробные значения (1.5d, 2.5h) не допускаются.
                       0 или пусто — не автообновлять. При старте источник
                       качается, только если базы нет или она старше этого
                       интервала.
  EPG_REFRESH_AT        время начала автообновления, формат 24 часа HH:MM
                       (например, 02:30). Пусто - обновлять через каждый
                       интервал EPG_REFRESH. Задано - синхронизация
                       происходит в HH:MM по местному времени сервера, а
                       следующий запуск - через EPG_REFRESH: например, 3d +
                       02:30 даёт архив каждые 3 дня в 02:30 ночи. Работает
                       только когда EPG_REFRESH - целое число суток или недель
                       (3d, 1w); для интервалов в часах/минутах (30h, 180m)
                       и при EPG_REFRESH=0 не используется.
  EPG_TIMEOUT           таймаут загрузки, сек. (по умолчанию 120).
  DATA_DIR              каталог для баз SQLite (по умолчанию ./data).
  HOST / PORT           адрес запуска (по умолчанию 0.0.0.0:8080).
  BASE_PATH             префикс подпути за reverse-прокси: "" (по умолчанию,
                       сервис в корне домена) или "/epg" — тогда сервис
                       отвечает на http://example.com/epg.
  EPG_PAST_DAYS         сколько дней назад от сегодняшней показывать в списке
                       дат веб-интерфейса (по умолчанию 3)
  EPG_FUTURE_DAYS       сколько дней вперёд от сегодняшней показывать в списке
                       дат веб-интерфейса (по умолчанию 14)

  AUTH_SESSION_DAYS     срок жизни сессии (cookie), дней (по умолчанию 30).
  AUTH_COOKIE_SECURE    1 — cookie только по HTTPS (для доступа из
                       интернета за TLS-прокси; по умолчанию 0).
  AUTH_REQUIRED         1 — закрыть весь сервис: все /api/* кроме
                       входа и статуса отдают 401 без авторизации
                       (по умолчанию 0 — просмотр публичный).

Аккаунты создаются скриптом manage_users.py (веб-регистрации нет).
Пользователи и избранное лежат в отдельной базе auth.db — epg.db
атомарно подменяется при перестроении, поэтому там их быть не должно.

Хранение: при каждом обновлении источник парсится и складывается в SQLite,
запросы к программе идут через индексы — память приложения при этом мала.
"""

import gzip
import ipaddress
import logging
from contextlib import asynccontextmanager
import os
import re
import socket
import sys
import shutil
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from collections import Counter
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import FileResponse, JSONResponse, RedirectResponse

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import auth

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("epg-web")


def env(name: str, default: str = "") -> str:
    return os.environ.get(name, default).strip()


def parse_duration(s):
    """'1w'/'3d'/'30h'/'180m' (число без суффикса = часы) -> (секунды, единица).

    Только целые числа: дробные значения (1.5d, 2.5h) не допускаются.
    """
    s = s.strip().lower()
    if not s:
        return 0, ""
    m = re.fullmatch(r"(\d+)\s*([mhdw]?)", s)
    if not m:
        raise ValueError(
            f"Не удалось разобрать EPG_REFRESH={s!r}: укажите целое число с "
            "суффиксом m/h/d/w, например 1w, 3d, 30h, 180m "
            "(дробные значения не допускаются)")
    mult = {"": 3600, "m": 60, "h": 3600, "d": 86400, "w": 604800}[m.group(2)]
    return int(m.group(1)) * mult, m.group(2)


def _fmt_hhmm(t):
    """(часы, минуты) -> '02:30'; None -> ''."""
    return f"{t[0]:02d}:{t[1]:02d}" if t else ""


def parse_hhmm(s):
    """'02:30' (24-часовой формат HH:MM) -> (часы, минуты); пусто -> None."""
    s = s.strip()
    if not s:
        return None
    m = re.fullmatch(r"(\d{1,2}):([0-5]\d)", s)
    if not m or int(m.group(1)) > 23:
        raise ValueError(
            f"Не удалось разобрать EPG_REFRESH_AT={s!r}: укажите время в "
            "24-часовом формате HH:MM, например 02:30")
    return int(m.group(1)), int(m.group(2))


EPG_URL = env("EPG_URL")
EPG_TIMEOUT = int(env("EPG_TIMEOUT", "120"))
EPG_REFRESH_SECONDS, EPG_REFRESH_UNIT = parse_duration(env("EPG_REFRESH"))  # 0 = не автообновлять
# EPG_REFRESH_AT_RAW - время, заданное пользователем (часы, минуты) или None.
EPG_REFRESH_AT_RAW = parse_hhmm(env("EPG_REFRESH_AT"))
# EPG_REFRESH_AT - действующее время начала автообновления или None. Работает
# только когда интервал - целое число суток/недель (3d, 1w): тогда время часа
# каждое раз одинаковое. Для интервалов в часах/минутах (30h, 180m) и при
# EPG_REFRESH=0 время начала зафиксировать нельзя - EPG_REFRESH_AT = None
# (предупреждение в _startup).
EPG_REFRESH_AT = (EPG_REFRESH_AT_RAW
                  if EPG_REFRESH_AT_RAW and EPG_REFRESH_UNIT in ("d", "w")
                  and EPG_REFRESH_SECONDS > 0
                  else None)
EPG_REFRESH_AT_STR = _fmt_hhmm(EPG_REFRESH_AT)
# Окно списка дат в веб-интерфейсе: от -EPG_PAST_DAYS до +EPG_FUTURE_DAYS
# от сегодняшней даты. Фронтенд дополнительно обрезает его по датам, где
# реально есть программы, — пустых дней в списке не показывает.
EPG_PAST_DAYS = max(0, int(env("EPG_PAST_DAYS", "3")))
EPG_FUTURE_DAYS = max(0, int(env("EPG_FUTURE_DAYS", "14")))
DATA_DIR = env("DATA_DIR", os.path.join(os.path.dirname(os.path.abspath(__file__)), "data"))
HOST = env("HOST", "0.0.0.0")
PORT = int(env("PORT", "8080"))
# BASE_PATH — префикс подпути за reverse-прокси: "" или "/epg" (нормализуем).
BASE_PATH = env("BASE_PATH")
if BASE_PATH and not BASE_PATH.startswith("/"):
    BASE_PATH = "/" + BASE_PATH
BASE_PATH = BASE_PATH.rstrip("/")
COOKIE_PATH = (BASE_PATH + "/") if BASE_PATH else "/"
STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")

DB_PATH = os.path.join(DATA_DIR, "epg.db")
AUTH_DB_PATH = os.path.join(DATA_DIR, "auth.db")  # separately from epg.db!

AUTH_SESSION_DAYS = int(env("AUTH_SESSION_DAYS", "30"))
AUTH_COOKIE_SECURE = env("AUTH_COOKIE_SECURE", "0") == "1"
AUTH_REQUIRED = env("AUTH_REQUIRED", "0") == "1"
COOKIE_NAME = "epg_sess"

auth.init(DATA_DIR, AUTH_SESSION_DAYS)
if not auth.list_users():
    log.warning("Пользователей нет — создайте аккаунт: python manage_users.py add <login>")
else:
    log.info("Пользователей в базе: %s", len(auth.list_users()))

# ---------------------------------------------------------------------------
# Состояние загрузки
# ---------------------------------------------------------------------------

class State:
    lock = threading.Lock()
    ready = False
    loading = False
    error = None
    loaded_at = None
    source = EPG_URL or "(локальная база)"
    channels = 0
    programmes = 0
    categories = 0
    min_start = None
    max_stop = None


state = State()
_refresh_event = threading.Event()
_load_lock = threading.Lock()
# Epoch-время следующего запланированного запуска (заполняется refresh_loop,
# когда задан EPG_REFRESH_AT; иначе None). Отдаётся в /api/status.
_next_sync_epoch = None


def state_snapshot():
    with state.lock:
        return {
            "auth_required": AUTH_REQUIRED,
            "state": "error" if state.error else ("ready" if state.ready else "loading"),
            "source": state.source,
            "loaded_at": state.loaded_at,
            "channels": state.channels,
            "programmes": state.programmes,
            "categories": state.categories,
            "min_start": state.min_start,
            "max_stop": state.max_stop,
            "error": state.error,
            "refresh_seconds": EPG_REFRESH_SECONDS,
            "refresh_at": EPG_REFRESH_AT_STR or None,
            "next_refresh_at": _next_sync_epoch,
            "past_days": EPG_PAST_DAYS,
            "future_days": EPG_FUTURE_DAYS,
        }


# ---------------------------------------------------------------------------
# Разбор XMLTV
# ---------------------------------------------------------------------------

_TS_RE = re.compile(
    r"^(\d{4})-?(\d{2})-?(\d{2})[ T]?(\d{2}):?(\d{2}):?(\d{2})(?:\.\d+)?\s*"
    r"([+-])(\d{2}):?(\d{2})"
)


def to_epoch(s):
    """XMLTV-время '20261205210000 +0300' -> epoch-секунды (UTC)."""
    if not s:
        return None
    m = _TS_RE.match(s.strip())
    if not m:
        return None
    y, mo, d, h, mi, sec, sign, sh, sm = m.groups()
    off = timedelta(hours=int(sh), minutes=int(sm))
    if sign == "-":
        off = -off
    dt = datetime(int(y), int(mo), int(d), int(h), int(mi), int(sec), tzinfo=timezone(off))
    return int(dt.timestamp())


SCHEMA = """
PRAGMA journal_mode=OFF;
PRAGMA synchronous=OFF;
CREATE TABLE channels(id TEXT PRIMARY KEY, name TEXT, alt TEXT, icon TEXT);
CREATE TABLE programmes(id INTEGER PRIMARY KEY, channel_id TEXT, start INTEGER, stop INTEGER,
                       title TEXT, descr TEXT, rating TEXT);
CREATE INDEX idx_prog_chan_start ON programmes(channel_id, start);
CREATE INDEX idx_prog_start ON programmes(start);
CREATE TABLE prog_categories(prog_id INTEGER, category TEXT);
CREATE INDEX idx_pc_cat ON prog_categories(category);
CREATE INDEX idx_pc_prog ON prog_categories(prog_id);
CREATE TABLE categories(name TEXT PRIMARY KEY, n INTEGER);
CREATE TABLE chan_cats(channel_id TEXT, category TEXT, n INTEGER);
CREATE INDEX idx_cc_cat ON chan_cats(category);
CREATE INDEX idx_cc_chan ON chan_cats(channel_id);
"""


def _text(el, tag):
    child = el.find(tag)
    if child is not None and child.text:
        return child.text.strip()
    return None


def build_db(src_path, db_path):
    """Парсит XMLTV из src_path и строит новую SQLite-базу."""
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    building = db_path + ".building"
    if os.path.exists(building):
        os.remove(building)

    con = sqlite3.connect(building)
    con.executescript(SCHEMA)
    cur = con.cursor()

    chan_buf, prog_buf, cat_buf = [], [], []
    cat_counts = Counter()
    chan_cat_counts = Counter()
    cat_canon = {}  # нижний регистр имени -> каноническое имя (склеиваем дубликаты регистра)
    next_prog_id = 0
    bad_ts = 0
    bad_dur = 0  # записи с неприлично длинной длительностью (битые таймстемпы источника)

    def flush():
        if chan_buf:
            cur.executemany(
                "INSERT OR REPLACE INTO channels(id, name, alt, icon) VALUES (?,?,?,?)", chan_buf)
            chan_buf.clear()
        if prog_buf:
            cur.executemany(
                "INSERT INTO programmes(id, channel_id, start, stop, title, descr, rating) "
                "VALUES (?,?,?,?,?,?,?)", prog_buf)
            prog_buf.clear()
        if cat_buf:
            cur.executemany(
                "INSERT INTO prog_categories(prog_id, category) VALUES (?,?)", cat_buf)
            cat_buf.clear()

    def handle_channel(el):
        cid = el.get("id")
        if not cid:
            return
        names = [dn.text.strip() for dn in el.findall("display-name") if dn.text and dn.text.strip()]
        name = names[0] if names else cid
        alt = " | ".join(names[1:])
        icon_el = el.find("icon")
        icon = icon_el.get("src") if icon_el is not None else ""
        chan_buf.append((cid, name, alt, icon or ""))

    def handle_programme(el):
        nonlocal next_prog_id, bad_ts, bad_dur
        start = to_epoch(el.get("start"))
        if start is None:
            bad_ts += 1
            return
        stop = to_epoch(el.get("stop"))
        if stop is None or stop <= start:
            stop = start + 3600
        elif stop - start > 30 * 86400:
            # В источнике встречаются битые таймстемпы (например, start —
            # июль, stop — апрель следующего года). Одна такая запись тянула
            # диапазон дат на месяцы — отбрасываем её и считаем в bad_dur.
            bad_dur += 1
            return
        chan = el.get("channel") or ""

        title = _text(el, "title") or ""
        descr = _text(el, "desc") or ""
        rating_el = el.find("rating")
        rating = ""
        if rating_el is not None:
            rating = (rating_el.text or "").strip()
            if not rating:
                v = rating_el.find("value")
                if v is not None and v.text:
                    rating = v.text.strip()

        next_prog_id += 1
        prog_buf.append((next_prog_id, chan, start, stop, title, descr, rating))

        for cat_el in el.findall("category"):
            if not cat_el.text:
                continue
            for c in cat_el.text.split(","):
                c = c.strip()
                # в источнике встречается мусор вида &lt;/programme&gt; — отбрасываем
                if c and not c.startswith("<"):
                    # склеиваем дубликаты, отличающиеся лишь регистром:
                    # каноническим становится первое встретившееся написание
                    canon = cat_canon.setdefault(c.lower(), c)
                    cat_buf.append((next_prog_id, canon))
                    cat_counts[canon] += 1
                    chan_cat_counts[(chan, canon)] += 1

        if len(prog_buf) >= 5000:
            flush()

    opener = gzip.open if _is_gzip(src_path) else open
    with opener(src_path, "rb") as f:
        for event, el in ET.iterparse(f, events=("end",)):
            tag = el.tag
            if tag == "channel":
                handle_channel(el)
                if len(chan_buf) >= 1000:
                    flush()
                el.clear()
            elif tag == "programme":
                handle_programme(el)
                el.clear()
            elif tag == "tv":
                el.clear()

    flush()

    # каналы, для которых в источнике нет ни одной передачи, не храним
    cur.execute("DELETE FROM channels WHERE id NOT IN (SELECT channel_id FROM programmes)")

    cur.executemany(
        "INSERT OR REPLACE INTO chan_cats(channel_id, category, n) VALUES (?,?,?)",
        [(c, k, n) for (c, k), n in chan_cat_counts.items()])
    cur.executemany(
        "INSERT OR REPLACE INTO categories(name, n) VALUES (?,?)",
        list(cat_counts.items()))

    n_channels = cur.execute("SELECT COUNT(*) FROM channels").fetchone()[0]
    n_programmes = cur.execute("SELECT COUNT(*) FROM programmes").fetchone()[0]
    min_start, max_stop = cur.execute(
        "SELECT MIN(start), MAX(stop) FROM programmes").fetchone()
    con.commit()
    try:
        cur.execute("ANALYZE")
        con.commit()
    except sqlite3.Error:
        pass
    con.close()

    return {
        "channels": n_channels,
        "programmes": n_programmes,
        "categories": len(cat_counts),
        "min_start": min_start,
        "max_stop": max_stop,
        "bad_ts": bad_ts,
        "bad_dur": bad_dur,
    }


def _is_gzip(path):
    try:
        with open(path, "rb") as f:
            return f.read(2) == b"\x1f\x8b"
    except OSError:
        return False


# ---------------------------------------------------------------------------
# Загрузка источника
# ---------------------------------------------------------------------------

def is_remote(url):
    return bool(re.match(r"^[a-zA-Z][a-zA-Z0-9+.\-]*://", url)) and not url.startswith("file://")


def fetch_to_file(url, dest):
    req = urllib.request.Request(url, headers={"User-Agent": "epg-web/1.0"})
    with urllib.request.urlopen(req, timeout=EPG_TIMEOUT) as r, open(dest, "wb") as f:
        shutil.copyfileobj(r, f)


def swap_db(building, final):
    """Атомарно подменяет рабочую базу (с ретраями — Windows может держать файл)."""
    for _ in range(30):
        try:
            os.replace(building, final)
            return
        except PermissionError:
            time.sleep(0.5)
    os.replace(building, final)  # последнее попытка


def do_load():
    """Скачивает (или читает локальный файл) источник и пересобирает базу."""
    with state.lock:
        state.loading = True
        state.error = None
    t0 = time.time()
    try:
        os.makedirs(DATA_DIR, exist_ok=True)
        src = EPG_URL
        tmp_src = os.path.join(DATA_DIR, "source.download")

        if not src:
            if os.path.exists(DB_PATH):
                # есть готовая база, но источник не задан — просто читаем её
                _mark_ready_from_db()
                return
            raise RuntimeError("EPG_URL не задан и база не найдена")

        if is_remote(src):
            log.info("Скачиваю %s ...", src)
            fetch_to_file(src, tmp_src)
            src_path = tmp_src
        else:
            src_path = src[7:] if src.startswith("file://") else src
            if not os.path.exists(src_path):
                raise RuntimeError(f"Файл не найден: {src_path}")

        stats = build_db(src_path, DB_PATH)
        swap_db(DB_PATH + ".building", DB_PATH)

        with state.lock:
            state.ready = True
            state.loading = False
            state.error = None
            state.loaded_at = int(time.time())
            state.channels = stats["channels"]
            state.programmes = stats["programmes"]
            state.categories = stats["categories"]
            state.min_start = stats["min_start"]
            state.max_stop = stats["max_stop"]
        log.info("База построена за %.1f с: %s", time.time() - t0, stats)
    except Exception as e:
        log.exception("Ошибка загрузки")
        with state.lock:
            state.ready = False
            state.loading = False
            state.error = f"{type(e).__name__}: {e}"
    finally:
        state.loading = False


def _mark_ready_from_db():
    if not os.path.exists(DB_PATH):
        return
    try:
        con = sqlite3.connect(DB_PATH)
        n_ch = con.execute("SELECT COUNT(*) FROM channels").fetchone()[0]
        n_pr = con.execute("SELECT COUNT(*) FROM programmes").fetchone()[0]
        n_cat = con.execute("SELECT COUNT(*) FROM categories").fetchone()[0]
        mn, mx = con.execute("SELECT MIN(start), MAX(stop) FROM programmes").fetchone()
        con.close()
        with state.lock:
            state.ready = True
            state.error = None
            state.channels, state.programmes, state.categories = n_ch, n_pr, n_cat
            state.min_start, state.max_stop = mn, mx
            state.loaded_at = int(os.path.getmtime(DB_PATH))
    except sqlite3.Error as e:
        with state.lock:
            state.error = f"База повреждена: {e}"


def _db_stale():
    """Нужно ли при старте скачать источник: базы нет или она старше
    заданного интервала EPG_REFRESH."""
    if not os.path.exists(DB_PATH):
        return True
    if EPG_REFRESH_SECONDS <= 0:
        return False
    return time.time() - os.path.getmtime(DB_PATH) >= EPG_REFRESH_SECONDS


def refresh_loop():
    """Автообновление в фоне.

    Без EPG_REFRESH_AT: обновление через каждые EPG_REFRESH секунд.
    С EPG_REFRESH_AT (HH:MM): обновление в момент HH:MM по местному времени
    сервера; первый запуск - ближайшая будущая точка HH:MM, каждый
    следующий - через интервал EPG_REFRESH. EPG_REFRESH_AT работает только
    когда интервал - целое число суток/недель (3d, 1w): тогда время часа
    каждое раз одинаковое (например, каждые 3 дня в 02:30 ночи); для
    интервалов в часах/минутах время начала не фиксируется (EPG_REFRESH_AT
    = None, см. предупреждение в _startup).
    """
    last = None  # время предыдущего запланированного запуска (datetime)
    global _next_sync_epoch
    while True:
        if EPG_REFRESH_AT is None:
            delay = float(EPG_REFRESH_SECONDS)
        else:
            hh, mm = EPG_REFRESH_AT
            now = datetime.now()
            if last is None:
                # Первый запуск - ближайшая будущая точка HH:MM.
                target = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
                if target <= now:
                    target += timedelta(days=1)
            else:
                # Следующий - первая точка HH:MM не раньше чем через интервал.
                anchor = last + timedelta(seconds=EPG_REFRESH_SECONDS)
                target = anchor.replace(hour=hh, minute=mm, second=0, microsecond=0)
                if target < anchor:
                    target += timedelta(days=1)
            delay = max((target - now).total_seconds(), 0.0)
            last = target
            _next_sync_epoch = target.timestamp()
        _refresh_event.wait(delay)
        _refresh_event.clear()
        if EPG_URL:
            do_load()


# ---------------------------------------------------------------------------
# База данных: запросы
# ---------------------------------------------------------------------------

def _u_lower(s):
    """Unicode-нижний регистр для поиска.

    Встроенные в SQLite LOWER() и LIKE ... COLLATE NOCASE сворачивают
    регистр только для ASCII-букв, кириллица не работает — поэтому
    регистрируем собственную функцию и используем её в запросах.
    """
    return s.lower() if isinstance(s, str) else s


def get_conn():
    if not state.ready:
        return None
    con = sqlite3.connect(DB_PATH, timeout=15)
    con.row_factory = sqlite3.Row
    con.create_function("u_lower", 1, _u_lower, deterministic=True)
    return con


def day_range(date_str, tz_minutes):
    """'2026-12-13' + смещение минут -> (начало, конец) дня в epoch UTC."""
    m = re.match(r"^(\d{4})-(\d{2})-(\d{2})$", date_str or "")
    if not m:
        raise HTTPException(400, "date должен быть в формате ГГГГ-ММ-ДД")
    y, mo, d = (int(x) for x in m.groups())
    local_midnight = datetime(y, mo, d, tzinfo=timezone(timedelta(minutes=tz_minutes)))
    start = int(local_midnight.timestamp())
    return start, start + 86400


# ---------------------------------------------------------------------------
# FastAPI
# ---------------------------------------------------------------------------

@asynccontextmanager
async def _lifespan(_app):
    """Старт приложения: первичная загрузка/проверка базы (современная
    замена устаревшего @app.on_event("startup"))."""
    _startup()
    yield


app = FastAPI(title="EPG Web", docs_url=None, redoc_url=None,
              openapi_url=None, lifespan=_lifespan)


@app.middleware("http")
async def no_cache(request, call_next):
    """Данные динамические — не даём браузеру кэшировать устаревшие версии.

    Исключение — /api/logo: логотипы статичны, их можно кэшировать надолго.
    """
    response = await call_next(request)
    if not request.url.path.startswith("/api/logo"):
        response.headers["Cache-Control"] = "no-store"
    return response


@app.get("/")
def index():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"), media_type="text/html; charset=utf-8")


@app.get("/api/status")
def api_status():
    return state_snapshot()


@app.get("/api/dates")
def api_dates(tz: int = Query(0, description="Смещение часового пояса клиента в минутах")):
    """Окно списка дат в часовом поясе клиента.

    Единственный источник списка дат для веб- и Android-клиентов: сервер
    знает и настройки окна (-EPG_PAST_DAYS / +EPG_FUTURE_DAYS), и реальные
    границы данных в базе, поэтому клиенты не дублируют эту логику.

    Возвращает {"dates": ["ГГГГ-ММ-ДД", ...]} - ISO-строки дат, где
    программы реально есть (пустые дни отсекаются). При пустой базе - [].
    """
    con = get_conn()
    if con is None:
        return {"dates": []}
    try:
        row = con.execute("SELECT MIN(start), MAX(stop) FROM programmes").fetchone()
    finally:
        con.close()
    min_start, max_stop = (row[0], row[1]) if row else (None, None)
    if min_start is None:
        return {"dates": []}
    tzinfo = timezone(timedelta(minutes=tz))
    today = datetime.now(tzinfo).date()
    start = today - timedelta(days=EPG_PAST_DAYS)
    end = today + timedelta(days=EPG_FUTURE_DAYS)
    # Обрезаем окно по фактическим границам данных в базе: пустых дней
    # в списке быть не должно.
    data_first = datetime.fromtimestamp(int(min_start), tz=timezone.utc).astimezone(tzinfo).date()
    data_last = (datetime.fromtimestamp(int(max_stop) - 1, tz=timezone.utc)
                 .astimezone(tzinfo).date())
    if start < data_first:
        start = data_first
    if end > data_last:
        end = data_last
    if end < start:
        end = start
    n_days = (end - start).days + 1
    return {"dates": [(start + timedelta(days=i)).isoformat() for i in range(n_days)]}


# ---------------------------------------------------------------------------
# Прокси логотипов каналов
#
# Источники EPG (например epg.one) отдают картинки только по http, а https у
# них нет (редирект уходит на http-зеркало). Если сервис открыт по https,
# браузер блокирует http-картинки как mixed content — логотипы не видны.
# Прокси /api/logo скачивает картинку на сервере и отдаёт её браузеру с того
# же origin, поэтому блокировки нет. Кэш в памяти + заголовок Cache-Control.
# ---------------------------------------------------------------------------

LOGO_CACHE_MAX = 512          # записей в кэше логотипов
LOGO_MAX_BYTES = 4 * 1024 * 1024
_logo_cache = {}
_logo_cache_order = []        # порядок LRU


def _is_public_url(url):
    """Защита от SSRF: разрешаем только внешние (публичные) адреса."""
    try:
        host = urllib.parse.urlparse(url).hostname
        if not host:
            return False
        for info in socket.getaddrinfo(host, None):
            if not ipaddress.ip_address(info[4][0]).is_global:
                return False
        return True
    except (OSError, ValueError):
        return False


class _NoPrivateRedirect(urllib.request.HTTPRedirectHandler):
    """Не разрешаем редиректы на внутренние адреса (SSRF)."""
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if not _is_public_url(newurl):
            raise urllib.error.HTTPError(newurl, code,
                                         "private address blocked", headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


_logo_opener = urllib.request.build_opener(_NoPrivateRedirect)


@app.get("/api/logo")
def api_logo(url: str = Query(...)):
    if not (url or "").lower().startswith(("http://", "https://")):
        raise HTTPException(400, "нужен http(s)-адрес")
    if not _is_public_url(url):
        raise HTTPException(400, "адрес недоступен")
    entry = _logo_cache.get(url)
    if entry is not None:
        _logo_cache_order.remove(url)
        _logo_cache_order.append(url)
    else:
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "epg-web/1.0"})
            with _logo_opener.open(req, timeout=20) as r:
                ctype = (r.headers.get_content_type() or "").split(";")[0].strip().lower()
                data = r.read(LOGO_MAX_BYTES + 1)
        except Exception:
            raise HTTPException(404, "логотип недоступен")
        if len(data) > LOGO_MAX_BYTES or not ctype.startswith("image/"):
            raise HTTPException(415, "не изображение")
        while len(_logo_cache) >= LOGO_CACHE_MAX:
            _logo_cache.pop(_logo_cache_order.pop(0), None)
        entry = (ctype, data)
        _logo_cache[url] = entry
        _logo_cache_order.append(url)
    ctype, data = entry
    return Response(content=data, media_type=ctype,
                    headers={"Cache-Control": "public, max-age=604800"})


# ---------------------------------------------------------------------------
# Авторизация и избранное
# ---------------------------------------------------------------------------

def _current_user(request):
    """По cookie сессии возвращает строку users или None."""
    token = request.cookies.get(COOKIE_NAME)
    if not token:
        return None
    uid = auth.parse_session(token)
    if uid is None:
        return None
    return auth.user_by_id(uid)  # None, если аккаунт удалён


def _require_user(request):
    user = _current_user(request)
    if user is None:
        raise HTTPException(401, "нужен вход")
    return user


# пути, открытые всем даже при AUTH_REQUIRED=1 (нужны для входа и
# чтобы фронтенд узнал о требовании авторизации)
_AUTH_PUBLIC = {"/", "/api/login", "/api/status"}


@app.middleware("http")
async def auth_gate(request, call_next):
    """AUTH_REQUIRED=1 — за авторизацией весь API кроме входа/статуса."""
    if (AUTH_REQUIRED and request.url.path.startswith("/api/")
            and request.url.path not in _AUTH_PUBLIC):
        if _current_user(request) is None:
            return JSONResponse({"detail": "нужен вход"}, status_code=401)
    return await call_next(request)


@app.middleware("http")
async def strip_base_path(request, call_next):
    """BASE_PATH — сервис за reverse-прокси на подпути (example.com/epg).

    Срезает префикс из scope["path"], поэтому роутер и auth_gate видят
    обычные пути. Этот middleware объявлен последним, значит внешний:
    префикс снимается ещё до auth_gate. Запрос к префиксу без завершающего
    слэша (/epg) разворачивается на /epg/ — без слэша относительные URL
    фронтенда разрешились бы в корне домена вместо подпути.
    """
    if not BASE_PATH:
        return await call_next(request)
    path = request.scope.get("path", "")
    if path == BASE_PATH:
        return RedirectResponse(BASE_PATH + "/", status_code=307)
    if path.startswith(BASE_PATH + "/"):
        request.scope["path"] = path[len(BASE_PATH):] or "/"
    return await call_next(request)


@app.post("/api/login")
async def api_login(request: Request, response: Response):
    ip = request.client.host if request.client else "?"
    allowed, retry = auth.check_login_rate(ip)
    if not allowed:
        raise HTTPException(429, f"Слишком много попыток входа, повторите через {retry} с")
    try:
        body = await request.json()
    except Exception:
        body = {}
    login = body.get("login") or ""
    password = body.get("password") or ""
    uid = auth.verify_user(login, password) if login and password else None
    if uid is None:
        auth.note_failed_login(ip)
        # единый текст ошибки — не выдаём, есть ли такой логин
        raise HTTPException(401, "Неверный логин или пароль")
    auth.reset_login_rate(ip)
    user = auth.user_by_id(uid)
    response.set_cookie(
        COOKIE_NAME,
        auth.make_session(uid, AUTH_SESSION_DAYS, auth.get_token_version(uid)),
        max_age=AUTH_SESSION_DAYS * 86400,
        httponly=True, samesite="lax", secure=AUTH_COOKIE_SECURE, path=COOKIE_PATH)
    return {"ok": True, "user": user["login"]}


@app.post("/api/logout")
def api_logout(request: Request, response: Response):
    # server-side инвалидация: повышаем token_version — все токены
    # пользователя (в т.ч. на других устройствах) перестают действовать
    user = _current_user(request)
    if user is not None:
        auth.bump_token_version(user["id"])
    response.delete_cookie(COOKIE_NAME, path=COOKIE_PATH)
    return {"ok": True}


@app.get("/api/me")
def api_me(request: Request):
    user = _current_user(request)
    return {"user": user["login"] if user else None}


@app.get("/api/favorites")
def api_favorites(request: Request):
    user = _require_user(request)
    return {"items": auth.get_favorites(user["id"])}


@app.post("/api/favorites/toggle")
async def api_favorites_toggle(request: Request):
    user = _require_user(request)
    try:
        body = await request.json()
    except Exception:
        body = {}
    channel = str(body.get("channel") or "").strip()
    if not channel:
        raise HTTPException(400, "не указан channel")
    fav = auth.toggle_favorite(user["id"], channel)
    return {"ok": True, "favorite": fav}


@app.post("/api/refresh")
def api_refresh():
    if not EPG_URL:
        raise HTTPException(400, "EPG_URL не задан — обновляться нечего")
    if state.loading:
        return {"ok": True, "message": "загрузка уже идёт"}
    threading.Thread(target=do_load, daemon=True).start()
    return {"ok": True, "message": "обновление запущено"}


@app.get("/api/categories")
def api_categories(limit: int = Query(300, ge=1, le=2000)):
    con = get_conn()
    if con is None:
        raise HTTPException(503, "программа ещё загружается")
    try:
        rows = con.execute("""
            SELECT c.name AS name, c.n AS n,
                   (SELECT COUNT(*) FROM chan_cats cc
                     JOIN channels ch ON ch.id = cc.channel_id
                     WHERE cc.category = c.name) AS n_chans
            FROM categories c
        """).fetchall()
        # сортировка: сначала русскоязычные категории (по алфавиту),
        # затем остальные (по алфавиту). COLLATE NOCASE в SQLite только
        # для ASCII, поэтому сортируем в Python (Unicode-регистронезависимо)
        def has_cyrillic(name):
            return any("\u0400" <= ch <= "\u04ff" for ch in name)
        rows.sort(key=lambda r: (0 if has_cyrillic(r["name"]) else 1,
                                 r["name"].lower(), r["name"]))
        return [{"name": r["name"], "count": r["n"], "channels": r["n_chans"]}
                for r in rows[:limit]]
    finally:
        con.close()


@app.get("/api/channels")
def api_channels(
    request: Request,
    q: str = "",
    category: str = "",
    fav: int = 0,
    limit: int = Query(200, ge=1, le=2000),
    offset: int = Query(0, ge=0),
):
    con = get_conn()
    if con is None:
        raise HTTPException(503, "программа ещё загружается")
    try:
        user = _current_user(request)
        fav_ids = set(auth.get_favorites(user["id"])) if user else set()
        where, args = [], []
        if fav:
            if not fav_ids:
                return {"total": 0, "items": []}
            ids = sorted(fav_ids)
            where.append(f"c.id IN ({','.join('?' * len(ids))})")
            args += ids
        if q:
            # регистронезависимо для любого алфавита, включая кириллицу
            # (SQLite-встроенный NOCASE работает только для ASCII)
            like = f"%{q.lower()}%"
            where.append("(u_lower(c.name) LIKE ? OR u_lower(c.alt) LIKE ? OR u_lower(c.id) LIKE ?)")
            args += [like, like, like + "%"]
        if category:
            where.append(
                "EXISTS (SELECT 1 FROM chan_cats cc WHERE cc.channel_id = c.id AND cc.category = ?)")
            args.append(category)
        w = ("WHERE " + " AND ".join(where)) if where else ""
        total = con.execute(
            f"SELECT COUNT(*) FROM channels c {w}", args).fetchone()[0]
        rows = con.execute(
            f"SELECT c.id, c.name, c.alt, c.icon FROM channels c {w} "
            f"ORDER BY c.name LIMIT ? OFFSET ?",
            args + [limit, offset]).fetchall()
        return {
            "total": total,
            "items": [{"id": r["id"], "name": r["name"], "alt": r["alt"], "icon": r["icon"],
                       "fav": r["id"] in fav_ids}
                      for r in rows],
        }
    finally:
        con.close()


@app.get("/api/programmes")
def api_programmes(
    channel: str = Query(..., min_length=1),
    date: str = Query(..., pattern=r"^\d{4}-\d{2}-\d{2}$"),
    tz: int = Query(0, ge=-840, le=840),
):
    con = get_conn()
    if con is None:
        raise HTTPException(503, "программа ещё загружается")
    try:
        start, end = day_range(date, tz)
        rows = con.execute(
            "SELECT p.id, p.start, p.stop, p.title, p.descr, p.rating, "
            " (SELECT GROUP_CONCAT(pc.category, ', ') FROM prog_categories pc "
            "  WHERE pc.prog_id = p.id) AS cats "
            "FROM programmes p "
            "WHERE p.channel_id = ? AND p.start < ? AND p.stop > ? "
            "ORDER BY p.start",
            (channel, end, start)).fetchall()
        return {
            "channel": channel,
            "date": date,
            "items": [{
                "id": r["id"],
                "start": r["start"],
                "stop": r["stop"],
                "title": r["title"],
                "desc": r["descr"],
                "rating": r["rating"],
                "categories": r["cats"],
            } for r in rows],
        }
    finally:
        con.close()


@app.get("/api/search")
def api_search(
    q: str = Query("", min_length=2),
    date: str = Query("", pattern=r"^\d{4}-\d{2}-\d{2}$|^$"),
    tz: int = Query(0, ge=-840, le=840),
    limit: int = Query(200, ge=1, le=1000),
):
    """Поиск по названиям программ (бонусом к поиску каналов)."""
    con = get_conn()
    if con is None:
        raise HTTPException(503, "программа ещё загружается")
    try:
        where, args = ["u_lower(p.title) LIKE ?"], [f"%{q.lower()}%"]
        if date:
            start, end = day_range(date, tz)
            where.append("p.start < ? AND p.stop > ?")
            args += [end, start]
        w = " AND ".join(where)
        rows = con.execute(
            f"SELECT p.id, p.channel_id, p.start, p.stop, p.title, c.name AS channel_name "
            f"FROM programmes p JOIN channels c ON c.id = p.channel_id "
            f"WHERE {w} ORDER BY p.start LIMIT ?",
            args + [limit]).fetchall()
        return {
            "items": [{
                "id": r["id"],
                "channel": r["channel_id"],
                "channel_name": r["channel_name"],
                "start": r["start"],
                "stop": r["stop"],
                "title": r["title"],
            } for r in rows],
        }
    finally:
        con.close()


@app.exception_handler(503)
def handler_503(request, exc):
    return JSONResponse(state_snapshot(), status_code=503)


# ---------------------------------------------------------------------------
# Старт
# ---------------------------------------------------------------------------

def _startup():
    os.makedirs(DATA_DIR, exist_ok=True)
    if EPG_URL:
        if _db_stale():
            threading.Thread(target=do_load, daemon=True).start()
        else:
            _mark_ready_from_db()
            log.info("База актуальна — источник не скачиваю "
                     "(интервал EPG_REFRESH=%s)", env("EPG_REFRESH") or "0")
        if EPG_REFRESH_AT_RAW and EPG_REFRESH_AT is None:
            raw_str = _fmt_hhmm(EPG_REFRESH_AT_RAW)
            if EPG_REFRESH_SECONDS <= 0:
                log.warning("EPG_REFRESH_AT=%s задано, но EPG_REFRESH=0 - "
                            "автообновление отключено", raw_str)
            else:
                log.warning("EPG_REFRESH_AT=%s не используется: EPG_REFRESH=%s - "
                            "время начала работает только для целого числа "
                            "суток/недель (3d, 1w)",
                            raw_str, env("EPG_REFRESH") or "0")
        if EPG_REFRESH_SECONDS > 0:
            if EPG_REFRESH_AT:
                log.info("Автообновление: интервал %s, время начала %s "
                         "(местное время сервера)",
                         env("EPG_REFRESH") or "0", EPG_REFRESH_AT_STR)
            threading.Thread(target=refresh_loop, daemon=True).start()
    else:
        _mark_ready_from_db()
        if not state.ready:
            with state.lock:
                state.error = "EPG_URL не задан"


class _SilentStatusFilter(logging.Filter):
    """Не логировать постоянный опрос /api/status из интерфейса."""
    def filter(self, record):
        return "/api/status" not in record.getMessage()


if __name__ == "__main__":
    import uvicorn
    logging.getLogger("uvicorn.access").addFilter(_SilentStatusFilter())
    uvicorn.run(app, host=HOST, port=PORT, log_level="info")
