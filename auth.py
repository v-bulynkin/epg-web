#!/usr/bin/env python3
"""
Аутентификация и избранное для EPG Web.

Пользователи и избранное хранятся в ОТДЕЛЬНОЙ базе SQLite (auth.db в DATA_DIR):
база программ epg.db атомарно подменяется при каждом перестроении источника,
поэтому данные пользователей в ней держать нельзя.

  Пароли:  PBKDF2-HMAC-SHA256 (stdlib hashlib, без внешних зависимостей),
           у каждого пользователя свой случайный salt, сравнение через
           hmac.compare_digest.
  Сессии:  stateless cookie "base64url(user_id:expires).base64url(HMAC)",
           секрет лежит в таблице meta базы auth.db (генерируется один раз).
  Лимит:   in-memory rate limiting попыток входа по IP.

Импортируется и app.py (веб-эндпоинты), и manage_users.py (создание аккаунтов).
"""

import base64
import hashlib
import hmac
import os
import secrets
import sqlite3
import threading
import time

_PBKDF2_ROUNDS = 200_000

_db_path = None
_secret = None
_lock = threading.Lock()
_login_attempts = {}  # ip -> [count, window_start]

# лимит попыток входа
LIMIT_ATTEMPTS = 20
LIMIT_WINDOW = 900  # 15 минут


# ---------------------------------------------------------------------------
# Инициализация
# ---------------------------------------------------------------------------

def init(data_dir, session_days=30):
    """Создаёт каталог, таблицы и секрет сессий. Вызывается при старте."""
    global _db_path, _secret
    os.makedirs(data_dir, exist_ok=True)
    _db_path = os.path.join(data_dir, "auth.db")
    con = _conn()
    con.executescript("""
        CREATE TABLE IF NOT EXISTS users(
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            login TEXT NOT NULL UNIQUE,
            pw_hash TEXT NOT NULL,
            salt TEXT NOT NULL,
            created_at INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS favorites(
            user_id INTEGER NOT NULL,
            channel_id TEXT NOT NULL,
            added_at INTEGER NOT NULL,
            PRIMARY KEY(user_id, channel_id));
        CREATE TABLE IF NOT EXISTS meta(k TEXT PRIMARY KEY, v TEXT NOT NULL);
    """)
    con.execute("INSERT OR IGNORE INTO meta(k, v) VALUES ('session_secret', ?)",
                (secrets.token_hex(32),))
    con.execute("INSERT OR IGNORE INTO meta(k, v) VALUES ('session_days', ?)",
                (str(int(session_days)),))
    # миграция: версия токена для server-side инвалидации сессий
    cols = [r["name"] for r in con.execute("PRAGMA table_info(users)")]
    if "token_version" not in cols:
        con.execute("ALTER TABLE users ADD COLUMN token_version INTEGER NOT NULL DEFAULT 1")
    con.commit()
    con.close()
    _secret = _get_secret()


def _conn():
    con = sqlite3.connect(_db_path, timeout=15)
    con.row_factory = sqlite3.Row
    return con


def _get_secret():
    con = _conn()
    row = con.execute("SELECT v FROM meta WHERE k='session_secret'").fetchone()
    con.close()
    if row is None:  # на случай внешнего удаления — генерируем новый
        with _lock:
            con = _conn()
            con.execute("INSERT OR IGNORE INTO meta(k, v) VALUES ('session_secret', ?)",
                        (secrets.token_hex(32),))
            con.commit()
            row = con.execute("SELECT v FROM meta WHERE k='session_secret'").fetchone()
            con.close()
    return row["v"].encode("ascii")


# ---------------------------------------------------------------------------
# Пароли и пользователи
# ---------------------------------------------------------------------------

def hash_password(password, salt_hex):
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"),
                             bytes.fromhex(salt_hex), _PBKDF2_ROUNDS)
    return dk.hex()


def add_user(login, password):
    """Создаёт пользователя или сбрасывает пароль (upsert).
    Логин нормализуется к нижнему регистру."""
    login = (login or "").strip().lower()
    if not login:
        raise ValueError("пустой логин")
    if not password:
        raise ValueError("пустой пароль")
    salt = secrets.token_hex(16)
    with _lock:
        con = _conn()
        con.execute(
            "INSERT INTO users(login, pw_hash, salt, created_at) VALUES (?,?,?,?) "
            "ON CONFLICT(login) DO UPDATE SET pw_hash=excluded.pw_hash, "
            "salt=excluded.salt, token_version=token_version+1",
            (login, hash_password(password, salt), salt, int(time.time())))
        con.commit()
        con.close()


def delete_user(login):
    """Удаляет пользователя вместе с избраным. True, если пользователь был."""
    login = (login or "").strip().lower()
    with _lock:
        con = _conn()
        row = con.execute("SELECT id FROM users WHERE login=?", (login,)).fetchone()
        if row is None:
            con.close()
            return False
        con.execute("DELETE FROM favorites WHERE user_id=?", (row["id"],))
        con.execute("DELETE FROM users WHERE id=?", (row["id"],))
        con.commit()
        con.close()
    return True


def list_users():
    con = _conn()
    rows = con.execute("SELECT login, created_at FROM users ORDER BY login").fetchall()
    con.close()
    return [(r["login"], r["created_at"]) for r in rows]


def verify_user(login, password):
    """Возвращает user_id или None. PBKDF2 считается всегда (даже для
    несуществующего логина) — чтобы время ответа не выдавало наличие аккаунта."""
    login = (login or "").strip().lower()
    con = _conn()
    row = con.execute("SELECT id, pw_hash, salt FROM users WHERE login=?",
                      (login,)).fetchone()
    con.close()
    if row is None:
        hash_password(password or "", "00" * 16)  # dummy-выравнивание времени
        return None
    if hmac.compare_digest(hash_password(password or "", row["salt"]), row["pw_hash"]):
        return row["id"]
    return None


def user_by_id(user_id):
    con = _conn()
    row = con.execute("SELECT id, login FROM users WHERE id=?", (user_id,)).fetchone()
    con.close()
    return row


# ---------------------------------------------------------------------------
# Сессии (подписанная cookie)
# ---------------------------------------------------------------------------

def _b64e(b):
    return base64.urlsafe_b64encode(b).decode("ascii").rstrip("=")


def _b64d(s):
    return base64.urlsafe_b64decode(s + "=" * (-len(s) % 4))


def make_session(user_id, days=30, version=1):
    exp = int(time.time()) + int(days) * 86400
    payload = _b64e(f"{user_id}:{exp}:{version}".encode("ascii"))
    sig = _b64e(hmac.new(_secret, payload.encode("ascii"), hashlib.sha256).digest())
    return f"{payload}.{sig}"


def get_token_version(user_id):
    """Текущая версия токена пользователя (или None, если удалён)."""
    con = _conn()
    row = con.execute("SELECT token_version FROM users WHERE id=?", (user_id,)).fetchone()
    con.close()
    return row["token_version"] if row is not None else None


def bump_token_version(user_id):
    """Инвалидирует все активные сессии пользователя (выход, смена пароля)."""
    with _lock:
        con = _conn()
        con.execute("UPDATE users SET token_version=token_version+1 WHERE id=?",
                    (user_id,))
        con.commit()
        con.close()


def parse_session(token):
    """Возвращает user_id или None (неверная подпись / истёк срок)."""
    if not token or "." not in token:
        return None
    payload, _, sig = token.rpartition(".")
    expect = _b64e(hmac.new(_secret, payload.encode("ascii"), hashlib.sha256).digest())
    if not hmac.compare_digest(sig, expect):
        return None
    try:
        uid_s, exp_s, ver_s = _b64d(payload).decode("ascii").split(":")
        uid, exp, ver = int(uid_s), int(exp_s), int(ver_s)
    except (ValueError, UnicodeDecodeError):
        return None
    if exp < time.time():
        return None
    if get_token_version(uid) != ver:  # сессия отозвана (выход/смена пароля)
        return None
    return uid


# ---------------------------------------------------------------------------
# Избранное
# ---------------------------------------------------------------------------

def get_favorites(user_id):
    con = _conn()
    rows = con.execute(
        "SELECT channel_id FROM favorites WHERE user_id=? ORDER BY added_at",
        (user_id,)).fetchall()
    con.close()
    return [r["channel_id"] for r in rows]


def toggle_favorite(user_id, channel_id):
    """Возвращает True, если канал добавлен в избранное, False — если удалён."""
    with _lock:
        con = _conn()
        row = con.execute("SELECT 1 FROM favorites WHERE user_id=? AND channel_id=?",
                          (user_id, channel_id)).fetchone()
        if row:
            con.execute("DELETE FROM favorites WHERE user_id=? AND channel_id=?",
                        (user_id, channel_id))
        else:
            con.execute("INSERT OR REPLACE INTO favorites(user_id, channel_id, added_at) "
                        "VALUES (?,?,?)", (user_id, channel_id, int(time.time())))
        con.commit()
        con.close()
    return row is None


# ---------------------------------------------------------------------------
# Rate limiting попыток входа (in-memory)
# ---------------------------------------------------------------------------

def check_login_rate(ip):
    """Возвращает (можно_пробовать, секунд_до_сброса)."""
    now = time.time()
    with _lock:
        if len(_login_attempts) > 4096:  # подчистка от мусора
            for k in [k for k, v in _login_attempts.items()
                      if now - v[1] > LIMIT_WINDOW]:
                del _login_attempts[k]
        entry = _login_attempts.get(ip)
        if entry is None or now - entry[1] > LIMIT_WINDOW:
            return True, 0
        if entry[0] >= LIMIT_ATTEMPTS:
            return False, int(LIMIT_WINDOW - (now - entry[1])) + 1
        return True, 0


def note_failed_login(ip):
    now = time.time()
    with _lock:
        entry = _login_attempts.get(ip)
        if entry is None or now - entry[1] > LIMIT_WINDOW:
            _login_attempts[ip] = [1, now]
        else:
            entry[0] += 1


def reset_login_rate(ip):
    with _lock:
        _login_attempts.pop(ip, None)