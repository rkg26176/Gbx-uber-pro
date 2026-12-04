import asyncio
import datetime
import hashlib
import hmac
import json
import os
import random
import re
import secrets
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, quote
import requests
from requests.exceptions import RequestException
from playwright.sync_api import sync_playwright, Error as PlaywrightError
from telegram import (
    BotCommand,
    BotCommandScopeChat,
    BotCommandScopeDefault,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
    Update,
    WebAppInfo,
)
from telegram.error import TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    filters,
)


# =====================================================================
# 0. FIREBASE REALTIME DATABASE CONFIG (WITH `uber/` PREFIX) + LOCAL SAVE
# =====================================================================

FIREBASE_DB_URL = os.getenv(
    "FIREBASE_DB_URL",
    "https://gold-drop-55ee9-default-rtdb.asia-southeast1.firebasedatabase.app/",
).rstrip("/")

PROJECT_NAME = os.getenv("PROJECT_NAME", "uber").strip() or "uber"
PASSKEY_WEB_URL = os.getenv("PASSKEY_WEB_URL", "").strip()
PASSKEY_RP_ID = os.getenv("PASSKEY_RP_ID", "").strip() or None
TASK_TTL_SEC = 120
PASSKEY_HANDOFF_SESSIONS: dict[str, dict] = {}
_HANDOFF_LOCK = threading.Lock()

FIREBASE_SERVICE_ACCOUNT_JSON = os.getenv(
    "FIREBASE_SERVICE_ACCOUNT_JSON",
    json.dumps(
        {
            "type": "service_account",
            "project_id": "gold-drop-55ee9",
            "private_key_id": "83a4119b16491c32286bd4c9b6eea8ed39afb312",
            "private_key": """-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQC69mmv1Hl5n1Kh
5qhfrThMFwQSYGgbVHCewIyLYYvJdPnYfYnGD/SYmx0/Q1XrXXJNcMb8/P20cmxD
BORhmqiGh/BQW0q78gVXGFz7fCeRREti0/MXIhcfc40nJSskpBTLO2uYiATBVubg
Uow5N1auZ4nSwXbU4KkrrjO9jcV9V8e5EH/XDrDx8l7w1intunOf8H1cAQ0Ec+lS
q3UmoUXGuKpSZhcHCbfmRoGZNlsubPF9lSCXxg0A0TCR/DhzkiRK1brBQcPn/K4L
zaQaJLvrkLi6nB5xOY+PsyvhtK/75nL5Q4FxLhYjpmj9hYQXR8b7jU6IsnOuJDN5
b7Q3ta7zAgMBAAECggEABkJX9nLToEd20ARuc9fE6QFxXS0+hh3t94G79lybYbgL
U7W4qctV89DZmGyoZlP4R7f7V6zKJdFSn/uKx1yhFg6VHvqwVG8EbKPcVQwjaWuL
u6nivs4hFtLaymaJp0b9bh0LGCpYsmiL/2g7Lo74ABouuIktqnAHsPaBw33eSXG+
e8QG0dZDs/ko3Ki8rjW5YNPWgnlDmFLXFwH0HOs09L5+74JiYrH2bhbzNnhiCcXR
6nC/34O8jDUvuscfZ29hu5TTB550gNDIF3LpfxkSwoiKDkNaEWERk10LZAEyLCCs
K7Zhw/ERyIXyO7ZdLC+pi3tFI3qteQu4iW+NN8MphQKBgQDnpqBzjzToyqpt+Vog
/+tX3qxOYCQ7YFk5GKwiCnzkgghe7IcxtBj5LzYjQyW3yWNzpkv5T2esdmMTq1jz
rgU4hEoDA275TxtcCls49LhHxfQ9Lola5sEFvlXa7ohjBRx7XIpXIFhGrIh2mwEc
Scww88w34v398IKd2czBrB6BXwKBgQDOnUp3p3WRx32erWoNeP+mR3lFoOlugW6n
yqRIFfC0r72dJNSLB/qdnG+t6FSNBqkPdVCE/YuVOk8pUYUZUKTNF+PmrCeg7kGB
yorodUnoS3iX7FZzafQPq18bqSmfTtxXfYS9ez3HCL6OzOJ2TCM1Dae5BAq0RiYa
ROvalT5W7QKBgC9KSektbAy2CvLme6rO8/l9QMnDQMJKWgyY59MPNw3jKdhPCw5v
iMWeCLxMIfASEdZzNYFQ34ZKqNFEIqWkefZes0lIMyh8KMayaosHEnO8iq7OyEWh
Y/hLMfW+ymMEkRrx+l/s/3h2Emm8HQ7sVd4Mdz1VfqqPpeqZov5Kp/ObAoGAKcW/
QoXGzVxp12T0JhkqhrG4oQ0xZLgiaSYdJL3a1o0ZZuYFWr6YOrlgEucAASsxjwCG
8PxZ9ie9zXq/0ChvyU9lMkPoFy9UaytJ/kmIUcDAdua/a8ImJ+zb47nFwoGtJrsn
1S9PhCgObsyZlJU8IQPLvypEB8KO/YylqqG14tkCgYBUa9iPhiv1aPe9dqcc9s9C
k0lSTaVKhYWmuWuXyKnV8KWpyJfXqIvZjSwjkqTESKYv/p3uSr7nWLPfghXKeGkV
gZaDwTvhY0W5xLKT6/C0qbB8m9dzJB6F+BulZdkacSNHLS49wkGRUYdZQs0Ekuaw
4mNzloSI15gp87eGpqIZoA==
-----END PRIVATE KEY-----""",
            "client_email": "firebase-adminsdk-fbsvc@gold-drop-55ee9.iam.gserviceaccount.com",
            "client_id": "110902620906741466621",
            "auth_uri": "https://accounts.google.com/o/oauth2/auth",
            "token_uri": "https://oauth2.googleapis.com/token",
            "auth_provider_x509_cert_url": "https://www.googleapis.com/oauth2/v1/certs",
            "client_x509_cert_url": "https://www.googleapis.com/robot/v1/metadata/x509/firebase-adminsdk-fbsvc%40gold-drop-55ee9.iam.gserviceaccount.com",
            "universe_domain": "googleapis.com",
        }
    ),
)

UBER_DB_PREFIX = "uber"
LOCAL_BACKUP_FILE = os.getenv("UBER_LOCAL_BACKUP_FILE", "uber_sessions_backup.json")
_LOCAL_LOCK = threading.Lock()
_FIREBASE_AUTH_CACHE: dict[str, object] = {"token": None, "expires_at": 0.0}


def _read_local_backup() -> dict:
    with _LOCAL_LOCK:
        if not os.path.exists(LOCAL_BACKUP_FILE):
            return {"users": {}, "records": {}}
        try:
            with open(LOCAL_BACKUP_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)
                if isinstance(data, dict):
                    data.setdefault("users", {})
                    data.setdefault("records", {})
                    return data
        except Exception:
            pass
        return {"users": {}, "records": {}}


def _write_local_backup(data: dict) -> None:
    with _LOCAL_LOCK:
        try:
            with open(LOCAL_BACKUP_FILE, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
        except Exception:
            pass


def _normalize_uber_path(subpath: str) -> str:
    clean = str(subpath or "").strip().strip("/")
    if not clean:
        return UBER_DB_PREFIX
    if clean == UBER_DB_PREFIX or clean.startswith(f"{UBER_DB_PREFIX}/"):
        return clean
    return f"{UBER_DB_PREFIX}/{clean}"


def _get_firebase_access_token() -> str | None:
    now = time.time()
    cached_tok = _FIREBASE_AUTH_CACHE.get("token")
    cached_exp = float(_FIREBASE_AUTH_CACHE.get("expires_at") or 0.0)
    if isinstance(cached_tok, str) and cached_tok and now < (cached_exp - 30):
        return cached_tok

    try:
        sa = json.loads(FIREBASE_SERVICE_ACCOUNT_JSON)
    except Exception:
        return None

    client_email = sa.get("client_email")
    private_key = sa.get("private_key")
    token_uri = sa.get("token_uri") or "https://oauth2.googleapis.com/token"
    if not client_email or not private_key:
        return None

    try:
        import base64
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import padding

        def _b64url(data: bytes) -> str:
            return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")

        header_b64 = _b64url(
            json.dumps({"alg": "RS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8")
        )
        iat = int(now)
        exp = iat + 3600
        claim_set = {
            "iss": client_email,
            "scope": "https://www.googleapis.com/auth/firebase.database https://www.googleapis.com/auth/userinfo.email",
            "aud": token_uri,
            "iat": iat,
            "exp": exp,
        }
        claims_b64 = _b64url(json.dumps(claim_set, separators=(",", ":")).encode("utf-8"))
        signing_input = f"{header_b64}.{claims_b64}".encode("ascii")

        key_obj = serialization.load_pem_private_key(private_key.encode("utf-8"), password=None)
        signature = key_obj.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
        jwt_assertion = f"{header_b64}.{claims_b64}.{_b64url(signature)}"

        resp = requests.post(
            token_uri,
            data={
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": jwt_assertion,
            },
            timeout=15,
        )
        if 200 <= resp.status_code < 300:
            payload = resp.json()
            tok = payload.get("access_token")
            expires_in = int(payload.get("expires_in") or 3600)
            if tok:
                _FIREBASE_AUTH_CACHE["token"] = tok
                _FIREBASE_AUTH_CACHE["expires_at"] = time.time() + expires_in
                return tok
    except Exception:
        return None

    return None


def _firebase_url(subpath: str) -> str:
    full_path = _normalize_uber_path(subpath)
    base = f"{FIREBASE_DB_URL}/{full_path}.json"
    auth_secret = os.getenv("FIREBASE_DB_SECRET", "").strip()
    if auth_secret:
        return f"{base}?auth={auth_secret}"
    token = _get_firebase_access_token()
    if token:
        return f"{base}?access_token={token}"
    return base


def uber_db_put(subpath: str, data: object, timeout: int = 15) -> dict:
    norm = _normalize_uber_path(subpath)
    backup = _read_local_backup()
    backup.setdefault("records", {})[norm] = data
    _write_local_backup(backup)

    if not FIREBASE_DB_URL:
        return {"ok": True, "saved_to": "local_backup"}
    url = _firebase_url(subpath)
    try:
        resp = requests.put(url, json=data, timeout=timeout)
        body = resp.json() if resp.content else None
        return {"ok": 200 <= resp.status_code < 300, "status_code": resp.status_code, "body": body}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "saved_to": "local_backup"}


def uber_db_patch(subpath: str, data: dict, timeout: int = 15) -> dict:
    norm = _normalize_uber_path(subpath)
    backup = _read_local_backup()
    existing = backup.setdefault("records", {}).get(norm)
    if isinstance(existing, dict) and isinstance(data, dict):
        merged = dict(existing)
        merged.update(data)
        backup["records"][norm] = merged
    else:
        backup["records"][norm] = data
    _write_local_backup(backup)

    if not FIREBASE_DB_URL:
        return {"ok": True, "saved_to": "local_backup"}
    url = _firebase_url(subpath)
    try:
        resp = requests.patch(url, json=data, timeout=timeout)
        body = resp.json() if resp.content else None
        return {"ok": 200 <= resp.status_code < 300, "status_code": resp.status_code, "body": body}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "saved_to": "local_backup"}


def uber_db_get(subpath: str, timeout: int = 15) -> dict:
    norm = _normalize_uber_path(subpath)
    if FIREBASE_DB_URL:
        url = _firebase_url(subpath)
        try:
            resp = requests.get(url, timeout=timeout)
            if 200 <= resp.status_code < 300:
                body = resp.json() if resp.content else None
                if body is not None:
                    return {"ok": True, "status_code": resp.status_code, "data": body}
        except Exception:
            pass

    backup = _read_local_backup()
    if norm in backup.get("records", {}):
        return {"ok": True, "status_code": 200, "data": backup["records"][norm], "source": "local_backup"}
    return {"ok": False, "data": None, "error": "Not found"}


def uber_db_delete(subpath: str, timeout: int = 15) -> dict:
    norm = _normalize_uber_path(subpath)
    backup = _read_local_backup()
    backup.get("records", {}).pop(norm, None)
    _write_local_backup(backup)

    if not FIREBASE_DB_URL:
        return {"ok": True}
    url = _firebase_url(subpath)
    try:
        resp = requests.delete(url, timeout=timeout)
        body = resp.json() if resp.content else None
        return {"ok": 200 <= resp.status_code < 300, "status_code": resp.status_code, "body": body}
    except Exception as exc:
        return {"ok": False, "error": str(exc)}


def persist_uber_user_session(user_id: int, session_data: dict) -> dict:
    payload = {
        "namespace": UBER_DB_PREFIX,
        "user_id": int(user_id),
        "verified": bool(session_data.get("verified")),
        "missing_channels": session_data.get("missing_channels", []),
        "last_checked_at": session_data.get("last_checked_at", 0.0),
        "saved_email": session_data.get("saved_email"),
        "saved_name": session_data.get("saved_name"),
        "used_dot_emails": session_data.get("used_dot_emails", []),
        "active_accounts": session_data.get("active_accounts", []),
        "selected_account_id": session_data.get("selected_account_id"),
        "mini_web_theme": session_data.get("mini_web_theme", "dark"),
        "passkey_data": session_data.get("passkey_data"),
        "ride_history": session_data.get("ride_history", []),
        "ride_state": session_data.get("ride_state", {}),
        "updated_at": datetime.datetime.utcnow().isoformat() + "Z",
    }
    backup = _read_local_backup()
    backup.setdefault("users", {})[str(int(user_id))] = payload
    _write_local_backup(backup)
    return uber_db_put(f"users/{int(user_id)}", payload)


def load_uber_user_session(user_id: int) -> dict | None:
    res = uber_db_get(f"users/{int(user_id)}")
    if res.get("ok") and isinstance(res.get("data"), dict):
        return res["data"]
    backup = _read_local_backup()
    local_user = backup.get("users", {}).get(str(int(user_id)))
    return local_user if isinstance(local_user, dict) else None


def persist_uber_record(category: str, key: str, record: dict) -> dict:
    safe_cat = str(category).strip().strip("/")
    safe_key = str(key).strip().strip("/")
    wrapped = {
        "namespace": UBER_DB_PREFIX,
        "category": safe_cat,
        "data": record,
        "saved_at": datetime.datetime.utcnow().isoformat() + "Z",
    }
    return uber_db_put(f"{safe_cat}/{safe_key}", wrapped)


# =====================================================================
# 0B. PASSKEY HANDOFF TASK MANAGEMENT & WORKER POLLING
# =====================================================================

def _refresh_handoff_task_status(task_id: str) -> dict | None:
    with _HANDOFF_LOCK:
        task = PASSKEY_HANDOFF_SESSIONS.get(task_id)
        if not task:
            return None
        if task["status"] == "pending" and (time.time() - task["created_at"]) > TASK_TTL_SEC:
            task["status"] = "expired"
        return dict(task)


def create_passkey_handoff_task(
    origin_base: str = "",
    user_id: int | None = None,
    email: str = "",
    name: str = "",
) -> dict:
    now = time.time()
    with _HANDOFF_LOCK:
        expired_ids = [
            tid for tid, s in PASSKEY_HANDOFF_SESSIONS.items()
            if s["status"] == "pending" and (now - s["created_at"]) > TASK_TTL_SEC
        ]
        for tid in expired_ids:
            PASSKEY_HANDOFF_SESSIONS[tid]["status"] = "expired"

        task_id = secrets.token_urlsafe(16)
        challenge_b64 = secrets.token_urlsafe(32)
        clean_origin = (origin_base or os.getenv("MINI_WEB_BASE_URL", "http://localhost:8000")).strip().rstrip("/")
        PASSKEY_HANDOFF_SESSIONS[task_id] = {
            "status": "pending",
            "created_at": now,
            "challenge": challenge_b64,
            "user_id": user_id,
            "email": email,
            "name": name,
            "data": None,
        }
    return {
        "task_id": task_id,
        "challenge": challenge_b64,
        "mini_web_url": (
            f"{clean_origin}/verify/{task_id}"
            f"?task_id={quote(task_id)}&challenge={quote(challenge_b64)}"
            f"&email={quote(email)}&name={quote(name)}&autoclose=1"
        ),
        "expires_in": TASK_TTL_SEC,
    }


def complete_passkey_handoff_task(payload_dict: dict, incoming_cookies: str | None = None) -> tuple[int, dict]:
    task_id = str(payload_dict.get("task_id") or "").strip()
    if not task_id:
        return 404, {"ok": False, "detail": "Invalid task_id"}

    with _HANDOFF_LOCK:
        task = PASSKEY_HANDOFF_SESSIONS.get(task_id)
        if not task:
            return 404, {"ok": False, "detail": "Invalid task_id"}
        if task["status"] == "pending" and (time.time() - task["created_at"]) > TASK_TTL_SEC:
            task["status"] = "expired"
        if task["status"] == "expired":
            return 410, {"ok": False, "detail": "Task expired"}

        verified = bool(payload_dict.get("verified"))
        if not verified:
            task["status"] = "failed"
            task["data"] = {
                "error": payload_dict.get("error") or "User cancelled or passkey failed",
                "incoming_cookies": incoming_cookies,
            }
            return 200, {"ok": False, "status": "failed"}

        task["status"] = "verified"
        task["data"] = {
            "action": payload_dict.get("action") or "passkey_verified",
            "id": payload_dict.get("id") or payload_dict.get("credential_id"),
            "credential_id": payload_dict.get("credential_id") or payload_dict.get("id"),
            "client_data_json": payload_dict.get("client_data_json") or payload_dict.get("clientDataJSON_b64url"),
            "authenticator_data": payload_dict.get("authenticator_data") or payload_dict.get("authenticatorData_b64url"),
            "attestation_object": payload_dict.get("attestation_object") or payload_dict.get("attestationObject_b64url"),
            "signature": payload_dict.get("signature") or payload_dict.get("signature_b64url"),
            "extra_cookies": payload_dict.get("extra_cookies"),
            "incoming_cookies": incoming_cookies,
            "note": payload_dict.get("note"),
        }
        uid = task.get("user_id")
        if uid is not None:
            sess = get_user_session(int(uid))
            sess["passkey_data"] = task["data"]
            accounts = list(sess.get("active_accounts") or [])
            sel_id = sess.get("selected_account_id")
            for acc in accounts:
                if str(acc.get("account_id")) == str(sel_id):
                    acc["passkey"] = task["data"]
                    persist_uber_record("auth_sessions", str(acc["account_id"]), acc)
                    break
            sess["active_accounts"] = accounts
            persist_uber_user_session(int(uid), sess)
            persist_uber_record("passkeys", str(uid), {"task_id": task_id, **task["data"]})
        return 200, {"ok": True, "status": "verified"}


def get_passkey_handoff_task_status(task_id: str) -> tuple[int, dict]:
    task = _refresh_handoff_task_status(str(task_id or "").strip())
    if not task:
        return 404, {"ok": False, "detail": "Invalid task_id"}
    return 200, {
        "task_id": task_id,
        "status": task["status"],
        "data": task["data"],
    }


def wait_for_passkey_handoff(
    base_url: str = "http://localhost:8000",
    timeout_sec: int = 120,
    poll_interval: float = 2.0,
) -> dict:
    clean_base = str(base_url or "http://localhost:8000").rstrip("/")
    create_resp = requests.post(f"{clean_base}/create-task", timeout=10)
    create_resp.raise_for_status()
    created = create_resp.json()
    task_id = created["task_id"]
    mini_web_url = created["mini_web_url"]
    print(f"User ko yeh link bhejein: {mini_web_url}")

    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        try:
            status_resp = requests.get(f"{clean_base}/task-status/{task_id}", timeout=10)
            status_resp.raise_for_status()
            res = status_resp.json()
        except requests.RequestException:
            time.sleep(poll_interval)
            continue

        state = res.get("status")
        if state == "verified":
            return res.get("data") or {}
        if state in ("failed", "expired"):
            raise RuntimeError(f"Passkey handoff {state}: {res.get('data')}")
        time.sleep(poll_interval)

    raise TimeoutError("Passkey verification time out ho gaya.")


# =====================================================================
# 1. CHANNEL CONFIG, ACCESS LOCKS, ADMIN, MAINTENANCE & BUTTON COLORS
# =====================================================================

CHANNELS = {
    "-1003332858806": {
        "name": "📢 GBX LOOT",
        "url": "https://t.me/+6ByfGDRBKgsxMjZl",
    },
    "-1003630519339": {
        "name": "📢 GBX EARN",
        "url": "https://t.me/+OWrCoeF-JutmNjg1",
    },
    "-1003197501531": {
        "name": "📢 GBX ZONE",
        "url": "https://t.me/+f2mWfDs6EUIxYTBl",
    },
    "-1003862251237": {
        "name": "💬 Join Group Chat (GC)",
        "url": "https://t.me/+O_-kEF2f5f1kMjdl",
    },
}

SUPPORT_BOT_USERNAME = "gbx_support_bot"
SUPPORT_BOT_URL = f"https://t.me/{SUPPORT_BOT_USERNAME}"

_raw_admins = os.getenv("ADMIN_USER_IDS", "").strip()
ADMIN_USER_IDS: set[int] = {
    int(x.strip()) for x in _raw_admins.split(",") if x.strip().isdigit()
}

MAINTENANCE_MODE: bool = False
KNOWN_USER_IDS: set[int] = set()

FEATURE_UNLOCK_FLAGS = {
    "create_account": True,
    "my_account": True,
    "wallet": False,
    "customer_support": True,
    "mini_web": True,
}

USER_SESSIONS: dict[int, dict] = {}


def is_admin_user(user_id: int | None) -> bool:
    return bool(user_id is not None and int(user_id) in ADMIN_USER_IDS)


def _sync_maintenance_and_users_from_db() -> None:
    global MAINTENANCE_MODE
    m_res = uber_db_get("system/maintenance_mode")
    if m_res.get("ok") and isinstance(m_res.get("data"), dict):
        MAINTENANCE_MODE = bool(m_res["data"].get("enabled", False))
    elif m_res.get("ok") and isinstance(m_res.get("data"), bool):
        MAINTENANCE_MODE = bool(m_res["data"])

    u_res = uber_db_get("users_list")
    if u_res.get("ok") and isinstance(u_res.get("data"), dict):
        for k in u_res["data"].keys():
            if str(k).isdigit():
                KNOWN_USER_IDS.add(int(k))


def set_maintenance_mode_state(enabled: bool, admin_id: int | None = None) -> bool:
    global MAINTENANCE_MODE
    MAINTENANCE_MODE = bool(enabled)
    uber_db_put(
        "system/maintenance_mode",
        {
            "namespace": UBER_DB_PREFIX,
            "enabled": MAINTENANCE_MODE,
            "updated_by": admin_id,
            "updated_at": datetime.datetime.utcnow().isoformat() + "Z",
        },
    )
    return MAINTENANCE_MODE


def register_user_in_list(user) -> None:
    if not user or not getattr(user, "id", None):
        return
    uid = int(user.id)
    KNOWN_USER_IDS.add(uid)
    record = {
        "namespace": UBER_DB_PREFIX,
        "user_id": uid,
        "username": getattr(user, "username", None),
        "first_name": getattr(user, "first_name", None),
        "last_name": getattr(user, "last_name", None),
        "last_seen": datetime.datetime.utcnow().isoformat() + "Z",
    }
    uber_db_patch(f"users_list/{uid}", record)


def _build_button_kwargs(color: str | None) -> dict:
    if not color:
        return {}
    mapping = {
        "light_blue": "primary",
        "blue": "primary",
        "primary": "primary",
        "green": "success",
        "success": "success",
        "red": "danger",
        "danger": "danger",
    }
    style_val = mapping.get(color.lower().strip())
    return {"style": style_val} if style_val else {}


def make_inline_button(
    text: str,
    color: str | None = "light_blue",
    callback_data: str | None = None,
    url: str | None = None,
    web_app: WebAppInfo | None = None,
) -> InlineKeyboardButton:
    kwargs = {}
    if callback_data is not None:
        kwargs["callback_data"] = callback_data
    if url is not None:
        kwargs["url"] = url
    if web_app is not None:
        kwargs["web_app"] = web_app

    style_kwargs = _build_button_kwargs(color)
    if style_kwargs:
        try:
            return InlineKeyboardButton(text=text, **kwargs, **style_kwargs)
        except TypeError:
            pass
    return InlineKeyboardButton(text=text, **kwargs)


def make_reply_button(text: str, color: str | None = "light_blue") -> KeyboardButton:
    style_kwargs = _build_button_kwargs(color)
    if style_kwargs:
        try:
            return KeyboardButton(text=text, **style_kwargs)
        except TypeError:
            pass
    return KeyboardButton(text=text)


def generate_unique_dot_email(base_email: str, used_variants: list[str] | None = None) -> str:
    clean_email = (base_email or "").strip()
    if "@" not in clean_email:
        return clean_email

    local_part, domain_part = clean_email.split("@", 1)
    raw_letters = local_part.replace(".", "")
    used_set = {str(x).strip().lower() for x in (used_variants or []) if x}

    if len(raw_letters) <= 1:
        return f"{raw_letters}@{domain_part}"

    positions = list(range(1, len(raw_letters)))
    for _ in range(120):
        k = random.randint(1, len(positions))
        chosen_pos = sorted(random.sample(positions, k))
        chars = list(raw_letters)
        for offset, pos in enumerate(chosen_pos):
            chars.insert(pos + offset, ".")
        candidate = f"{''.join(chars)}@{domain_part}"
        if candidate.lower() not in used_set:
            return candidate

    for pos in positions:
        candidate = f"{raw_letters[:pos]}.{raw_letters[pos:]}@{domain_part}"
        if candidate.lower() not in used_set:
            return candidate

    return f"{raw_letters}@{domain_part}"


def _extract_auth_session_id(body: object) -> str | None:
    if not isinstance(body, dict):
        return None
    for key in ("inAuthSessionID", "in_auth_session_id", "sessionId", "session_id"):
        val = body.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    container = body.get("formContainer") or body.get("data")
    if isinstance(container, dict):
        for key in ("inAuthSessionID", "in_auth_session_id", "sessionId", "session_id"):
            val = container.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return None


def _extract_web_session_token(body: object) -> str | None:
    if not isinstance(body, dict):
        return None
    for key in ("webSessionToken", "web_session_token", "token"):
        val = body.get(key)
        if isinstance(val, str) and val.strip():
            return val.strip()
    data = body.get("data")
    if isinstance(data, dict):
        for key in ("webSessionToken", "web_session_token", "token"):
            val = data.get(key)
            if isinstance(val, str) and val.strip():
                return val.strip()
    return None


def _merge_cookie_headers(existing_cookie: str, new_cookie: str) -> str:
    jar: dict[str, str] = {}
    for raw in (existing_cookie, new_cookie):
        if not raw:
            continue
        for part in str(raw).split(";"):
            item = part.strip()
            if "=" in item:
                k, v = item.split("=", 1)
                if k.strip():
                    jar[k.strip()] = v.strip()
    return "; ".join(f"{k}={v}" for k, v in jar.items())


def build_passkey_url(email: str, name: str, base_passkey_url: str | None = None, task_id: str | None = None) -> str:
    if task_id:
        clean_base = os.getenv("MINI_WEB_BASE_URL", "https://example.com").strip().rstrip("/")
        return f"{clean_base}/verify/{quote(task_id)}?task_id={quote(task_id)}&email={quote(email)}&name={quote(name)}&autoclose=1"
    raw_url = (base_passkey_url or PASSKEY_WEB_URL).strip()
    if not raw_url:
        clean_base = os.getenv("MINI_WEB_BASE_URL", "https://example.com").strip().rstrip("/")
        raw_url = f"{clean_base}/passkey.html"
    sep = "&" if "?" in raw_url else "?"
    return f"{raw_url}{sep}email={quote(email)}&name={quote(name)}&autoclose=1"


async def send_passkey_step(update: Update, email: str, name: str) -> None:
    uid = update.effective_user.id if update.effective_user else None
    task_info = create_passkey_handoff_task(
        origin_base=os.getenv("MINI_WEB_BASE_URL", ""),
        user_id=uid,
        email=email,
        name=name,
    )
    webapp_url = task_info["mini_web_url"]
    keyboard = ReplyKeyboardMarkup(
        keyboard=[
            [
                KeyboardButton(
                    text="🔐 Complete Passkey Challenge",
                    web_app=WebAppInfo(url=webapp_url),
                )
            ],
            [make_reply_button("🏠 Back to Menu", color="light_blue")],
        ],
        resize_keyboard=True,
        one_time_keyboard=True,
    )
    if update.effective_message:
        await update.effective_message.reply_text(
            text=(
                "🔐 <b>Passkey Verification Required</b>\n\n"
                f"Email: <b>{email}</b>\n"
                f"Name: <b>{name}</b>\n"
                f"Task ID: <code>{task_info['task_id']}</code>\n\n"
                "Tap the button below to verify your passkey:"
            ),
            parse_mode="HTML",
            reply_markup=keyboard,
        )


def get_user_session(user_id: int) -> dict:
    if user_id not in USER_SESSIONS:
        remote_sess = load_uber_user_session(user_id)
        if isinstance(remote_sess, dict):
            accounts = list(remote_sess.get("active_accounts") or [])
            selected_acc = remote_sess.get("selected_account_id")
            if not selected_acc and accounts:
                selected_acc = accounts[0].get("account_id")
            USER_SESSIONS[user_id] = {
                "verified": bool(remote_sess.get("verified", False)),
                "missing_channels": list(remote_sess.get("missing_channels") or CHANNELS.keys()),
                "last_checked_at": float(remote_sess.get("last_checked_at") or 0.0),
                "saved_email": remote_sess.get("saved_email"),
                "saved_name": remote_sess.get("saved_name"),
                "used_dot_emails": list(remote_sess.get("used_dot_emails") or []),
                "active_accounts": accounts,
                "selected_account_id": selected_acc,
                "mini_web_theme": remote_sess.get("mini_web_theme") or "dark",
                "passkey_data": remote_sess.get("passkey_data"),
                "ride_history": list(remote_sess.get("ride_history") or []),
                "flow_step": None,
                "pending_auth": {},
                "pending_delete_account_id": None,
                "admin_step": None,
                "ride_state": remote_sess.get("ride_state")
                or {
                    "for_me": False,
                    "order_for_someone_else": True,
                    "someone_else": {"phone": "", "first_name": "", "last_name": ""},
                    "set_location_on_map_option": True,
                },
            }
        else:
            USER_SESSIONS[user_id] = {
                "verified": False,
                "missing_channels": list(CHANNELS.keys()),
                "last_checked_at": 0.0,
                "saved_email": None,
                "saved_name": None,
                "used_dot_emails": [],
                "active_accounts": [],
                "selected_account_id": None,
                "mini_web_theme": "dark",
                "passkey_data": None,
                "ride_history": [],
                "flow_step": None,
                "pending_auth": {},
                "pending_delete_account_id": None,
                "admin_step": None,
                "ride_state": {
                    "for_me": False,
                    "order_for_someone_else": True,
                    "someone_else": {"phone": "", "first_name": "", "last_name": ""},
                    "set_location_on_map_option": True,
                },
            }
    return USER_SESSIONS[user_id]


def get_selected_account(user_id: int) -> dict | None:
    sess = get_user_session(user_id)
    accounts = list(sess.get("active_accounts") or [])
    if not accounts:
        return None
    sel_id = sess.get("selected_account_id")
    if sel_id:
        for acc in accounts:
            if str(acc.get("account_id")) == str(sel_id):
                return acc
    return accounts[0]


def switch_active_account(user_id: int, account_id: str) -> dict | None:
    sess = get_user_session(user_id)
    accounts = list(sess.get("active_accounts") or [])
    for acc in accounts:
        if str(acc.get("account_id")) == str(account_id):
            sess["selected_account_id"] = str(account_id)
            persist_uber_user_session(user_id, sess)
            return acc
    return None


def is_private_dm(update: Update) -> bool:
    chat = update.effective_chat
    return bool(chat and chat.type == "private")


def build_channel_verification_keyboard(
    channel_ids: list[str] | None = None,
    base_mini_web_url: str | None = None,
) -> InlineKeyboardMarkup:
    target_ids = channel_ids if channel_ids is not None else list(CHANNELS.keys())
    rows: list[list[InlineKeyboardButton]] = []

    clean_base = (base_mini_web_url or os.getenv("MINI_WEB_BASE_URL", "")).strip().rstrip("/")

    for cid in target_ids:
        ch = CHANNELS.get(cid)
        if not ch:
            continue
        if clean_base:
            sep = "&" if "?" in clean_base else "?"
            ch_web_url = f"{clean_base}{sep}channel_id={cid}"
            rows.append(
                [
                    make_inline_button(
                        text=f"🌐 {ch['name']} (Mini Web)",
                        color="light_blue",
                        web_app=WebAppInfo(url=ch_web_url),
                    )
                ]
            )
        else:
            rows.append(
                [
                    make_inline_button(
                        text=f"🌐 {ch['name']} (Web)",
                        color="light_blue",
                        web_app=WebAppInfo(url=ch["url"]),
                    )
                ]
            )

    rows.append(
        [
            make_inline_button(
                text="✅ Verify Membership",
                color="green",
                callback_data="verify_membership",
            )
        ]
    )
    return InlineKeyboardMarkup(rows)


def build_post_verification_reply_keyboard() -> ReplyKeyboardMarkup:
    btn_create = make_reply_button(
        "✨ Create Account" if FEATURE_UNLOCK_FLAGS.get("create_account") else "🔒 Create Account",
        color="green" if FEATURE_UNLOCK_FLAGS.get("create_account") else "red",
    )
    btn_my_acc = make_reply_button(
        "👤 My Account" if FEATURE_UNLOCK_FLAGS.get("my_account") else "🔒 My Account",
        color="light_blue" if FEATURE_UNLOCK_FLAGS.get("my_account") else "red",
    )
    btn_wallet = make_reply_button(
        "💳 Wallet" if FEATURE_UNLOCK_FLAGS.get("wallet") else "🔒 💳 Wallet",
        color="light_blue" if FEATURE_UNLOCK_FLAGS.get("wallet") else "red",
    )
    btn_support = make_reply_button(
        "🎧 Customer Support",
        color="green",
    )
    btn_mini_web = make_reply_button(
        "🌐 Mini Web" if FEATURE_UNLOCK_FLAGS.get("mini_web") else "🔒 🌐 Mini Web",
        color="light_blue" if FEATURE_UNLOCK_FLAGS.get("mini_web") else "red",
    )

    return ReplyKeyboardMarkup(
        keyboard=[
            [btn_create, btn_my_acc],
            [btn_wallet, btn_support],
            [btn_mini_web],
        ],
        resize_keyboard=True,
        is_persistent=True,
    )


def build_customer_support_inline_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                make_inline_button(
                    text="🎧 Open @gbx_support_bot",
                    color="green",
                    url=SUPPORT_BOT_URL,
                )
            ]
        ]
    )


def build_mini_web_launch_keyboard(base_app_url: str | None = None) -> InlineKeyboardMarkup:
    clean_base = (base_app_url or os.getenv("MINI_WEB_BASE_URL", "https://example.com")).strip().rstrip("/")
    return InlineKeyboardMarkup(
        [
            [
                make_inline_button(
                    text="🌐 Launch GBX Uber Pro Mini Web",
                    color="green",
                    web_app=WebAppInfo(url=f"{clean_base}/gbx-uber-pro"),
                )
            ]
        ]
    )


def build_admin_dashboard_keyboard() -> InlineKeyboardMarkup:
    maint_label = (
        "🛠️ Maintenance Mode: ON (Turn OFF)"
        if MAINTENANCE_MODE
        else "🛠️ Maintenance Mode: OFF (Turn ON)"
    )
    maint_color = "red" if MAINTENANCE_MODE else "green"
    return InlineKeyboardMarkup(
        [
            [make_inline_button(text="📢 Broadcast (All Media)", color="light_blue", callback_data="admin:broadcast")],
            [make_inline_button(text="👥 User List", color="light_blue", callback_data="admin:users")],
            [make_inline_button(text=maint_label, color=maint_color, callback_data="admin:toggle_maint")],
            [make_inline_button(text="📊 Back to Dashboard", color="green", callback_data="admin:dashboard")],
        ]
    )


async def check_user_channel_memberships(
    bot,
    user_id: int,
    channel_ids: list[str] | None = None,
) -> tuple[bool, list[str]]:
    ids_to_check = channel_ids if channel_ids is not None else list(CHANNELS.keys())
    missing: list[str] = []
    active_statuses = {"member", "administrator", "creator"}

    for cid in ids_to_check:
        try:
            chat_id_arg: int | str = int(cid) if re.fullmatch(r"-?\d+", str(cid)) else str(cid)
            member = await bot.get_chat_member(chat_id=chat_id_arg, user_id=user_id)
            status = getattr(member, "status", "")
            is_member_flag = getattr(member, "is_member", None)

            if status in active_statuses:
                continue
            if status == "restricted" and is_member_flag is True:
                continue
            missing.append(cid)
        except TelegramError:
            missing.append(cid)

    sess = get_user_session(user_id)
    sess["last_checked_at"] = time.time()
    sess["missing_channels"] = missing
    sess["verified"] = len(missing) == 0
    persist_uber_user_session(user_id, sess)
    return (len(missing) == 0, missing)


async def send_verification_prompt(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
    missing_ids: list[str] | None = None,
    is_reverify_after_leave: bool = False,
) -> None:
    if not is_private_dm(update):
        return

    user = update.effective_user
    if not user:
        return

    target_ids = missing_ids if missing_ids is not None else list(CHANNELS.keys())
    markup = build_channel_verification_keyboard(channel_ids=target_ids)

    if is_reverify_after_leave:
        text = (
            "⚠️ <b>Membership Verification Required</b>\n\n"
            "One or more required channels are no longer joined. "
            "Please join only the remaining channels below and tap <b>✅ Verify Membership</b> to restore access."
        )
    elif missing_ids is not None and len(missing_ids) < len(CHANNELS):
        text = (
            "⚠️ <b>Remaining Channels Required</b>\n\n"
            "Only the channels you have not joined yet are listed below. "
            "Join them and tap <b>✅ Verify Membership</b> to continue."
        )
    else:
        text = (
            "🔐 <b>Channel Join Verification</b>\n\n"
            "Please join all required channels below using the Mini Web / Web buttons, "
            "then tap <b>✅ Verify Membership</b>."
        )

    if update.callback_query:
        try:
            await update.callback_query.edit_message_text(
                text=text,
                parse_mode="HTML",
                reply_markup=markup,
            )
            return
        except TelegramError:
            pass

    if update.effective_message:
        await update.effective_message.reply_text(
            text=text,
            parse_mode="HTML",
            reply_markup=markup,
        )


async def ensure_verified_or_block(
    update: Update,
    context: ContextTypes.DEFAULT_TYPE,
) -> bool:
    if not is_private_dm(update):
        return False

    user = update.effective_user
    if not user:
        return False

    register_user_in_list(user)

    if MAINTENANCE_MODE and not is_admin_user(user.id):
        if update.callback_query:
            try:
                await update.callback_query.answer("🛠️ Bot is under maintenance.", show_alert=True)
            except TelegramError:
                pass
        if update.effective_message:
            await update.effective_message.reply_text(
                text=(
                    "🛠️ <b>Scheduled Maintenance in Progress</b>\n\n"
                    "Our system is currently undergoing temporary maintenance to ensure reliability. "
                    "Please try again shortly."
                ),
                parse_mode="HTML",
            )
        return False

    sess = get_user_session(user.id)
    was_verified = bool(sess.get("verified"))
    all_ok, missing = await check_user_channel_memberships(context.bot, user.id)

    if not all_ok:
        await send_verification_prompt(
            update=update,
            context=context,
            missing_ids=missing,
            is_reverify_after_leave=was_verified,
        )
        return False

    return True


async def start_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private_dm(update):
        return

    user = update.effective_user
    if not user:
        return

    register_user_in_list(user)

    if MAINTENANCE_MODE and not is_admin_user(user.id):
        if update.effective_message:
            await update.effective_message.reply_text(
                text=(
                    "🛠️ <b>Scheduled Maintenance in Progress</b>\n\n"
                    "Our system is currently undergoing temporary maintenance to ensure reliability. "
                    "Please try again shortly."
                ),
                parse_mode="HTML",
            )
        return

    all_ok, missing = await check_user_channel_memberships(context.bot, user.id)
    if not all_ok:
        await send_verification_prompt(update=update, context=context, missing_ids=missing)
        return

    if update.effective_message:
        await update.effective_message.reply_text(
            text=(
                "🚀 <b>Membership Verified</b>\n\n"
                "Your access is active. Use the menu options below to proceed."
            ),
            parse_mode="HTML",
            reply_markup=build_post_verification_reply_keyboard(),
        )


async def admin_command(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private_dm(update):
        return

    user = update.effective_user
    msg = update.effective_message
    if not user or not msg:
        return

    register_user_in_list(user)

    if not is_admin_user(user.id):
        await msg.reply_text(
            text="⛔ <b>Access Denied</b>\n\nThis command is restricted to authorized administrators.",
            parse_mode="HTML",
        )
        return

    sess = get_user_session(user.id)
    sess["admin_step"] = None
    await msg.reply_text(
        text=(
            "🛡️ <b>Admin Control Dashboard</b>\n\n"
            f"👥 Total Registered Users: <b>{len(KNOWN_USER_IDS)}</b>\n"
            f"🛠️ Maintenance Mode: <b>{'ON' if MAINTENANCE_MODE else 'OFF'}</b>"
        ),
        parse_mode="HTML",
        reply_markup=build_admin_dashboard_keyboard(),
    )


async def verify_membership_callback(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private_dm(update):
        return

    query = update.callback_query
    user = update.effective_user
    if not query or not user:
        return

    register_user_in_list(user)

    if MAINTENANCE_MODE and not is_admin_user(user.id):
        await query.answer("🛠️ Bot is under maintenance.", show_alert=True)
        return

    all_ok, missing = await check_user_channel_memberships(context.bot, user.id)

    if not all_ok:
        await query.answer("⚠️ Some required channels are still not joined.", show_alert=True)
        await send_verification_prompt(
            update=update,
            context=context,
            missing_ids=missing,
            is_reverify_after_leave=False,
        )
        return

    await query.answer("✅ Membership Verified!", show_alert=False)
    try:
        await query.edit_message_text(
            text="✅ <b>Membership Verified</b>\n\nAll required channels have been confirmed.",
            parse_mode="HTML",
        )
    except TelegramError:
        pass

    if update.effective_message:
        await update.effective_message.reply_text(
            text=(
                "🔓 <b>Access Unlocked</b>\n\n"
                "Select an option from the menu keyboard below."
            ),
            parse_mode="HTML",
            reply_markup=build_post_verification_reply_keyboard(),
        )


async def handle_create_account_entry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user:
        return

    sess = get_user_session(user.id)
    saved_email = sess.get("saved_email")
    saved_name = sess.get("saved_name")

    if saved_email:
        kb = InlineKeyboardMarkup(
            [
                [make_inline_button(text="✅ Continue with Saved Email", color="green", callback_data="ca:use_saved_email")],
                [make_inline_button(text="✏️ Change Email", color="light_blue", callback_data="ca:change_email")],
            ]
        )
        name_line = (
            f"👤 Saved Name: <b>{saved_name.get('first_name', '')} {saved_name.get('last_name', '')}</b>\n"
            if isinstance(saved_name, dict) and saved_name.get("first_name")
            else ""
        )
        await msg.reply_text(
            text=(
                "✨ <b>Create Account</b>\n\n"
                f"✉️ Saved Primary Email: <b>{saved_email}</b>\n"
                f"{name_line}\n"
                "Your email is permanently saved unless you choose to update it. "
                "Would you like to continue with this email or change it?"
            ),
            parse_mode="HTML",
            reply_markup=kb,
        )
        return

    sess["flow_step"] = "awaiting_email"
    persist_uber_user_session(user.id, sess)
    await msg.reply_text(
        text=(
            "✨ <b>Create Account</b>\n\n"
            "✉️ Please enter your <b>personal or secondary personal email address</b>.\n\n"
            "<i>Note: This email will be permanently saved for your profile. "
            "You can change it later when starting Create Account again.</i>"
        ),
        parse_mode="HTML",
    )


async def _start_dot_otp_step(
    user_id: int,
    base_email: str,
    reply_target,
) -> None:
    sess = get_user_session(user_id)
    used_dots = list(sess.get("used_dot_emails") or [])
    dot_email = generate_unique_dot_email(base_email, used_variants=used_dots)
    used_dots.append(dot_email)

    arkose_token = os.getenv("UBER_ARKOSE_TOKEN", "").strip()
    state_token = os.getenv("UBER_STATE_TOKEN", "").strip()

    email_res = submit_email_form(
        email=dot_email,
        arkose_token=arkose_token,
        state_token=state_token,
    )

    real_auth_sid = _extract_auth_session_id(email_res.get("body"))
    captured_cookies = str(email_res.get("cookies") or "")
    sess["saved_email"] = base_email
    sess["used_dot_emails"] = used_dots
    sess["flow_step"] = "awaiting_otp"
    sess["pending_auth"] = {
        "base_email": base_email,
        "dot_email": dot_email,
        "in_auth_session_id": real_auth_sid or "",
        "cookie_header": captured_cookies,
        "email_response": email_res.get("body"),
        "email_status_code": email_res.get("status_code"),
    }
    persist_uber_user_session(user_id, sess)

    await reply_target.reply_text(
        text=(
            "📩 <b>Email Saved &amp; OTP Request Sent</b>\n\n"
            f"✉️ Original Email: <b>{base_email}</b>\n"
            f"🔹 OTP Target Address (Dot Variant): <b>{dot_email}</b>\n\n"
            "Please note: The OTP request was sent for the dot-variant address shown above, "
            "while delivery arrives in your main email inbox.\n\n"
            "🔢 Please enter the <b>4-digit OTP code</b> you received."
        ),
        parse_mode="HTML",
    )


async def _prompt_name_step(user_id: int, reply_target) -> None:
    sess = get_user_session(user_id)
    saved_name = sess.get("saved_name")
    if isinstance(saved_name, dict) and saved_name.get("first_name") and saved_name.get("last_name"):
        kb = InlineKeyboardMarkup(
            [
                [
                    make_inline_button(
                        text=f"✅ Use Saved Name ({saved_name['first_name']} {saved_name['last_name']})",
                        color="green",
                        callback_data="ca:use_saved_name",
                    )
                ],
                [make_inline_button(text="✏️ Change Name", color="light_blue", callback_data="ca:change_name")],
            ]
        )
        await reply_target.reply_text(
            text=(
                "👤 <b>Account Name Configuration</b>\n\n"
                f"Saved Name: <b>{saved_name['first_name']} {saved_name['last_name']}</b>\n\n"
                "Your saved name is reused for future account creations unless changed. "
                "Select an option below to continue."
            ),
            parse_mode="HTML",
            reply_markup=kb,
        )
        return

    sess["flow_step"] = "awaiting_first_name"
    persist_uber_user_session(user_id, sess)
    await reply_target.reply_text(
        text=(
            "👤 <b>Account Name Setup</b>\n\n"
            "Please enter your <b>First Name</b> (saved for future creations unless changed)."
        ),
        parse_mode="HTML",
    )


async def _finalize_account_and_extract_auth(
    user_id: int,
    first_name: str,
    last_name: str,
    reply_target,
    update: Update | None = None,
) -> None:
    sess = get_user_session(user_id)
    pending = dict(sess.get("pending_auth") or {})
    in_auth_sid = str(pending.get("in_auth_session_id") or "").strip()

    analytics_sid = str(pending.get("analytics_session_id") or "")
    marketing_id = str(pending.get("marketing_id") or "")
    disclosure_uuid = str(pending.get("disclosure_version_uuid") or "")
    web_session_token = str(pending.get("web_session_token") or "")
    cookie_str = str(pending.get("cookie_header") or "").strip()

    name_res = submit_full_name(
        in_auth_session_id=in_auth_sid,
        first_name=first_name.strip(),
        last_name=last_name.strip(),
        analytics_session_id=analytics_sid,
        marketing_id=marketing_id,
        cookie_header=cookie_str,
    )
    cookie_str = _merge_cookie_headers(cookie_str, str(name_res.get("cookies") or ""))

    legal_res = submit_legal_confirmation(
        in_auth_session_id=in_auth_sid,
        disclosure_version_uuid=disclosure_uuid,
        analytics_session_id=analytics_sid,
        marketing_id=marketing_id,
        cookie_header=cookie_str,
    )
    cookie_str = _merge_cookie_headers(cookie_str, str(legal_res.get("cookies") or ""))

    real_web_token = _extract_web_session_token(legal_res.get("body")) or web_session_token
    web_sess_res = verify_web_session(
        in_auth_session_id=in_auth_sid,
        web_session_token=real_web_token,
        analytics_session_id=analytics_sid,
        marketing_id=marketing_id,
        cookie_header=cookie_str,
    )
    cookie_str = _merge_cookie_headers(cookie_str, str(web_sess_res.get("cookies") or ""))

    name_ok = int(name_res.get("status_code") or 0) in range(200, 300) and not name_res.get("error")
    legal_ok = int(legal_res.get("status_code") or 0) in range(200, 300) and not legal_res.get("error")
    web_ok = int(web_sess_res.get("status_code") or 0) in range(200, 300) and not web_sess_res.get("error")
    final_web_token = _extract_web_session_token(web_sess_res.get("body")) or real_web_token

    wallet_info = get_wallet_home(cookie_header=cookie_str) if cookie_str else {}
    wallet_bal = wallet_info.get("balance")
    wallet_ok = bool(
        cookie_str
        and int(wallet_info.get("status_code") or 0) in range(200, 300)
        and not wallet_info.get("error")
        and (wallet_bal is not None or wallet_info.get("account_id"))
    )

    sess["saved_name"] = {"first_name": first_name.strip(), "last_name": last_name.strip()}
    base_email_val = str(pending.get("base_email") or sess.get("saved_email") or "")

    if not (name_ok and legal_ok and web_ok and final_web_token and cookie_str and wallet_ok):
        sess["flow_step"] = None
        sess["pending_auth"] = {}
        persist_uber_user_session(user_id, sess)
        await reply_target.reply_text(
            text=(
                "❌ <b>Account Not Activated</b>\n\n"
                "Account creation or wallet balance verification did not complete successfully, "
                "so no active account or auth session was saved.\n\n"
                f"• Name Step: <code>{name_res.get('status_code')}</code>\n"
                f"• Legal Step: <code>{legal_res.get('status_code')}</code>\n"
                f"• Web Session: <code>{web_sess_res.get('status_code')}</code>\n"
                f"• Session Cookie: <code>{'Present' if cookie_str else 'Missing'}</code>\n"
                f"• Wallet Check: <code>{'Verified' if wallet_ok else 'Failed'}</code>"
            ),
            parse_mode="HTML",
            reply_markup=build_post_verification_reply_keyboard(),
        )
        if update is not None:
            await send_passkey_step(update, base_email_val, f"{first_name.strip()} {last_name.strip()}")
        return

    acc_id = f"acc_{uuid.uuid4().hex[:10]}"
    extracted_auth = {
        "account_id": acc_id,
        "account_name": f"{first_name.strip()} {last_name.strip()} ({base_email_val})",
        "email": base_email_val,
        "dot_email": pending.get("dot_email"),
        "first_name": first_name.strip(),
        "last_name": last_name.strip(),
        "in_auth_session_id": in_auth_sid,
        "web_session_token": final_web_token,
        "cookie_header": cookie_str,
        "wallet_balance": wallet_bal,
        "passkey": pending.get("passkey") or sess.get("passkey_data"),
        "created_at": datetime.datetime.utcnow().isoformat() + "Z",
        "step_status": {
            "otp": pending.get("otp_status_code"),
            "name": name_res.get("status_code"),
            "legal": legal_res.get("status_code"),
            "web_session": web_sess_res.get("status_code"),
        },
    }

    active_accounts = list(sess.get("active_accounts") or [])
    active_accounts.append(extracted_auth)
    sess["active_accounts"] = active_accounts
    sess["selected_account_id"] = acc_id
    sess["flow_step"] = "completed_paused"
    sess["pending_auth"] = {}
    persist_uber_user_session(user_id, sess)
    persist_uber_record("auth_sessions", acc_id, extracted_auth)

    auth_json_str = json.dumps(extracted_auth, indent=2)
    await reply_target.reply_text(
        text=(
            "🔐 <b>Account Verified &amp; Auth Session Saved</b>\n\n"
            f"🆔 Account / Session ID: <code>{acc_id}</code>\n"
            f"👤 Name: <b>{first_name.strip()} {last_name.strip()}</b>\n"
            f"💳 Wallet Balance: <b>{wallet_bal}</b>\n\n"
            f"<pre>{auth_json_str}</pre>\n\n"
            "Manage sessions under <b>👤 My Account</b>."
        ),
        parse_mode="HTML",
        reply_markup=build_post_verification_reply_keyboard(),
    )
    if update is not None:
        await send_passkey_step(update, base_email_val, f"{first_name.strip()} {last_name.strip()}")


async def handle_passkey_webapp_data(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private_dm(update):
        return
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user or not msg.web_app_data:
        return

    register_user_in_list(user)
    raw_data = msg.web_app_data.data
    try:
        payload = json.loads(raw_data)
    except json.JSONDecodeError:
        await msg.reply_text(
            text="⚠️ Invalid data received from Passkey Mini Web.",
            reply_markup=build_post_verification_reply_keyboard(),
        )
        return

    action = payload.get("action")
    if action in ("passkey_registered", "passkey_verified"):
        cred_id = str(payload.get("id") or payload.get("credential_id") or "")
        task_id = str(payload.get("task_id") or "").strip()
        if task_id:
            complete_passkey_handoff_task({**payload, "verified": True})

        sess = get_user_session(user.id)
        sess["passkey_data"] = payload
        accounts = list(sess.get("active_accounts") or [])
        sel_id = sess.get("selected_account_id")
        for acc in accounts:
            if str(acc.get("account_id")) == str(sel_id):
                acc["passkey"] = payload
                if cred_id:
                    persist_uber_record("auth_sessions", str(acc["account_id"]), acc)
                break
        sess["active_accounts"] = accounts
        persist_uber_user_session(user.id, sess)
        persist_uber_record("passkeys", str(user.id), payload)

        await msg.reply_text(
            text=(
                f"✅ <b>Passkey Completed ({action})</b>\n\n"
                f"🔑 Credential ID: <code>{cred_id}</code>\n"
                "💾 Saved to Firebase (<code>uber/passkeys</code>)."
            ),
            parse_mode="HTML",
            reply_markup=build_post_verification_reply_keyboard(),
        )
    else:
        await msg.reply_text(
            text="⚠️ Passkey status is incomplete. Please try again.",
            reply_markup=build_post_verification_reply_keyboard(),
        )


async def handle_my_account_entry(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    msg = update.effective_message
    user = update.effective_user
    if not msg or not user:
        return

    sess = get_user_session(user.id)
    accounts = list(sess.get("active_accounts") or [])

    if not accounts:
        await msg.reply_text(
            text=(
                "👤 <b>My Account</b>\n\n"
                "No active sessions found yet. Complete account creation first to view active sessions here."
            ),
            parse_mode="HTML",
            reply_markup=build_post_verification_reply_keyboard(),
        )
        return

    clean_base = os.getenv("MINI_WEB_BASE_URL", "https://example.com").strip().rstrip("/")
    rows: list[list[InlineKeyboardButton]] = []

    for idx, acc in enumerate(accounts):
        acc_id = str(acc.get("account_id") or f"acc_{idx}")
        label = str(acc.get("email") or acc_id)
        rows.append(
            [
                make_inline_button(
                    text=f"🌐 ID: {label[:22]}",
                    color="light_blue",
                    web_app=WebAppInfo(url=f"{clean_base}/gbx-uber-pro?account_id={acc_id}"),
                ),
                make_inline_button(
                    text="🔑 Export Auth",
                    color="green",
                    callback_data=f"myacc:export:{idx}",
                ),
                make_inline_button(
                    text="🗑️ Delete",
                    color="red",
                    callback_data=f"myacc:del_ask:{idx}",
                ),
            ]
        )

    await msg.reply_text(
        text=(
            "👤 <b>My Account — Active Sessions</b>\n\n"
            "Each active session provides three controls:\n"
            "1. <b>🌐 ID (Mini Web)</b> — Opens that account's dedicated Mini Web view.\n"
            "2. <b>🔑 Export Auth</b> — Retrieves that account's stored auth session.\n"
            "3. <b>🗑️ Delete</b> — Deletes the session after confirmation."
        ),
        parse_mode="HTML",
        reply_markup=InlineKeyboardMarkup(rows),
    )


async def handle_callback_router(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private_dm(update):
        return

    query = update.callback_query
    user = update.effective_user
    if not query or not user or not query.data:
        return

    register_user_in_list(user)
    data = query.data.strip()

    if data == "verify_membership":
        await verify_membership_callback(update, context)
        return

    if data.startswith("admin:"):
        if not is_admin_user(user.id):
            await query.answer("⛔ Access Denied: Admin only.", show_alert=True)
            return

        sess = get_user_session(user.id)
        action = data.split(":", 1)[1]

        if action == "dashboard":
            sess["admin_step"] = None
            await query.answer()
            await query.edit_message_text(
                text=(
                    "🛡️ <b>Admin Control Dashboard</b>\n\n"
                    f"👥 Total Registered Users: <b>{len(KNOWN_USER_IDS)}</b>\n"
                    f"🛠️ Maintenance Mode: <b>{'ON' if MAINTENANCE_MODE else 'OFF'}</b>"
                ),
                parse_mode="HTML",
                reply_markup=build_admin_dashboard_keyboard(),
            )
            return

        if action == "broadcast":
            sess["admin_step"] = "awaiting_broadcast"
            await query.answer()
            await query.edit_message_text(
                text=(
                    "📢 <b>Admin Broadcast</b>\n\n"
                    "Send any message now — text, photo, video, sticker, document, audio, or voice — "
                    "to broadcast it to all registered users."
                ),
                parse_mode="HTML",
                reply_markup=build_admin_dashboard_keyboard(),
            )
            return

        if action == "users":
            await query.answer()
            sorted_ids = sorted(KNOWN_USER_IDS)
            preview = ", ".join(str(uid) for uid in sorted_ids[:50]) or "None"
            extra = f"\n...and {len(sorted_ids) - 50} more." if len(sorted_ids) > 50 else ""
            await query.edit_message_text(
                text=(
                    "👥 <b>Registered User List</b>\n\n"
                    f"Total Users: <b>{len(sorted_ids)}</b>\n"
                    f"User IDs: <code>{preview}</code>{extra}"
                ),
                parse_mode="HTML",
                reply_markup=build_admin_dashboard_keyboard(),
            )
            return

        if action == "toggle_maint":
            new_state = set_maintenance_mode_state(not MAINTENANCE_MODE, admin_id=user.id)
            await query.answer(f"🛠️ Maintenance Mode: {'ON' if new_state else 'OFF'}", show_alert=True)
            await query.edit_message_text(
                text=(
                    "🛡️ <b>Admin Control Dashboard</b>\n\n"
                    f"👥 Total Registered Users: <b>{len(KNOWN_USER_IDS)}</b>\n"
                    f"🛠️ Maintenance Mode: <b>{'ON' if new_state else 'OFF'}</b>"
                ),
                parse_mode="HTML",
                reply_markup=build_admin_dashboard_keyboard(),
            )
            return

    if MAINTENANCE_MODE and not is_admin_user(user.id):
        await query.answer("🛠️ Bot is under maintenance.", show_alert=True)
        return

    allowed = await ensure_verified_or_block(update, context)
    if not allowed:
        return

    sess = get_user_session(user.id)

    if data == "ca:use_saved_email":
        await query.answer()
        base_email = sess.get("saved_email")
        if base_email and update.effective_message:
            await _start_dot_otp_step(user.id, str(base_email), update.effective_message)
        return

    if data == "ca:change_email":
        await query.answer()
        sess["flow_step"] = "awaiting_email"
        persist_uber_user_session(user.id, sess)
        if update.effective_message:
            await update.effective_message.reply_text(
                text=(
                    "✏️ <b>Update Saved Email</b>\n\n"
                    "Please send your new personal or secondary personal email address."
                ),
                parse_mode="HTML",
            )
        return

    if data == "ca:use_saved_name":
        await query.answer()
        saved_name = sess.get("saved_name") or {}
        if saved_name.get("first_name") and saved_name.get("last_name") and update.effective_message:
            await _finalize_account_and_extract_auth(
                user.id,
                str(saved_name["first_name"]),
                str(saved_name["last_name"]),
                update.effective_message,
                update=update,
            )
        return

    if data == "ca:change_name":
        await query.answer()
        sess["flow_step"] = "awaiting_first_name"
        persist_uber_user_session(user.id, sess)
        if update.effective_message:
            await update.effective_message.reply_text(
                text="✏️ <b>Update Account Name</b>\n\nPlease enter your new <b>First Name</b>.",
                parse_mode="HTML",
            )
        return

    if data.startswith("myacc:export:"):
        await query.answer()
        try:
            idx = int(data.split(":")[2])
        except ValueError:
            return
        accounts = list(sess.get("active_accounts") or [])
        if 0 <= idx < len(accounts) and update.effective_message:
            acc = accounts[idx]
            await update.effective_message.reply_text(
                text=(
                    "🔑 <b>Exported Auth Session</b>\n\n"
                    f"<pre>{json.dumps(acc, indent=2)}</pre>"
                ),
                parse_mode="HTML",
            )
        return

    if data.startswith("myacc:del_ask:"):
        await query.answer()
        try:
            idx = int(data.split(":")[2])
        except ValueError:
            return
        accounts = list(sess.get("active_accounts") or [])
        if 0 <= idx < len(accounts) and update.effective_message:
            acc = accounts[idx]
            acc_id = str(acc.get("account_id") or f"acc_{idx}")
            sess["pending_delete_account_id"] = acc_id
            confirm_kb = InlineKeyboardMarkup(
                [
                    [
                        make_inline_button(
                            text="🗑️ Confirm Delete",
                            color="red",
                            callback_data=f"myacc:del_yes:{idx}",
                        ),
                        make_inline_button(
                            text="↩️ Cancel",
                            color="green",
                            callback_data="myacc:del_no",
                        ),
                    ]
                ]
            )
            await update.effective_message.reply_text(
                text=(
                    "⚠️ <b>Confirm Session Deletion</b>\n\n"
                    f"Are you sure you want to permanently delete session <code>{acc_id}</code>?"
                ),
                parse_mode="HTML",
                reply_markup=confirm_kb,
            )
        return

    if data == "myacc:del_no":
        await query.answer("↩️ Deletion cancelled.")
        sess["pending_delete_account_id"] = None
        if update.effective_message:
            await update.effective_message.reply_text(
                text="✅ Session deletion cancelled. Your session remains active.",
                reply_markup=build_post_verification_reply_keyboard(),
            )
        return

    if data.startswith("myacc:del_yes:"):
        try:
            idx = int(data.split(":")[2])
        except ValueError:
            return
        accounts = list(sess.get("active_accounts") or [])
        if 0 <= idx < len(accounts):
            removed = accounts.pop(idx)
            removed_id = str(removed.get("account_id") or "")
            sess["active_accounts"] = accounts
            sess["pending_delete_account_id"] = None
            if str(sess.get("selected_account_id")) == removed_id:
                sess["selected_account_id"] = accounts[0]["account_id"] if accounts else None
            persist_uber_user_session(user.id, sess)
            if removed_id:
                uber_db_delete(f"auth_sessions/{removed_id}")
            await query.answer("🗑️ Session deleted.", show_alert=True)
            if update.effective_message:
                await update.effective_message.reply_text(
                    text=f"🗑️ <b>Session Deleted</b>\n\nSession <code>{removed_id}</code> has been removed.",
                    parse_mode="HTML",
                    reply_markup=build_post_verification_reply_keyboard(),
                )


async def handle_private_messages(update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
    if not is_private_dm(update):
        return

    msg = update.effective_message
    user = update.effective_user
    if not msg or not user:
        return

    register_user_in_list(user)

    if msg.web_app_data:
        await handle_passkey_webapp_data(update, context)
        return

    sess = get_user_session(user.id)
    if is_admin_user(user.id) and sess.get("admin_step") == "awaiting_broadcast":
        sess["admin_step"] = None
        sent_count = 0
        failed_count = 0
        recipients = [uid for uid in KNOWN_USER_IDS if uid != user.id]

        for target_uid in recipients:
            try:
                await context.bot.copy_message(
                    chat_id=target_uid,
                    from_chat_id=msg.chat_id,
                    message_id=msg.message_id,
                )
                sent_count += 1
            except TelegramError:
                failed_count += 1

        await msg.reply_text(
            text=(
                "📢 <b>Broadcast Completed</b>\n\n"
                f"✅ Delivered: <b>{sent_count}</b>\n"
                f"❌ Failed: <b>{failed_count}</b>"
            ),
            parse_mode="HTML",
            reply_markup=build_admin_dashboard_keyboard(),
        )
        return

    if MAINTENANCE_MODE and not is_admin_user(user.id):
        await msg.reply_text(
            text=(
                "🛠️ <b>Scheduled Maintenance in Progress</b>\n\n"
                "Our system is currently undergoing temporary maintenance to ensure reliability. "
                "Please try again shortly."
            ),
            parse_mode="HTML",
        )
        return

    allowed = await ensure_verified_or_block(update, context)
    if not allowed:
        return

    if not msg.text:
        return

    raw_text = msg.text.strip()
    flow_step = sess.get("flow_step")

    if flow_step == "awaiting_email":
        if "@" not in raw_text or "." not in raw_text.split("@")[-1]:
            await msg.reply_text(
                text="⚠️ Please enter a valid personal or secondary personal email address.",
                parse_mode="HTML",
            )
            return
        await _start_dot_otp_step(user.id, raw_text.lower(), msg)
        return

    if flow_step == "awaiting_otp":
        otp_digits = re.sub(r"\D", "", raw_text)
        if len(otp_digits) != 4:
            await msg.reply_text(
                text="⚠️ Please enter a valid <b>4-digit OTP code</b>.",
                parse_mode="HTML",
            )
            return

        pending = dict(sess.get("pending_auth") or {})
        in_auth_sid = str(pending.get("in_auth_session_id") or "").strip()
        existing_cookies = str(pending.get("cookie_header") or "").strip()
        otp_res = verify_email_otp(
            in_auth_session_id=in_auth_sid,
            email_otp_code=otp_digits,
            analytics_session_id=str(pending.get("analytics_session_id") or ""),
            marketing_id=str(pending.get("marketing_id") or ""),
            cookie_header=existing_cookies,
        )
        pending["cookie_header"] = _merge_cookie_headers(existing_cookies, str(otp_res.get("cookies") or ""))
        pending["otp_code"] = otp_digits
        pending["otp_status_code"] = otp_res.get("status_code")
        next_sid = _extract_auth_session_id(otp_res.get("body"))
        if next_sid:
            pending["in_auth_session_id"] = next_sid
        sess["pending_auth"] = pending
        persist_uber_user_session(user.id, sess)
        await _prompt_name_step(user.id, msg)
        return

    if flow_step == "awaiting_first_name":
        pending = dict(sess.get("pending_auth") or {})
        pending["first_name"] = raw_text
        sess["pending_auth"] = pending
        sess["flow_step"] = "awaiting_last_name"
        persist_uber_user_session(user.id, sess)
        await msg.reply_text(
            text="👤 Please enter your <b>Last Name</b>.",
            parse_mode="HTML",
        )
        return

    if flow_step == "awaiting_last_name":
        pending = dict(sess.get("pending_auth") or {})
        first_name = str(pending.get("first_name") or "").strip()
        last_name = raw_text.strip()
        await _finalize_account_and_extract_auth(user.id, first_name, last_name, msg, update=update)
        return

    normalized = re.sub(r"[🔒✨👤💳🎧🌐🏠\s]+", " ", raw_text.replace("[Locked]", "")).strip().lower()

    if normalized == "back to menu":
        sess["flow_step"] = None
        persist_uber_user_session(user.id, sess)
        await msg.reply_text(
            text="🏠 <b>Main Menu</b>",
            parse_mode="HTML",
            reply_markup=build_post_verification_reply_keyboard(),
        )
        return

    if normalized == "create account":
        if not FEATURE_UNLOCK_FLAGS.get("create_account", False):
            await msg.reply_text(
                text="🔒 ✨ <b>Create Account</b> is currently locked.",
                parse_mode="HTML",
                reply_markup=build_post_verification_reply_keyboard(),
            )
            return
        await handle_create_account_entry(update, context)
        return

    if normalized == "my account":
        if not FEATURE_UNLOCK_FLAGS.get("my_account", False):
            await msg.reply_text(
                text="🔒 👤 <b>My Account</b> is currently locked.",
                parse_mode="HTML",
                reply_markup=build_post_verification_reply_keyboard(),
            )
            return
        await handle_my_account_entry(update, context)
        return

    if normalized == "mini web":
        if not FEATURE_UNLOCK_FLAGS.get("mini_web", False):
            await msg.reply_text(
                text="🔒 🌐 <b>Mini Web</b> is currently locked.",
                parse_mode="HTML",
                reply_markup=build_post_verification_reply_keyboard(),
            )
            return
        await msg.reply_text(
            text=(
                "🌐 <b>GBX Uber Pro — Mini Web</b>\n\n"
                "Open your connected Mini Web workspace below. "
                "Your Telegram profile, active accounts, and ride state are synced in real time."
            ),
            parse_mode="HTML",
            reply_markup=build_mini_web_launch_keyboard(),
        )
        return

    if normalized == "customer support":
        if not FEATURE_UNLOCK_FLAGS.get("customer_support", True):
            await msg.reply_text(
                text="🔒 🎧 <b>Customer Support</b> is currently locked.",
                parse_mode="HTML",
                reply_markup=build_post_verification_reply_keyboard(),
            )
            return

        await msg.reply_text(
            text=(
                "🎧 <b>Customer Support</b>\n\n"
                f"For assistance, reach our support team directly:\n"
                f"<a href=\"{SUPPORT_BOT_URL}\">@{SUPPORT_BOT_USERNAME}</a>"
            ),
            parse_mode="HTML",
            disable_web_page_preview=True,
            reply_markup=build_customer_support_inline_keyboard(),
        )
        return

    if normalized == "wallet":
        if not FEATURE_UNLOCK_FLAGS.get("wallet", False):
            await msg.reply_text(
                text=(
                    "🔒 💳 <b>Wallet</b> is currently <b>Locked</b>.\n"
                    "It will be enabled in a subsequent rollout stage."
                ),
                parse_mode="HTML",
                reply_markup=build_post_verification_reply_keyboard(),
            )
            return

    await msg.reply_text(
        text="📋 Please select an option from the menu keyboard or send /start.",
        reply_markup=build_post_verification_reply_keyboard(),
    )


async def _post_init_bot_commands(app: Application) -> None:
    _sync_maintenance_and_users_from_db()
    default_cmds = [
        BotCommand("start", "🚀 Start & verify channel membership"),
        BotCommand("admin", "🛡️ Admin control panel"),
    ]
    try:
        await app.bot.set_my_commands(default_cmds, scope=BotCommandScopeDefault())
        for admin_id in ADMIN_USER_IDS:
            await app.bot.set_my_commands(default_cmds, scope=BotCommandScopeChat(chat_id=admin_id))
    except TelegramError:
        pass


def create_telegram_bot_application(bot_token: str) -> Application:
    app = Application.builder().token(bot_token).post_init(_post_init_bot_commands).build()
    app.add_handler(CommandHandler("start", start_command, filters=filters.ChatType.PRIVATE))
    app.add_handler(CommandHandler("admin", admin_command, filters=filters.ChatType.PRIVATE))
    app.add_handler(CallbackQueryHandler(handle_callback_router))
    app.add_handler(
        MessageHandler(
            filters.ChatType.PRIVATE & ~filters.COMMAND,
            handle_private_messages,
        )
    )
    return app


# =====================================================================
# 2. UBER GRAPHQL QUERIES, PLAYWRIGHT SESSION & WALLET/AUTH/RIDE FLOWS
# =====================================================================

PUDO_LOCATION_SEARCH_QUERY = """query PudoLocationSearch($isUserTriggeredFallback: Boolean, $latitude: Float!, $longitude: Float!, $query: String!, $type: EnumRVWebCommonPickupOrDropoff!) {
  pudoLocationSearch(
    isUserTriggeredFallback: $isUserTriggeredFallback
    latitude: $latitude
    longitude: $longitude
    query: $query
    type: $type
  ) {
    ...PudoLocationSearchFragment
    __typename
  }
}

fragment PudoLocationSearchFragment on RVWebCommonPudoLocation {
  savedPlacesMeta {
    label
    tag
    __typename
  }
  ...PudoFragmentBase
  __typename
}

fragment PudoFragmentBase on RVWebCommonPudoLocation {
  addressLine1
  addressLine2
  categories
  confidence
  id
  source
  provider
  tag
  type
  __typename
}
"""

GET_STATUS_QUERY = """query GetStatus($latitude: Float!, $longitude: Float!, $share: InputShare, $targetProductType: EnumRVWebCommonTargetProductType) {
  status(
    latitude: $latitude
    longitude: $longitude
    share: $share
    targetProductType: $targetProductType
  ) {
    ...StatusFragment
    __typename
  }
}

fragment StatusFragment on RVWebCommonStatus {
  city {
    countryIso2
    currencyCode
    id
    name
    timezone
    __typename
  }
  clientStatus
  coordinate {
    latitude
    longitude
    __typename
  }
  lastRequest {
    jobUUID
    message
    note
    type
    __typename
  }
  nearbyVehicles {
    ...NearbyVehicleFragment
    __typename
  }
  pollingIntervalMs
  productsUnavailableMessage
  trip {
    ...TripFragment
    __typename
  }
  trips {
    ...TripFragment
    __typename
  }
  __typename
}

fragment NearbyVehicleFragment on RVWebCommonVehicle {
  bearing
  coordinate {
    latitude
    longitude
    __typename
  }
  etaInMin
  etaStringShort
  id
  mapImageUrl
  __typename
}

fragment TripFragment on RVWebCommonTrip {
  accessibleWaypointNumber
  banner {
    bannerType
    subtitle
    title
    __typename
  }
  canEditPickup
  cancelable
  capacity
  chat {
    participantServiceType
    threadUUID
    __typename
  }
  clientUUID
  clientStatus
  conciergeGuest {
    firstName
    operatorUUID
    sourceType
    uuid
    __typename
  }
  driver {
    name
    pictureUrl
    rating
    status
    uuid
    voice
    regulatoryLicenseDisplayString
    __typename
  }
  eta
  etaStringShort
  etaToDestination
  fareString
  features {
    enableAcceleratedSignup
    enableCancellation
    enableCurrentLocation
    enableDestinationChange
    enableDriverCall
    enableDriverChat
    enableDriverRecording
    enableGuestSignupUpsell
    enableMapUserLocation
    enablePrivacyNotice
    enableSafetyFeatures
    enableShare
    rapu {
      waypointUuid
      rapuTripType
      riderSign {
        title
        subtitle
        __typename
      }
      __typename
    }
    tripLinking {
      status
      actions
      consent {
        consentType
        metadata {
          disclosureVersionUUID
          expirationTime
          __typename
        }
        cardDisplay {
          enabled
          __typename
        }
        termsScreenDisplay {
          actions
          allowReturn
          __typename
        }
        __typename
      }
      signupURL
      __typename
    }
    scheduled {
      variant
      showUpcomingUpsellBanner
      __typename
    }
    __typename
  }
  fixedMarkers {
    coordinate {
      latitude
      longitude
      __typename
    }
    iconImage {
      heightPx
      url
      widthPx
      __typename
    }
    mapImage {
      heightPx
      url
      widthPx
      __typename
    }
    subtitle
    title
    __typename
  }
  isConnect
  isHCV
  isHourly
  isPocketDispatch
  isPendingPaymentConfirmation
  isRAPU
  isSharedRide
  noRushXInfo {
    waitingWindowRemainingSec
    waitingWindowInMin
    __typename
  }
  message {
    action {
      url
      tabAction
      __typename
    }
    text
    icon
    button {
      text
      action {
        url
        tabAction
        __typename
      }
      __typename
    }
    __typename
  }
  paymentProfileUUID
  pedestrianMarkers {
    coordinate {
      latitude
      longitude
      __typename
    }
    mapImage {
      heightPx
      url
      widthPx
      __typename
    }
    title
    __typename
  }
  pinVerification {
    pin
    type
    __typename
  }
  polylines {
    id
    polyline
    provider
    __typename
  }
  productImageUrl
  renderRankingInformation
  rideDetails {
    body
    subtitle
    title
    __typename
  }
  safety {
    emergencyNumber
    emergencyNumberPlugin {
      emergencyNumber
      reporterUserUUID
      requesterType
      __typename
    }
    features
    __typename
  }
  shareToken
  statusMessage {
    detailMode
    subtitle
    title
    wayfinding {
      accessPointId
      photoUrl
      showEntryPoint
      __typename
    }
    __typename
  }
  ticket {
    title
    url
    __typename
  }
  thirdPartyVendor {
    name
    logoUrl
    safetyFeatures
    __typename
  }
  useCredits
  uuid
  vehicle {
    bearing
    colorTranslatedName
    coordinate {
      latitude
      longitude
      __typename
    }
    description
    etaStringShort
    id
    licensePlate
    make
    mapImageUrl
    model
    __typename
  }
  waypoints {
    coordinate {
      latitude
      longitude
      __typename
    }
    displayMarker
    etaInSeconds
    id
    nickname
    provider
    subtitle
    title
    type
    __typename
  }
  __typename
}
"""

PUDO_LOCATION_REFINEMENT_QUERY = """query PudoLocationRefinement($pickup: InputRVWebCommonCoordinate!, $pickupTime: Float, $vvid: Int!, $id: String, $provider: String, $source: EnumRVWebCommonLocationSource) {
  pudoLocationRefinement(
    pickup: $pickup
    pickupTime: $pickupTime
    vvid: $vvid
    id: $id
    provider: $provider
    source: $source
  ) {
    anchor {
      ...PudoFragment
      locationRefinementMeta {
        instructions
        segment
        __typename
      }
      timezone
      __typename
    }
    containingZonePolygonPoints {
      latitude
      longitude
      __typename
    }
    locations {
      ...RefinedLocationFragment
      __typename
    }
    mode
    __typename
  }
}

fragment PudoFragment on RVWebCommonPudoLocation {
  coordinate {
    latitude
    longitude
    __typename
  }
  coordinateRefined {
    pickup {
      latitude
      longitude
      __typename
    }
    dropoff {
      latitude
      longitude
      __typename
    }
    __typename
  }
  ...PudoFragmentBase
  __typename
}

fragment PudoFragmentBase on RVWebCommonPudoLocation {
  addressLine1
  addressLine2
  categories
  confidence
  id
  source
  provider
  tag
  type
  __typename
}

fragment RefinedLocationFragment on RVWebCommonRefinedLocation {
  accessPoints {
    ...AccessPointFragment
    __typename
  }
  coordinate {
    latitude
    longitude
    __typename
  }
  id
  name
  polygonPoints {
    latitude
    longitude
    __typename
  }
  __typename
}

fragment AccessPointFragment on RVWebCommonAccessPoint {
  coordinate {
    latitude
    longitude
    __typename
  }
  instructions
  name
  provider
  segment
  shouldGeneratePickupDispatchPin
  subtitle
  uuid
  __typename
}
"""


DEVICE_PROFILES = [
    {
        "user_agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "platform": "Win32",
        "vendor": "Google Inc.",
        "languages": ["en-IN", "en-US", "en", "hi-IN"],
        "viewport": {"width": 1366, "height": 768},
        "timezone_id": "Asia/Kolkata",
        "locale": "en-IN",
        "hardware_concurrency": 8,
        "device_memory": 8,
        "webgl_vendor": "Google Inc. (Intel)",
        "webgl_renderer": "ANGLE (Intel, Intel(R) Iris(R) Xe Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)",
    },
    {
        "user_agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/157.0.0.0 Safari/537.36"
        ),
        "platform": "Win32",
        "vendor": "Google Inc.",
        "languages": ["en-US", "en", "hi"],
        "viewport": {"width": 1920, "height": 1080},
        "timezone_id": "Asia/Kolkata",
        "locale": "en-US",
        "hardware_concurrency": 12,
        "device_memory": 16,
        "webgl_vendor": "Google Inc. (NVIDIA)",
        "webgl_renderer": "ANGLE (NVIDIA, NVIDIA GeForce GTX 1650 Direct3D11 vs_5_0 ps_5_0, D3D11)",
    },
    {
        "user_agent": (
            "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "platform": "MacIntel",
        "vendor": "Google Inc.",
        "languages": ["en-IN", "en-GB", "en"],
        "viewport": {"width": 1440, "height": 900},
        "timezone_id": "Asia/Kolkata",
        "locale": "en-IN",
        "hardware_concurrency": 8,
        "device_memory": 8,
        "webgl_vendor": "Google Inc. (Apple)",
        "webgl_renderer": "ANGLE (Apple, ANGLE Metal Renderer: Apple M1, Unspecified Version)",
    },
    {
        "user_agent": (
            "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "platform": "Linux x86_64",
        "vendor": "Google Inc.",
        "languages": ["en-US", "en"],
        "viewport": {"width": 1536, "height": 864},
        "timezone_id": "Asia/Kolkata",
        "locale": "en-US",
        "hardware_concurrency": 8,
        "device_memory": 8,
        "webgl_vendor": "Google Inc. (AMD)",
        "webgl_renderer": "ANGLE (AMD, AMD Radeon Graphics Direct3D11 vs_5_0 ps_5_0, D3D11)",
    },
]


def _build_spoof_init_script(profile: dict) -> str:
    languages_js = repr(profile["languages"])
    platform_js = repr(profile["platform"])
    vendor_js = repr(profile["vendor"])
    hw_js = int(profile["hardware_concurrency"])
    mem_js = int(profile["device_memory"])
    w_vendor_js = repr(profile["webgl_vendor"])
    w_renderer_js = repr(profile["webgl_renderer"])
    vw = int(profile["viewport"]["width"])
    vh = int(profile["viewport"]["height"])

    return f"""
(() => {{
  try {{
    Object.defineProperty(navigator, 'webdriver', {{ get: () => undefined }});
    Object.defineProperty(navigator, 'platform', {{ get: () => {platform_js} }});
    Object.defineProperty(navigator, 'vendor', {{ get: () => {vendor_js} }});
    Object.defineProperty(navigator, 'languages', {{ get: () => {languages_js} }});
    Object.defineProperty(navigator, 'hardwareConcurrency', {{ get: () => {hw_js} }});
    Object.defineProperty(navigator, 'deviceMemory', {{ get: () => {mem_js} }});

    Object.defineProperty(screen, 'width', {{ get: () => {vw} }});
    Object.defineProperty(screen, 'height', {{ get: () => {vh} }});
    Object.defineProperty(screen, 'availWidth', {{ get: () => {vw} }});
    Object.defineProperty(screen, 'availHeight', {{ get: () => {vh} }});

    const origGetParameter = WebGLRenderingContext.prototype.getParameter;
    WebGLRenderingContext.prototype.getParameter = function(param) {{
      if (param === 37445) return {w_vendor_js};
      if (param === 37446) return {w_renderer_js};
      return origGetParameter.apply(this, arguments);
    }};

    if (window.WebGL2RenderingContext) {{
      const origGetParameter2 = WebGL2RenderingContext.prototype.getParameter;
      WebGL2RenderingContext.prototype.getParameter = function(param) {{
        if (param === 37445) return {w_vendor_js};
        if (param === 37446) return {w_renderer_js};
        return origGetParameter2.apply(this, arguments);
      }};
    }}
  }} catch (e) {{}}
}})();
"""


def _safe_json_or_text(resp: requests.Response) -> object:
    try:
        return resp.json()
    except ValueError:
        return resp.text


def _post_with_retries(
    url: str,
    headers: dict,
    json_payload: dict | None = None,
    proxy_url: str | None = None,
    timeout: int = 20,
    retries: int = 2,
    backoff: float = 0.6,
) -> dict:
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    last_error = None

    for attempt in range(retries + 1):
        try:
            resp = requests.post(
                url,
                headers=headers,
                json=json_payload if json_payload is not None else {},
                proxies=proxies,
                timeout=timeout,
            )
            cookie_str = "; ".join(f"{k}={v}" for k, v in resp.cookies.get_dict().items())
            return {
                "ok": 200 <= resp.status_code < 300,
                "status_code": resp.status_code,
                "body": _safe_json_or_text(resp),
                "cookies": cookie_str,
                "error": None,
            }
        except RequestException as exc:
            last_error = str(exc)
            if attempt < retries:
                time.sleep(backoff * (attempt + 1))

    return {
        "ok": False,
        "status_code": 0,
        "body": None,
        "cookies": "",
        "error": last_error or "Unknown request error",
    }


def extract_account_id_from_text(text: str) -> str | None:
    if not text:
        return None
    url_match = re.search(
        r'/transactions/[^/?"\'\s]+/([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})',
        text,
    )
    if url_match:
        return url_match.group(1)
    uuid_match = re.search(
        r"\b([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})\b",
        text,
    )
    return uuid_match.group(1) if uuid_match else None


class UberPlaywrightSession:
    def __init__(
        self,
        headless: bool = False,
        proxy_url: str | None = None,
        block_media: bool = True,
        spoof_device: bool = True,
    ):
        self.headless = headless
        self.proxy_url = proxy_url
        self.block_media = block_media
        self.spoof_device = spoof_device
        self._playwright = None
        self.browser = None
        self.context = None
        self.active_profile = None

    def _pick_profile(self) -> dict:
        base = random.choice(DEVICE_PROFILES).copy()
        jitter_w = random.choice([-20, 0, 20, 40])
        jitter_h = random.choice([-15, 0, 15, 30])
        base["viewport"] = {
            "width": max(1024, base["viewport"]["width"] + jitter_w),
            "height": max(640, base["viewport"]["height"] + jitter_h),
        }
        return base

    def start(self):
        if self.browser is not None and self.context is not None:
            return self.context

        try:
            if self._playwright is None:
                self._playwright = sync_playwright().start()

            if self.browser is None:
                launch_kwargs = {
                    "headless": self.headless,
                    "args": ["--disable-blink-features=AutomationControlled"],
                }
                if self.proxy_url:
                    launch_kwargs["proxy"] = {"server": self.proxy_url}
                self.browser = self._playwright.chromium.launch(**launch_kwargs)

            return self.create_isolated_context()
        except PlaywrightError:
            self.close()
            raise

    def create_isolated_context(self, profile: dict | None = None):
        if self.browser is None:
            self.start()
            return self.context

        try:
            if self.context is not None:
                self.context.close()
        except PlaywrightError:
            pass
        finally:
            self.context = None

        chosen = profile.copy() if profile else self._pick_profile()
        self.active_profile = chosen

        ctx_kwargs = {
            "user_agent": chosen["user_agent"],
            "viewport": chosen["viewport"],
            "locale": chosen["locale"],
            "timezone_id": chosen["timezone_id"],
        }
        self.context = self.browser.new_context(**ctx_kwargs)

        if self.spoof_device:
            try:
                self.context.add_init_script(_build_spoof_init_script(chosen))
            except PlaywrightError:
                pass

        if self.block_media:
            try:
                self.context.route("**/*", self._route_handler)
            except PlaywrightError:
                pass

        return self.context

    def _route_handler(self, route):
        try:
            if route.request.resource_type in {"image", "media", "font"}:
                route.abort()
            else:
                route.continue_()
        except PlaywrightError:
            pass

    def new_page(self, fresh_context: bool = False):
        if fresh_context or self.context is None:
            ctx = self.create_isolated_context()
        else:
            ctx = self.context
        return ctx.new_page()

    def get_cookie_header(self, urls: list[str] | None = None) -> str:
        if not self.context:
            return ""
        try:
            cookies = self.context.cookies(urls) if urls else self.context.cookies()
            return "; ".join(f"{c['name']}={c['value']}" for c in cookies if "name" in c and "value" in c)
        except PlaywrightError:
            return ""

    def reset_session(self):
        self.close()
        return self.start()

    def close(self):
        try:
            if self.context:
                self.context.close()
        except PlaywrightError:
            pass
        finally:
            self.context = None
            try:
                if self.browser:
                    self.browser.close()
            except PlaywrightError:
                pass
            finally:
                self.browser = None
                if self._playwright:
                    try:
                        self._playwright.stop()
                    except PlaywrightError:
                        pass
                    finally:
                        self._playwright = None


def reset_playwright_session(
    pw_session: UberPlaywrightSession | None = None,
    headless: bool = False,
    proxy_url: str | None = None,
    block_media: bool = True,
    spoof_device: bool = True,
) -> UberPlaywrightSession:
    if pw_session is not None:
        pw_session.headless = headless
        pw_session.proxy_url = proxy_url
        pw_session.block_media = block_media
        pw_session.spoof_device = spoof_device
        pw_session.reset_session()
        return pw_session

    new_session = UberPlaywrightSession(
        headless=headless,
        proxy_url=proxy_url,
        block_media=block_media,
        spoof_device=spoof_device,
    )
    new_session.start()
    return new_session


def submit_email_form(
    email: str,
    arkose_token: str,
    state_token: str = "",
    cookie_header: str = "",
    proxy_url: str | None = None,
) -> dict:
    url = "https://auth.uber.com/v2/submit-form"

    headers = {
        "accept": "*/*",
        "accept-language": "en",
        "content-type": "application/json",
        "origin": "https://auth.uber.com",
        "priority": "u=1, i",
        "referer": "https://auth.uber.com/v2/",
        "sec-ch-prefers-color-scheme": "light",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-challenge-provider": "ARKOSE_TOKEN",
        "x-uber-challenge-token": arkose_token,
        "x-uber-client-name": "usl_desktop",
        "x-uber-request-uuid": str(uuid.uuid4()),
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "formContainerAnswer": {
            "inAuthSessionID": "",
            "formAnswer": {
                "flowType": "INITIAL",
                "standardFlow": True,
                "accountManagementFlow": False,
                "daffFlow": False,
                "productConstraints": {
                    "isEligibleForWebOTPAutofill": False,
                    "uslFELibVersion": "",
                    "uslMobileLibVersion": "",
                    "isWhatsAppAvailable": False,
                    "isPublicKeyCredentialSupported": True,
                    "isFacebookAvailable": False,
                    "isRakutenAvailable": False,
                    "isKakaoAvailable": False,
                },
                "additionalParams": {"isEmailUpdatePostAuth": False},
                "deviceData": "",
                "authDomain": "auth.uber.com",
                "screenAnswers": [
                    {
                        "screenType": "PHONE_NUMBER_INITIAL",
                        "eventType": "TypeInputEmail",
                        "fieldAnswers": [
                            {
                                "fieldType": "EMAIL_ADDRESS",
                                "emailAddress": email,
                            }
                        ],
                    }
                ],
                "appContext": {
                    "stateToken": state_token,
                },
            },
        }
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "cookies": res["cookies"],
        "error": res["error"],
    }


def verify_email_otp(
    in_auth_session_id: str,
    email_otp_code: str,
    analytics_session_id: str = "",
    marketing_id: str = "",
    cookie_header: str = "",
    proxy_url: str | None = None,
) -> dict:
    url = "https://cn-geo1.uber.com/rt/silk-screen/submit-form"

    headers = {
        "accept": "*/*",
        "accept-language": "en",
        "content-type": "application/json",
        "origin": "https://auth.uber.com",
        "priority": "u=1, i",
        "referer": "https://auth.uber.com/",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-client-name": "usl_desktop",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
        "x-uber-usl-id": marketing_id,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "formContainerAnswer": {
            "inAuthSessionID": in_auth_session_id,
            "formAnswer": {
                "flowType": "SIGN_UP",
                "standardFlow": True,
                "accountManagementFlow": False,
                "daffFlow": False,
                "productConstraints": {
                    "isEligibleForWebOTPAutofill": False,
                    "uslFELibVersion": "",
                    "uslMobileLibVersion": "",
                    "isWhatsAppAvailable": False,
                    "isPublicKeyCredentialSupported": True,
                    "isFacebookAvailable": False,
                    "isRakutenAvailable": False,
                    "isKakaoAvailable": False,
                },
                "additionalParams": {"isEmailUpdatePostAuth": False},
                "deviceData": "",
                "authDomain": "auth.uber.com",
                "screenAnswers": [
                    {
                        "screenType": "EMAIL_OTP_CODE",
                        "eventType": "TypeEmailOTP",
                        "fieldAnswers": [
                            {
                                "fieldType": "EMAIL_OTP_CODE",
                                "emailOTPCode": str(email_otp_code),
                            }
                        ],
                    }
                ],
            },
        }
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "cookies": res["cookies"],
        "error": res["error"],
    }


def submit_full_name(
    in_auth_session_id: str,
    first_name: str,
    last_name: str,
    analytics_session_id: str = "",
    marketing_id: str = "",
    cookie_header: str = "",
    proxy_url: str | None = None,
) -> dict:
    url = "https://cn-geo1.uber.com/rt/silk-screen/submit-form"

    headers = {
        "accept": "*/*",
        "accept-language": "en",
        "content-type": "application/json",
        "origin": "https://auth.uber.com",
        "priority": "u=1, i",
        "referer": "https://auth.uber.com/",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-client-name": "usl_desktop",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
        "x-uber-usl-id": marketing_id,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "formContainerAnswer": {
            "inAuthSessionID": in_auth_session_id,
            "formAnswer": {
                "flowType": "PROGRESSIVE_SIGN_UP",
                "standardFlow": True,
                "accountManagementFlow": False,
                "daffFlow": False,
                "productConstraints": {
                    "isEligibleForWebOTPAutofill": False,
                    "uslFELibVersion": "",
                    "uslMobileLibVersion": "",
                    "isWhatsAppAvailable": False,
                    "isPublicKeyCredentialSupported": True,
                    "isFacebookAvailable": False,
                    "isRakutenAvailable": False,
                    "isKakaoAvailable": False,
                },
                "additionalParams": {"isEmailUpdatePostAuth": False},
                "deviceData": "",
                "authDomain": "auth.uber.com",
                "screenAnswers": [
                    {
                        "screenType": "FULL_NAME_PROGRESSIVE",
                        "eventType": "TypeInputNewUserFullName",
                        "fieldAnswers": [
                            {
                                "fieldType": "FIRST_NAME",
                                "firstName": first_name,
                            },
                            {
                                "fieldType": "LAST_NAME",
                                "lastName": last_name,
                            },
                        ],
                    }
                ],
            },
        }
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "cookies": res["cookies"],
        "error": res["error"],
    }


def submit_legal_confirmation(
    in_auth_session_id: str,
    disclosure_version_uuid: str,
    legal_confirmation: bool = True,
    is_accepted: bool = True,
    analytics_session_id: str = "",
    marketing_id: str = "",
    cookie_header: str = "",
    proxy_url: str | None = None,
) -> dict:
    url = "https://cn-geo1.uber.com/rt/silk-screen/submit-form"

    headers = {
        "accept": "*/*",
        "accept-language": "en",
        "content-type": "application/json",
        "origin": "https://auth.uber.com",
        "priority": "u=1, i",
        "referer": "https://auth.uber.com/",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-client-name": "usl_desktop",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
        "x-uber-usl-id": marketing_id,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "formContainerAnswer": {
            "inAuthSessionID": in_auth_session_id,
            "formAnswer": {
                "flowType": "SIGN_UP",
                "standardFlow": True,
                "accountManagementFlow": False,
                "daffFlow": False,
                "productConstraints": {
                    "isEligibleForWebOTPAutofill": False,
                    "uslFELibVersion": "",
                    "uslMobileLibVersion": "",
                    "isWhatsAppAvailable": False,
                    "isPublicKeyCredentialSupported": True,
                    "isFacebookAvailable": False,
                    "isRakutenAvailable": False,
                    "isKakaoAvailable": False,
                },
                "additionalParams": {"isEmailUpdatePostAuth": False},
                "deviceData": "",
                "authDomain": "auth.uber.com",
                "screenAnswers": [
                    {
                        "screenType": "LEGAL",
                        "eventType": "TypeSignupPhoneLegal",
                        "fieldAnswers": [
                            {
                                "fieldType": "LEGAL_CONFIRMATION",
                                "legalConfirmation": legal_confirmation,
                            },
                            {
                                "fieldType": "LEGAL_CONFIRMATIONS",
                                "legalConfirmations": {
                                    "legalConfirmations": [
                                        {
                                            "disclosureVersionUUID": disclosure_version_uuid,
                                            "isAccepted": is_accepted,
                                        }
                                    ]
                                },
                            },
                        ],
                    }
                ],
            },
        }
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "cookies": res["cookies"],
        "error": res["error"],
    }


def verify_web_session(
    in_auth_session_id: str,
    web_session_token: str,
    analytics_session_id: str = "",
    marketing_id: str = "",
    cookie_header: str = "",
    proxy_url: str | None = None,
) -> dict:
    url = "https://cn-geo1.uber.com/rt/silk-screen/submit-form"

    headers = {
        "accept": "*/*",
        "accept-language": "en",
        "content-type": "application/json",
        "origin": "https://auth.uber.com",
        "priority": "u=1, i",
        "referer": "https://auth.uber.com/",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-client-name": "usl_desktop",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
        "x-uber-usl-id": marketing_id,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "formContainerAnswer": {
            "inAuthSessionID": in_auth_session_id,
            "formAnswer": {
                "flowType": "SIGN_UP",
                "standardFlow": True,
                "accountManagementFlow": False,
                "daffFlow": False,
                "productConstraints": {
                    "isEligibleForWebOTPAutofill": False,
                    "uslFELibVersion": "",
                    "uslMobileLibVersion": "",
                    "isWhatsAppAvailable": False,
                    "isPublicKeyCredentialSupported": True,
                    "isFacebookAvailable": False,
                    "isRakutenAvailable": False,
                    "isKakaoAvailable": False,
                },
                "additionalParams": {"isEmailUpdatePostAuth": False},
                "deviceData": "",
                "authDomain": "auth.uber.com",
                "screenAnswers": [
                    {
                        "screenType": "WEB_SESSION_VERIFICATION",
                        "eventType": "TypeVerifyWebSession",
                        "fieldAnswers": [
                            {
                                "fieldType": "WEB_SESSION_TOKEN",
                                "webSessionToken": web_session_token,
                            }
                        ],
                    }
                ],
            },
        }
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "cookies": res["cookies"],
        "error": res["error"],
    }


def check_2fa_eligibility(
    cookie_header: str = "",
    analytics_session_id: str = "",
    marketing_id: str = "",
    auth_sso_id: str = "",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://account.uber.com/api/get2FAEligibilityAndAuthChallenges?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://account.uber.com",
        "priority": "u=1, i",
        "referer": "https://account.uber.com/gsu",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-auth-sso-id": auth_sso_id,
        "x-uber-client-name": "uam_desktop",
        "x-uber-country-iso2": "IN",
        "x-uber-device-os": "10",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    res = _post_with_retries(url=url, headers=headers, json_payload={}, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "error": res["error"],
    }


def get_registration_options(
    cookie_header: str = "",
    analytics_session_id: str = "",
    marketing_id: str = "",
    auth_sso_id: str = "",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://account.uber.com/api/getRegistrationOptions?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://account.uber.com",
        "priority": "u=1, i",
        "referer": "https://account.uber.com/gsu",
        "rpc-procedure": "POST//webauthn-api/get-registration-options",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-auth-sso-id": auth_sso_id,
        "x-uber-client-name": "uam_desktop",
        "x-uber-country-iso2": "IN",
        "x-uber-device-os": "10",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    res = _post_with_retries(url=url, headers=headers, json_payload={}, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "error": res["error"],
    }


def register_public_key_credential(
    client_data_json: str,
    attestation_object: str,
    transports: list[str] | None = None,
    arkose_token: str = "",
    cookie_header: str = "",
    analytics_session_id: str = "",
    marketing_id: str = "",
    auth_sso_id: str = "",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://account.uber.com/api/registerPublicKeyCredential?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://account.uber.com",
        "priority": "u=1, i",
        "referer": "https://account.uber.com/gsu",
        "rpc-procedure": "POST//webauthn-api/register-public-key-credential",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-analytics-session-id": analytics_session_id,
        "x-uber-auth-sso-id": auth_sso_id,
        "x-uber-challenge-provider": "ARKOSE_UAM",
        "x-uber-challenge-token": arkose_token,
        "x-uber-client-name": "uam_desktop",
        "x-uber-country-iso2": "IN",
        "x-uber-device-os": "10",
        "x-uber-marketing-id": marketing_id,
        "x-uber-request-uuid": str(uuid.uuid4()),
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "attestation": {
            "client_data_json": client_data_json,
            "attestation_object": attestation_object,
            "transports": transports if transports is not None else ["hybrid", "internal"],
        }
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "error": res["error"],
    }


def pudo_location_search(
    latitude: float,
    longitude: float,
    query: str = "",
    location_type: str = "DROPOFF",
    is_user_triggered_fallback: bool | None = None,
    cookie_header: str = "",
    city_id: str = "949",
    session_type: str = "desktop_session",
    proxy_url: str | None = None,
) -> dict:
    url = "https://m.uber.com/go/graphql"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://m.uber.com",
        "priority": "u=1, i",
        "referer": "https://m.uber.com/go/home",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-client-name": "web-plan",
        "x-uber-rv-initial-load-city-id": str(city_id),
        "x-uber-rv-session-type": session_type,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    variables = {
        "latitude": float(latitude),
        "longitude": float(longitude),
        "query": query,
        "type": location_type,
    }
    if is_user_triggered_fallback is not None:
        variables["isUserTriggeredFallback"] = is_user_triggered_fallback

    payload = {
        "operationName": "PudoLocationSearch",
        "variables": variables,
        "query": PUDO_LOCATION_SEARCH_QUERY,
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "error": res["error"],
    }


def get_pickup_suggestions(
    latitude: float,
    longitude: float,
    query: str,
    cookie_header: str = "",
    city_id: str = "304",
    proxy_url: str | None = None,
) -> dict:
    res = pudo_location_search(
        latitude=latitude,
        longitude=longitude,
        query=query,
        location_type="PICKUP",
        cookie_header=cookie_header,
        city_id=city_id,
        proxy_url=proxy_url,
    )
    suggestions = []
    body = res.get("body")
    if isinstance(body, dict):
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        items = data.get("pudoLocationSearch") if isinstance(data.get("pudoLocationSearch"), list) else []
        for item in items:
            if isinstance(item, dict):
                suggestions.append(
                    {
                        "id": item.get("id"),
                        "addressLine1": item.get("addressLine1"),
                        "addressLine2": item.get("addressLine2"),
                        "provider": item.get("provider"),
                    }
                )

    return {
        "status_code": res.get("status_code", 0),
        "suggestions": suggestions,
        "body": body,
        "error": res.get("error"),
    }


def get_dropoff_suggestions(
    latitude: float,
    longitude: float,
    query: str = "",
    cookie_header: str = "",
    city_id: str = "304",
    proxy_url: str | None = None,
) -> dict:
    res = pudo_location_search(
        latitude=latitude,
        longitude=longitude,
        query=query,
        location_type="DROPOFF",
        cookie_header=cookie_header,
        city_id=city_id,
        proxy_url=proxy_url,
    )
    suggestions = []
    body = res.get("body")
    if isinstance(body, dict):
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        items = data.get("pudoLocationSearch") if isinstance(data.get("pudoLocationSearch"), list) else []
        for item in items:
            if isinstance(item, dict):
                suggestions.append(
                    {
                        "id": item.get("id"),
                        "addressLine1": item.get("addressLine1"),
                        "addressLine2": item.get("addressLine2"),
                        "provider": item.get("provider"),
                        "tag": item.get("tag"),
                    }
                )

    return {
        "status_code": res.get("status_code", 0),
        "suggestions": suggestions,
        "set_location_on_map_option": True,
        "body": body,
        "error": res.get("error"),
    }


def confirm_dropoff_location(
    latitude: float,
    longitude: float,
    query: str = "",
    cookie_header: str = "",
    city_id: str = "304",
    proxy_url: str | None = None,
) -> dict:
    res = get_dropoff_suggestions(
        latitude=latitude,
        longitude=longitude,
        query=query,
        cookie_header=cookie_header,
        city_id=city_id,
        proxy_url=proxy_url,
    )
    suggestions = res.get("suggestions") if isinstance(res.get("suggestions"), list) else []
    top = suggestions[0] if suggestions and isinstance(suggestions[0], dict) else {}

    confirmed = {
        "id": top.get("id"),
        "addressLine1": top.get("addressLine1") or query,
        "addressLine2": top.get("addressLine2") or "",
        "provider": top.get("provider") or "google_places",
        "latitude": float(latitude),
        "longitude": float(longitude),
        "source": "MANUAL",
    }

    return {
        "status_code": res.get("status_code", 0),
        "confirmed_drop": confirmed,
        "suggestions": suggestions,
        "set_location_on_map_option": True,
        "body": res.get("body"),
        "error": res.get("error"),
    }


def refine_pickup_location(
    latitude: float,
    longitude: float,
    vvid: int = 20016975,
    place_id: str | None = None,
    provider: str = "google_places",
    source: str = "MANUAL",
    pickup_time: float | None = None,
    cookie_header: str = "",
    city_id: str = "304",
    session_type: str = "desktop_session",
    proxy_url: str | None = None,
) -> dict:
    url = "https://m.uber.com/go/graphql"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://m.uber.com",
        "priority": "u=1, i",
        "referer": "https://m.uber.com/go/home",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-client-name": "web-plan",
        "x-uber-rv-initial-load-city-id": str(city_id),
        "x-uber-rv-session-type": session_type,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    variables = {
        "id": place_id,
        "pickup": {
            "latitude": float(latitude),
            "longitude": float(longitude),
        },
        "pickupTime": pickup_time,
        "provider": provider,
        "source": source,
        "vvid": int(vvid),
    }

    payload = {
        "operationName": "PudoLocationRefinement",
        "variables": variables,
        "query": PUDO_LOCATION_REFINEMENT_QUERY,
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    body = res.get("body")

    anchor = None
    timezone = None
    access_points = []
    mode = None

    if isinstance(body, dict):
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        refinement = data.get("pudoLocationRefinement") if isinstance(data.get("pudoLocationRefinement"), dict) else {}
        mode = refinement.get("mode")
        if isinstance(refinement.get("anchor"), dict):
            anchor = refinement.get("anchor")
            timezone = anchor.get("timezone")
        locs = refinement.get("locations") if isinstance(refinement.get("locations"), list) else []
        for loc in locs:
            if isinstance(loc, dict) and isinstance(loc.get("accessPoints"), list):
                for ap in loc.get("accessPoints"):
                    if isinstance(ap, dict):
                        access_points.append(ap)

    return {
        "status_code": res.get("status_code", 0),
        "mode": mode,
        "timezone": timezone,
        "anchor": anchor,
        "access_points": access_points,
        "body": body,
        "error": res.get("error"),
    }


def get_ride_status(
    latitude: float = 0.0,
    longitude: float = 0.0,
    cookie_header: str = "",
    city_id: str = "304",
    session_type: str = "desktop_session",
    proxy_url: str | None = None,
) -> dict:
    url = "https://m.uber.com/go/graphql"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://m.uber.com",
        "priority": "u=1, i",
        "referer": "https://m.uber.com/go/home",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
        "x-uber-client-name": "web-plan",
        "x-uber-rv-initial-load-city-id": str(city_id),
        "x-uber-rv-session-type": session_type,
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "operationName": "GetStatus",
        "variables": {
            "latitude": float(latitude),
            "longitude": float(longitude),
        },
        "query": GET_STATUS_QUERY,
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "error": res["error"],
    }


def apply_scheduled_pickup(
    state: dict,
    scheduled_time: str,
    cookie_header: str = "",
    city_id: str = "2039",
    proxy_url: str | None = None,
) -> dict:
    updated = dict(state)
    updated["scheduled_pickup"] = str(scheduled_time).strip()
    updated["pickup_mode"] = "scheduled"
    lat = updated.get("pickup_lat")
    lng = updated.get("pickup_lng")
    if lat is not None and lng is not None:
        updated["status_after_schedule"] = get_ride_status(
            latitude=float(lat),
            longitude=float(lng),
            cookie_header=cookie_header,
            city_id=str(city_id),
            proxy_url=proxy_url,
        )
    return updated


def apply_pickup_now(
    state: dict,
    cookie_header: str = "",
    city_id: str = "2039",
    proxy_url: str | None = None,
) -> dict:
    updated = dict(state)
    updated["scheduled_pickup"] = None
    updated["pickup_mode"] = "now"
    lat = updated.get("pickup_lat")
    lng = updated.get("pickup_lng")
    if lat is not None and lng is not None:
        updated["status_after_pickup_now"] = get_ride_status(
            latitude=float(lat),
            longitude=float(lng),
            cookie_header=cookie_header,
            city_id=str(city_id),
            proxy_url=proxy_url,
        )
    return updated


def get_wallet_home(
    cookie_header: str = "",
    product_id: str = "ubercash",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://wallet.uber.com/api/getWalletHome?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://wallet.uber.com",
        "priority": "u=1, i",
        "referer": "https://wallet.uber.com/",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    res = _post_with_retries(url=url, headers=headers, json_payload={}, proxy_url=proxy_url)
    body = res["body"]

    account_id = None
    title = None
    balance = None

    if isinstance(body, dict):
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        card_list_wrap = data.get("cardList") if isinstance(data.get("cardList"), dict) else {}
        card_list_v1 = card_list_wrap.get("cardListV1") if isinstance(card_list_wrap.get("cardListV1"), dict) else {}
        cards = card_list_v1.get("cardList") if isinstance(card_list_v1.get("cardList"), list) else []

        for card in cards:
            if not isinstance(card, dict):
                continue
            meta = card.get("metadata") if isinstance(card.get("metadata"), dict) else {}
            expanded = card.get("expandedCardItem") if isinstance(card.get("expandedCardItem"), dict) else {}
            primary_action = expanded.get("primaryAction") if isinstance(expanded.get("primaryAction"), dict) else {}
            action_data = primary_action.get("actionData") if isinstance(primary_action.get("actionData"), dict) else {}
            open_details = action_data.get("openAccountDetails") if isinstance(action_data.get("openAccountDetails"), dict) else {}
            descriptor = open_details.get("accountDescriptor") if isinstance(open_details.get("accountDescriptor"), dict) else {}

            card_product = descriptor.get("productId") or meta.get("productId")
            if product_id and card_product != product_id:
                continue

            account_id = descriptor.get("accountId")
            if not account_id:
                comp_key = card.get("componentKey") or meta.get("componentKey") or ""
                if "::" in comp_key:
                    account_id = comp_key.split("::", 1)[1]

            title = (
                expanded.get("headerBalanceTitle", {})
                .get("localizable", {})
                .get("localized", {})
                .get("localized")
            )
            balance = (
                expanded.get("headerBalanceAmount", {})
                .get("localizable", {})
                .get("localized", {})
                .get("localized")
            )
            if account_id or balance is not None:
                break

    return {
        "status_code": res["status_code"],
        "account_id": account_id,
        "title": title,
        "balance": balance,
        "body": body,
        "error": res["error"],
    }


def get_uber_cash_balance(
    cookie_header: str = "",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://wallet.uber.com/api/getUberCashBalance?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://wallet.uber.com",
        "priority": "u=1, i",
        "referer": "https://wallet.uber.com/",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    res = _post_with_retries(url=url, headers=headers, json_payload={}, proxy_url=proxy_url)
    body = res["body"]
    sub_accounts = []

    if isinstance(body, dict):
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        if isinstance(data.get("subAccounts"), list):
            sub_accounts = data.get("subAccounts")

    return {
        "status_code": res["status_code"],
        "sub_accounts": sub_accounts,
        "body": body,
        "error": res["error"],
    }


def get_uber_wallet_balance(
    account_id: str,
    cookie_header: str = "",
    product_id: str = "ubercash",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://wallet.uber.com/api/getAccountDetails?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://wallet.uber.com",
        "priority": "u=1, i",
        "referer": f"https://wallet.uber.com/transactions/{product_id}/{account_id}",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "accountId": account_id,
        "productId": product_id,
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    body = res["body"]

    title = None
    balance = None
    if isinstance(body, dict):
        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        header = data.get("accountHeader") if isinstance(data.get("accountHeader"), dict) else {}
        header_v1 = header.get("accountHeaderV1") if isinstance(header.get("accountHeaderV1"), dict) else {}
        title = (
            header_v1.get("title", {})
            .get("localizable", {})
            .get("localized", {})
            .get("localized")
        )
        balance = (
            header_v1.get("amount", {})
            .get("localizable", {})
            .get("localized", {})
            .get("localized")
        )

    result = {
        "status_code": res["status_code"],
        "title": title,
        "balance": balance,
        "body": body,
        "error": res["error"],
    }
    if account_id:
        persist_uber_record("wallets", str(account_id), {"title": title, "balance": balance, "product_id": product_id})
    return result


def get_account_feed(
    account_id: str,
    cookie_header: str = "",
    product_id: str = "ubercash",
    locale_code: str = "en",
    proxy_url: str | None = None,
) -> dict:
    url = f"https://wallet.uber.com/api/getAccountFeed?localeCode={locale_code}"

    headers = {
        "accept": "*/*",
        "accept-language": "en-US,en;q=0.9,hi;q=0.8,pt;q=0.7,zh-CN;q=0.6,zh;q=0.5",
        "content-type": "application/json",
        "origin": "https://wallet.uber.com",
        "priority": "u=1, i",
        "referer": f"https://wallet.uber.com/transactions/{product_id}/{account_id}",
        "sec-ch-ua": '"Chromium";v="158", "Not.A/Brand";v="24", "Google Chrome";v="158"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-origin",
        "user-agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
            "(KHTML, like Gecko) Chrome/158.0.0.0 Safari/537.36"
        ),
        "x-csrf-token": "x",
    }

    if cookie_header:
        headers["cookie"] = cookie_header

    payload = {
        "accountId": account_id,
        "productId": product_id,
    }

    res = _post_with_retries(url=url, headers=headers, json_payload=payload, proxy_url=proxy_url)
    return {
        "status_code": res["status_code"],
        "body": res["body"],
        "error": res["error"],
    }


def fetch_wallet_balance_via_new_page(
    pw_session: UberPlaywrightSession | None = None,
    account_id: str | None = None,
    target_url: str = "https://wallet.uber.com/",
    product_id: str = "ubercash",
    fresh_context: bool = True,
    cookie_header: str = "",
    proxy_url: str | None = None,
) -> dict:
    if pw_session is None:
        home_res = get_wallet_home(
            cookie_header=cookie_header,
            product_id=product_id,
            proxy_url=proxy_url,
        )
        cash_sub_res = get_uber_cash_balance(
            cookie_header=cookie_header,
            proxy_url=proxy_url,
        )
        resolved_account_id = account_id or home_res.get("account_id")
        if not resolved_account_id:
            return {
                "status_code": home_res.get("status_code", 0),
                "title": home_res.get("title"),
                "balance": home_res.get("balance"),
                "account_id": None,
                "sub_accounts": cash_sub_res.get("sub_accounts", []),
                "body": home_res.get("body"),
                "error": home_res.get("error") or "accountId not found in getWalletHome",
            }
        wallet_res = get_uber_wallet_balance(
            account_id=resolved_account_id,
            cookie_header=cookie_header,
            product_id=product_id,
            proxy_url=proxy_url,
        )
        wallet_res["account_id"] = resolved_account_id
        wallet_res["sub_accounts"] = cash_sub_res.get("sub_accounts", [])
        if wallet_res.get("balance") is None and home_res.get("balance") is not None:
            wallet_res["balance"] = home_res["balance"]
        if wallet_res.get("title") is None and home_res.get("title") is not None:
            wallet_res["title"] = home_res["title"]
        return wallet_res

    page = pw_session.new_page(fresh_context=fresh_context)
    try:
        try:
            page.goto(target_url, wait_until="domcontentloaded", timeout=30000)
        except PlaywrightError as exc:
            return {
                "status_code": 0,
                "title": None,
                "balance": None,
                "account_id": account_id,
                "body": None,
                "error": f"Navigation error: {exc}",
            }

        resolved_cookies = cookie_header or pw_session.get_cookie_header(
            ["https://wallet.uber.com", "https://m.uber.com"]
        )
        effective_proxy = proxy_url or pw_session.proxy_url

        home_res = get_wallet_home(
            cookie_header=resolved_cookies,
            product_id=product_id,
            proxy_url=effective_proxy,
        )
        cash_sub_res = get_uber_cash_balance(
            cookie_header=resolved_cookies,
            proxy_url=effective_proxy,
        )

        resolved_account_id = (
            account_id
            or home_res.get("account_id")
            or extract_account_id_from_text(page.url)
        )
        if not resolved_account_id:
            try:
                resolved_account_id = extract_account_id_from_text(page.content())
            except PlaywrightError:
                resolved_account_id = None

        if not resolved_account_id:
            return {
                "status_code": home_res.get("status_code", 0),
                "title": home_res.get("title"),
                "balance": home_res.get("balance"),
                "account_id": None,
                "sub_accounts": cash_sub_res.get("sub_accounts", []),
                "body": home_res.get("body"),
                "error": home_res.get("error") or "accountId not found in getWalletHome, URL, or page content",
            }

        wallet_res = get_uber_wallet_balance(
            account_id=resolved_account_id,
            cookie_header=resolved_cookies,
            product_id=product_id,
            proxy_url=effective_proxy,
        )
        wallet_res["account_id"] = resolved_account_id
        wallet_res["sub_accounts"] = cash_sub_res.get("sub_accounts", [])
        if wallet_res.get("balance") is None and home_res.get("balance") is not None:
            wallet_res["balance"] = home_res["balance"]
        if wallet_res.get("title") is None and home_res.get("title") is not None:
            wallet_res["title"] = home_res["title"]
        return wallet_res
    finally:
        try:
            page.close()
        except PlaywrightError:
            pass


def build_main_web_buttons(base_app_url: str) -> InlineKeyboardMarkup:
    clean_base = base_app_url.rstrip("/")
    return InlineKeyboardMarkup(
        [
            [
                make_inline_button(
                    text="🚗 Get a Ride",
                    color="light_blue",
                    web_app=WebAppInfo(url=f"{clean_base}/gbx-uber-pro?tab=uber"),
                ),
                make_inline_button(
                    text="💳 U Wallet",
                    color="green",
                    web_app=WebAppInfo(url=f"{clean_base}/u-wallet"),
                ),
            ],
            [
                make_inline_button(
                    text="✨ Create Account",
                    color="light_blue",
                    web_app=WebAppInfo(url=f"{clean_base}/create-account"),
                ),
            ],
        ]
    )


def build_get_ride_options_keyboard() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup(
        [
            [
                make_inline_button(text="📍 Pickup Location", color="light_blue", callback_data="ride:pickup"),
                make_inline_button(text="🏁 Drop Location", color="light_blue", callback_data="ride:drop"),
            ],
            [
                make_inline_button(text="⏰ Scheduled Pickup", color="green", callback_data="ride:schedule"),
                make_inline_button(text="👥 Someone Else", color="light_blue", callback_data="ride:someone_else"),
            ],
        ]
    )


def build_dropoff_options_keyboard(
    suggestions: list[dict] | None = None,
    include_map_option: bool = True,
) -> InlineKeyboardMarkup:
    rows = []
    for idx, item in enumerate((suggestions or [])[:5]):
        if isinstance(item, dict):
            label = item.get("addressLine1") or f"Drop {idx + 1}"
            rows.append(
                [make_inline_button(text=f"📌 {str(label)[:36]}", color="light_blue", callback_data=f"drop:pick:{idx}")]
            )
    if include_map_option:
        rows.append([make_inline_button(text="🗺️ Set location on map", color="green", callback_data="drop:set_on_map")])
    return InlineKeyboardMarkup(rows)


def handle_ride_state_input(
    state: dict,
    step: str,
    value: str,
    cookie_header: str = "",
    city_id: str = "949",
    user_id: int | None = None,
) -> dict:
    updated = dict(state)
    updated["for_me"] = False
    updated["order_for_someone_else"] = True
    updated.setdefault("someone_else", {"phone": "", "first_name": "", "last_name": ""})
    updated["set_location_on_map_option"] = True

    if step == "pickup":
        updated["pickup_location"] = value.strip()
        if updated.get("pickup_lat") is not None and updated.get("pickup_lng") is not None:
            updated["pickup_search"] = get_pickup_suggestions(
                latitude=updated["pickup_lat"],
                longitude=updated["pickup_lng"],
                query=updated["pickup_location"],
                cookie_header=cookie_header,
                city_id=city_id,
            )
    elif step == "drop":
        updated["drop_location"] = value.strip()
        if updated.get("drop_lat") is not None and updated.get("drop_lng") is not None:
            updated["drop_search"] = get_dropoff_suggestions(
                latitude=updated["drop_lat"],
                longitude=updated["drop_lng"],
                query=updated["drop_location"],
                cookie_header=cookie_header,
                city_id=city_id,
            )
    elif step == "drop_set_on_map":
        updated["drop_mode"] = "map"
        updated["set_location_on_map_option"] = True
    elif step == "schedule":
        updated = apply_scheduled_pickup(
            state=updated,
            scheduled_time=value,
            cookie_header=cookie_header,
            city_id=city_id,
        )
    elif step == "pickup_now":
        updated = apply_pickup_now(
            state=updated,
            cookie_header=cookie_header,
            city_id=city_id,
        )
    elif step == "someone_else_phone":
        updated["someone_else"]["phone"] = value.strip()
    elif step == "someone_else_first_name":
        updated["someone_else"]["first_name"] = value.strip()
    elif step == "someone_else_last_name":
        updated["someone_else"]["last_name"] = value.strip()

    is_real_completed = (
        step == "uber_completed"
        or bool(updated.get("completed"))
        or str(updated.get("status") or "").strip().lower() == "completed"
    )

    if user_id is not None:
        sess = get_user_session(int(user_id))
        if is_real_completed:
            active_acc = get_selected_account(int(user_id))
            history = list(sess.get("ride_history") or [])
            entry = {
                "ride_id": updated.get("ride_id") or f"ride_{uuid.uuid4().hex[:8]}",
                "account_id": active_acc.get("account_id") if active_acc else None,
                "email": active_acc.get("email") if active_acc else sess.get("saved_email"),
                "pickup": updated.get("pickup_location"),
                "drop": updated.get("drop_location"),
                "status": "Completed",
                "completed": True,
                "updated_at": datetime.datetime.utcnow().isoformat() + "Z",
            }
            history.append(entry)
            sess["ride_history"] = history[-50:]
        sess["ride_state"] = updated
        persist_uber_user_session(int(user_id), sess)

    persist_uber_record("rides", str(updated.get("ride_id") or "current_state"), updated)
    return updated


def handle_web_app_payload(
    raw_data: str,
    pw_session: UberPlaywrightSession | None = None,
) -> dict:
    try:
        payload = json.loads(raw_data) if isinstance(raw_data, str) else raw_data
    except ValueError:
        return {"ok": False, "error": "Invalid JSON payload"}

    if not isinstance(payload, dict):
        return {"ok": False, "error": "Payload must be a JSON object"}

    section = payload.get("section")
    cookie_header = payload.get("cookie_header", "")

    if section == "u_wallet":
        acc_id = payload.get("account_id")
        if pw_session is not None:
            return fetch_wallet_balance_via_new_page(
                pw_session=pw_session,
                account_id=acc_id,
                product_id=payload.get("product_id", "ubercash"),
                fresh_context=True,
                cookie_header=cookie_header,
            )
        home_res = get_wallet_home(
            cookie_header=cookie_header,
            product_id=payload.get("product_id", "ubercash"),
        )
        resolved_id = acc_id or home_res.get("account_id")
        if not resolved_id:
            return {
                "ok": False,
                "account_id": None,
                "title": home_res.get("title"),
                "balance": home_res.get("balance"),
                "error": home_res.get("error") or "accountId not found",
            }
        bal_res = get_uber_wallet_balance(
            account_id=resolved_id,
            cookie_header=cookie_header,
            product_id=payload.get("product_id", "ubercash"),
        )
        bal_res["account_id"] = resolved_id
        bal_res["ok"] = bal_res.get("error") is None
        return bal_res

    if section == "create_account":
        action = payload.get("action")
        if action == "submit_email":
            return submit_email_form(
                email=payload.get("email", ""),
                arkose_token=payload.get("arkose_token", ""),
                state_token=payload.get("state_token", ""),
                cookie_header=cookie_header,
            )
        if action == "verify_otp":
            return verify_email_otp(
                in_auth_session_id=payload.get("in_auth_session_id", ""),
                email_otp_code=payload.get("email_otp_code", ""),
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                cookie_header=cookie_header,
            )
        if action == "submit_name":
            return submit_full_name(
                in_auth_session_id=payload.get("in_auth_session_id", ""),
                first_name=payload.get("first_name", ""),
                last_name=payload.get("last_name", ""),
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                cookie_header=cookie_header,
            )
        if action == "submit_legal":
            return submit_legal_confirmation(
                in_auth_session_id=payload.get("in_auth_session_id", ""),
                disclosure_version_uuid=payload.get("disclosure_version_uuid", ""),
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                cookie_header=cookie_header,
            )
        if action == "verify_web_session":
            return verify_web_session(
                in_auth_session_id=payload.get("in_auth_session_id", ""),
                web_session_token=payload.get("web_session_token", ""),
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                cookie_header=cookie_header,
            )
        if action == "check_2fa":
            return check_2fa_eligibility(
                cookie_header=cookie_header,
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                auth_sso_id=payload.get("auth_sso_id", ""),
            )
        if action == "reg_options":
            return get_registration_options(
                cookie_header=cookie_header,
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                auth_sso_id=payload.get("auth_sso_id", ""),
            )
        if action == "register_passkey":
            return register_public_key_credential(
                client_data_json=payload.get("client_data_json", ""),
                attestation_object=payload.get("attestation_object", ""),
                transports=payload.get("transports"),
                arkose_token=payload.get("arkose_token", ""),
                cookie_header=cookie_header,
                analytics_session_id=payload.get("analytics_session_id", ""),
                marketing_id=payload.get("marketing_id", ""),
                auth_sso_id=payload.get("auth_sso_id", ""),
            )
        return {"ok": False, "error": "Unknown create_account action"}

    if section == "get_ride":
        raw_uid = payload.get("user_id")
        parsed_uid = int(raw_uid) if str(raw_uid).isdigit() else None
        ride_state = handle_ride_state_input(
            state=payload.get("state", {}),
            step=payload.get("step", ""),
            value=payload.get("value", ""),
            cookie_header=cookie_header,
            city_id=str(payload.get("city_id", "949")),
            user_id=parsed_uid,
        )
        return {"ok": True, "ride_state": ride_state}

    return {"ok": False, "error": "Unknown section"}


# =====================================================================
# 3. GBX UBER PRO MINI WEB HTML, PASSKEY HANDOFF HTML & BOT SYNC API
# =====================================================================

def _build_handoff_verify_html(task_id: str, challenge_b64: str, rp_id: str | None = None) -> str:
    html = PASSKEY_WEB_HTML
    html = html.replace('urlParams.get("task_id") || ""', f'urlParams.get("task_id") || {json.dumps(task_id)}')
    html = html.replace('urlParams.get("challenge") || ""', f'urlParams.get("challenge") || {json.dumps(challenge_b64)}')
    if rp_id:
        html = html.replace('urlParams.get("rp_id") || window.location.hostname', f'urlParams.get("rp_id") || {json.dumps(rp_id)}')
    return html


PASSKEY_WEB_HTML = '<!DOCTYPE html>\n<html lang="en">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />\n  <title>Passkey Verification</title>\n  <link rel="preconnect" href="https://fonts.googleapis.com" />\n  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />\n  <link\n    href="https://fonts.googleapis.com/css2?family=Inter:wght@500;600;700&display=swap"\n    rel="stylesheet"\n  />\n  <script src="https://telegram.org/js/telegram-web-app.js"></script>\n  <style>\n    * { box-sizing: border-box; }\n    html, body {\n      margin: 0;\n      padding: 0;\n      width: 100%;\n      height: 100dvh;\n      overflow: hidden;\n      font-family: \'Inter\', -apple-system, BlinkMacSystemFont, sans-serif;\n      background: #09090b;\n      color: #fafafa;\n      display: flex;\n      align-items: center;\n      justify-content: center;\n    }\n    .sheet {\n      width: 100%;\n      max-width: 360px;\n      padding: 24px 20px;\n      text-align: center;\n    }\n    .fp-ring {\n      width: 64px;\n      height: 64px;\n      margin: 0 auto 16px auto;\n      border-radius: 50%;\n      background: rgba(59, 130, 246, 0.14);\n      border: 1px solid rgba(59, 130, 246, 0.35);\n      display: flex;\n      align-items: center;\n      justify-content: center;\n      color: #60a5fa;\n    }\n    .title {\n      font-size: 16px;\n      font-weight: 700;\n      margin: 0 0 6px 0;\n      letter-spacing: -0.01em;\n    }\n    .sub {\n      font-size: 13px;\n      color: #a1a1aa;\n      margin: 0 0 18px 0;\n      line-height: 1.4;\n    }\n    .btn {\n      width: 100%;\n      padding: 12px 16px;\n      border-radius: 12px;\n      border: none;\n      background: #ffffff;\n      color: #09090b;\n      font-family: inherit;\n      font-size: 13.5px;\n      font-weight: 700;\n      cursor: pointer;\n    }\n    .btn:disabled {\n      opacity: 0.5;\n      cursor: not-allowed;\n    }\n  </style>\n</head>\n<body>\n  <div class="sheet">\n    <div class="fp-ring">\n      <svg width="30" height="30" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.9" stroke-linecap="round" stroke-linejoin="round">\n        <path d="M12 10a2 2 0 0 0-2 2c0 1.02-.1 2.51-.26 4" />\n        <path d="M14 13.12c0 2.38 0 6.38-1 8.88" />\n        <path d="M17.29 21.02c.12-.6.43-2.3.5-3.02" />\n        <path d="M2 12a10 10 0 0 1 18-6" />\n        <path d="M2 16h.01" />\n        <path d="M21.8 16c.2-2 .131-5.354 0-6" />\n        <path d="M5 19.5C5.5 18 6 15 6 12a6 6 0 0 1 .34-2" />\n        <path d="M8.65 22c.21-.66.45-1.32.57-2" />\n        <path d="M9 6.8a6 6 0 0 1 9 5.2v2" />\n      </svg>\n    </div>\n    <h1 class="title" id="statusTitle">Verifying Passkey</h1>\n    <p class="sub" id="statusSub">Complete the biometric prompt on your device.</p>\n    <button id="retryBtn" class="btn" type="button" onclick="runPasskeyPrompt()">Authenticate</button>\n  </div>\n\n  <script>\n    const tg = window.Telegram && window.Telegram.WebApp ? window.Telegram.WebApp : null;\n    if (tg) {\n      tg.ready();\n      tg.expand();\n    }\n\n    const urlParams = new URLSearchParams(window.location.search);\n    const tgUser = (tg && tg.initDataUnsafe && tg.initDataUnsafe.user) ? tg.initDataUnsafe.user : {};\n    const taskId = urlParams.get("task_id") || "";\n    const challengeParam = urlParams.get("challenge") || "";\n    const rpIdParam = urlParams.get("rp_id") || window.location.hostname;\n    const userEmail = urlParams.get("email") || (tgUser.id ? `user_${tgUser.id}@telegram.local` : "user@telegram.local");\n    const userDisplayName = urlParams.get("name") || tgUser.first_name || "Telegram User";\n    const autoClose = urlParams.get("autoclose") !== "0";\n\n    const titleEl = document.getElementById("statusTitle");\n    const subEl = document.getElementById("statusSub");\n    const retryBtn = document.getElementById("retryBtn");\n\n    function randomBytes(len) {\n      const arr = new Uint8Array(len);\n      crypto.getRandomValues(arr);\n      return arr;\n    }\n\n    function base64UrlToBytes(b64url) {\n      const pad = "=".repeat((4 - (b64url.length % 4)) % 4);\n      const b64 = (b64url + pad).replace(/-/g, "+").replace(/_/g, "/");\n      const raw = atob(b64);\n      const arr = new Uint8Array(raw.length);\n      for (let i = 0; i < raw.length; i++) arr[i] = raw.charCodeAt(i);\n      return arr;\n    }\n\n    function toBase64Url(buf) {\n      if (!buf) return null;\n      const bytes = new Uint8Array(buf);\n      let binary = "";\n      for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);\n      return btoa(binary).replace(/\\+/g, "-").replace(/\\//g, "_").replace(/=+$/, "");\n    }\n\n    function closeMiniWeb() {\n      if (!autoClose) return;\n      setTimeout(() => {\n        try {\n          if (tg && typeof tg.close === "function") {\n            tg.close();\n          } else {\n            window.close();\n          }\n        } catch (e) {}\n      }, 350);\n    }\n\n    async function notifyServerComplete(payload) {\n      if (!taskId) return;\n      try {\n        await fetch("/complete-task", {\n          method: "POST",\n          headers: { "Content-Type": "application/json" },\n          body: JSON.stringify(payload)\n        });\n      } catch (e) {}\n    }\n\n    async function runPasskeyPrompt() {\n      retryBtn.disabled = true;\n      titleEl.textContent = "Touch Sensor";\n      subEl.textContent = "Waiting for device fingerprint or passkey...";\n\n      try {\n        if (!window.PublicKeyCredential || !navigator.credentials) {\n          throw new Error("Passkey / WebAuthn is not supported in this browser.");\n        }\n\n        const storageKey = `webauthn_cred_${encodeURIComponent(userEmail.trim().toLowerCase())}`;\n        const savedCredB64 = localStorage.getItem(storageKey);\n        const challengeBytes = challengeParam ? base64UrlToBytes(challengeParam) : randomBytes(32);\n\n        let payload = null;\n\n        if (savedCredB64) {\n          const allowIdBytes = base64UrlToBytes(savedCredB64);\n          const assertion = await navigator.credentials.get({\n            publicKey: {\n              challenge: challengeBytes,\n              rpId: rpIdParam,\n              allowCredentials: [{ id: allowIdBytes, type: "public-key" }],\n              userVerification: "required",\n              timeout: 60000\n            }\n          });\n          payload = {\n            task_id: taskId,\n            verified: true,\n            action: "passkey_verified",\n            email: userEmail,\n            name: userDisplayName,\n            id: assertion.id,\n            credential_id: assertion.id,\n            type: assertion.type,\n            client_data_json: toBase64Url(assertion.response.clientDataJSON),\n            clientDataJSON_b64url: toBase64Url(assertion.response.clientDataJSON),\n            authenticator_data: toBase64Url(assertion.response.authenticatorData),\n            authenticatorData_b64url: toBase64Url(assertion.response.authenticatorData),\n            signature: toBase64Url(assertion.response.signature),\n            signature_b64url: toBase64Url(assertion.response.signature)\n          };\n        } else {\n          const credential = await navigator.credentials.create({\n            publicKey: {\n              challenge: challengeBytes,\n              rp: { name: "GBX Uber Pro", id: rpIdParam },\n              user: {\n                id: randomBytes(16),\n                name: userEmail,\n                displayName: userDisplayName\n              },\n              pubKeyCredParams: [\n                { alg: -7, type: "public-key" },\n                { alg: -257, type: "public-key" }\n              ],\n              authenticatorSelection: {\n                userVerification: "required"\n              },\n              timeout: 60000\n            }\n          });\n          const rawIdB64 = toBase64Url(credential.rawId);\n          localStorage.setItem(storageKey, rawIdB64);\n\n          payload = {\n            task_id: taskId,\n            verified: true,\n            action: "passkey_registered",\n            email: userEmail,\n            name: userDisplayName,\n            id: credential.id,\n            credential_id: credential.id,\n            type: credential.type,\n            client_data_json: toBase64Url(credential.response.clientDataJSON),\n            clientDataJSON_b64url: toBase64Url(credential.response.clientDataJSON),\n            attestation_object: toBase64Url(credential.response.attestationObject),\n            attestationObject_b64url: toBase64Url(credential.response.attestationObject)\n          };\n        }\n\n        titleEl.textContent = "Verified";\n        subEl.textContent = "Closing...";\n\n        await notifyServerComplete(payload);\n\n        if (tg && tg.initDataUnsafe && tg.initDataUnsafe.user) {\n          tg.sendData(JSON.stringify(payload));\n        }\n\n        closeMiniWeb();\n      } catch (err) {\n        const errMsg = err && err.message ? err.message : "Authentication cancelled";\n        titleEl.textContent = "Verification Required";\n        subEl.textContent = errMsg;\n        retryBtn.disabled = false;\n\n        if (taskId) {\n          await notifyServerComplete({\n            task_id: taskId,\n            verified: false,\n            error: errMsg\n          });\n        }\n      }\n    }\n\n    window.addEventListener("load", () => {\n      setTimeout(runPasskeyPrompt, 250);\n    });\n  </script>\n</body>\n</html>\n'

GBX_MINI_WEB_HTML = '<!DOCTYPE html>\n<html lang="en" data-theme="dark">\n<head>\n  <meta charset="UTF-8" />\n  <meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0, user-scalable=no" />\n  <title>GBX Uber Pro</title>\n  <link rel="preconnect" href="https://fonts.googleapis.com" />\n  <link rel="preconnect" href="https://fonts.gstatic.com" crossorigin />\n  <link\n    href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@500;600;700&family=Plus+Jakarta+Sans:wght@500;600;700;800&display=swap"\n    rel="stylesheet"\n  />\n  <script src="https://telegram.org/js/telegram-web-app.js"></script>\n  <style>\n    :root[data-theme="dark"] {\n      --bg: #09090b;\n      --surface: #121216;\n      --surface-elevated: #18181f;\n      --surface-hover: #22222b;\n      --text: #fafafa;\n      --text-secondary: #a1a1aa;\n      --border: rgba(255, 255, 255, 0.09);\n      --border-strong: rgba(255, 255, 255, 0.16);\n      --primary: #ffffff;\n      --primary-text: #09090b;\n      --accent: #3b82f6;\n      --success: #10b981;\n      --danger: #ef4444;\n      --shadow: 0 12px 32px rgba(0, 0, 0, 0.45);\n    }\n    :root[data-theme="light"] {\n      --bg: #f4f4f6;\n      --surface: #ffffff;\n      --surface-elevated: #f8f9fb;\n      --surface-hover: #eff1f5;\n      --text: #09090b;\n      --text-secondary: #52525b;\n      --border: rgba(0, 0, 0, 0.08);\n      --border-strong: rgba(0, 0, 0, 0.15);\n      --primary: #09090b;\n      --primary-text: #ffffff;\n      --accent: #2563eb;\n      --success: #059669;\n      --danger: #dc2626;\n      --shadow: 0 12px 30px rgba(15, 23, 42, 0.08);\n    }\n    * {\n      box-sizing: border-box;\n      -webkit-tap-highlight-color: transparent;\n    }\n    html, body {\n      margin: 0;\n      padding: 0;\n      width: 100%;\n      max-width: 100%;\n      height: 100dvh;\n      overflow: hidden;\n      overscroll-behavior: none;\n      font-family: \'Inter\', -apple-system, BlinkMacSystemFont, sans-serif;\n      background: var(--bg);\n      color: var(--text);\n      -webkit-font-smoothing: antialiased;\n    }\n    .app-shell {\n      display: flex;\n      flex-direction: column;\n      width: 100%;\n      height: 100dvh;\n      overflow: hidden;\n    }\n    .mono {\n      font-family: \'JetBrains Mono\', monospace;\n    }\n    .topbar {\n      flex-shrink: 0;\n      display: flex;\n      align-items: center;\n      justify-content: space-between;\n      gap: 8px;\n      padding: 12px 16px;\n      background: var(--surface);\n      border-bottom: 1px solid var(--border);\n      position: relative;\n      z-index: 25;\n    }\n    .brand-group {\n      display: flex;\n      align-items: center;\n      gap: 9px;\n      min-width: 0;\n    }\n    .car-logo-trigger {\n      width: 34px;\n      height: 34px;\n      border-radius: 10px;\n      background: var(--surface-elevated);\n      border: 1px solid var(--border-strong);\n      display: inline-flex;\n      align-items: center;\n      justify-content: center;\n      color: var(--text);\n      cursor: pointer;\n      user-select: none;\n      -webkit-user-select: none;\n      flex-shrink: 0;\n      transition: transform 0.15s ease, background 0.15s ease;\n    }\n    .car-logo-trigger:active {\n      transform: scale(0.94);\n    }\n    .brand-title {\n      font-family: \'Plus Jakarta Sans\', \'Inter\', sans-serif;\n      font-weight: 800;\n      font-size: 15px;\n      letter-spacing: -0.02em;\n      color: var(--text);\n      white-space: nowrap;\n      line-height: 1.2;\n    }\n    .top-controls {\n      display: flex;\n      align-items: center;\n      gap: 8px;\n      flex-shrink: 0;\n    }\n    .account-switcher-wrap {\n      position: relative;\n    }\n    .account-pill-btn {\n      display: inline-flex;\n      align-items: center;\n      gap: 6px;\n      padding: 6px 10px;\n      border-radius: 999px;\n      background: var(--surface-elevated);\n      border: 1px solid var(--border-strong);\n      color: var(--text);\n      font-family: \'JetBrains Mono\', monospace;\n      font-size: 11px;\n      font-weight: 600;\n      max-width: 128px;\n      cursor: pointer;\n      white-space: nowrap;\n    }\n    .account-pill-label {\n      overflow: hidden;\n      text-overflow: ellipsis;\n      white-space: nowrap;\n    }\n    .account-dropdown {\n      display: none;\n      position: absolute;\n      right: 0;\n      top: calc(100% + 8px);\n      width: 240px;\n      background: var(--surface);\n      border: 1px solid var(--border-strong);\n      border-radius: 14px;\n      padding: 6px;\n      box-shadow: var(--shadow);\n      z-index: 50;\n    }\n    .account-dropdown.open {\n      display: block;\n    }\n    .dropdown-header {\n      padding: 6px 10px;\n      font-size: 11px;\n      font-weight: 600;\n      color: var(--text-secondary);\n      text-transform: uppercase;\n      letter-spacing: 0.04em;\n      border-bottom: 1px solid var(--border);\n      margin-bottom: 4px;\n    }\n    .dropdown-item {\n      width: 100%;\n      display: flex;\n      align-items: center;\n      justify-content: space-between;\n      gap: 8px;\n      padding: 9px 10px;\n      border: none;\n      border-radius: 10px;\n      background: transparent;\n      color: var(--text);\n      font-family: \'Inter\', sans-serif;\n      font-size: 12.5px;\n      font-weight: 600;\n      text-align: left;\n      cursor: pointer;\n    }\n    .dropdown-item:hover {\n      background: var(--surface-hover);\n    }\n    .dropdown-item-info {\n      min-width: 0;\n      flex: 1;\n    }\n    .dropdown-item-title {\n      overflow: hidden;\n      text-overflow: ellipsis;\n      white-space: nowrap;\n    }\n    .dropdown-item-sub {\n      font-size: 11px;\n      color: var(--text-secondary);\n      overflow: hidden;\n      text-overflow: ellipsis;\n      white-space: nowrap;\n      margin-top: 1px;\n    }\n    .active-dot {\n      width: 8px;\n      height: 8px;\n      border-radius: 50%;\n      background: var(--success);\n      flex-shrink: 0;\n    }\n    .icon-circle-btn {\n      width: 34px;\n      height: 34px;\n      border-radius: 50%;\n      border: 1px solid var(--border-strong);\n      background: var(--surface-elevated);\n      color: var(--text);\n      display: inline-flex;\n      align-items: center;\n      justify-content: center;\n      cursor: pointer;\n      flex-shrink: 0;\n      padding: 0;\n    }\n    .avatar-circle-btn {\n      width: 34px;\n      height: 34px;\n      border-radius: 50%;\n      border: 1.5px solid var(--border-strong);\n      background: var(--primary);\n      color: var(--primary-text);\n      display: inline-flex;\n      align-items: center;\n      justify-content: center;\n      font-family: \'Plus Jakarta Sans\', sans-serif;\n      font-size: 12.5px;\n      font-weight: 800;\n      cursor: pointer;\n      flex-shrink: 0;\n      padding: 0;\n    }\n    .avatar-circle-btn:disabled {\n      opacity: 0.4;\n      cursor: not-allowed;\n    }\n    .container {\n      flex: 1;\n      padding: 14px 16px;\n      overflow: hidden;\n      display: flex;\n      flex-direction: column;\n      gap: 12px;\n    }\n    .card {\n      background: var(--surface);\n      border: 1px solid var(--border);\n      border-radius: 16px;\n      padding: 16px;\n      width: 100%;\n    }\n    .section-header {\n      display: flex;\n      align-items: center;\n      justify-content: space-between;\n      margin-bottom: 12px;\n    }\n    .title {\n      font-family: \'Plus Jakarta Sans\', \'Inter\', sans-serif;\n      font-size: 15px;\n      font-weight: 700;\n      letter-spacing: -0.01em;\n      line-height: 1.3;\n      margin: 0;\n    }\n    .muted {\n      color: var(--text-secondary);\n      font-size: 12.5px;\n      line-height: 1.45;\n    }\n    .kv-row {\n      display: flex;\n      align-items: center;\n      justify-content: space-between;\n      gap: 10px;\n      padding: 8px 0;\n      border-bottom: 1px solid var(--border);\n      font-size: 13px;\n      line-height: 1.35;\n    }\n    .kv-row:last-child {\n      border-bottom: none;\n    }\n    .kv-label {\n      color: var(--text-secondary);\n      font-weight: 500;\n      flex-shrink: 0;\n    }\n    .kv-val {\n      color: var(--text);\n      font-weight: 600;\n      text-align: right;\n      overflow: hidden;\n      text-overflow: ellipsis;\n      white-space: nowrap;\n    }\n    .field-group {\n      margin-top: 12px;\n      display: flex;\n      flex-direction: column;\n      gap: 10px;\n    }\n    .input-wrap {\n      display: flex;\n      flex-direction: column;\n      gap: 5px;\n    }\n    .input-label {\n      font-size: 11.5px;\n      font-weight: 600;\n      color: var(--text-secondary);\n      letter-spacing: 0.01em;\n    }\n    input {\n      width: 100%;\n      padding: 11px 12px;\n      border-radius: 11px;\n      border: 1px solid var(--border-strong);\n      background: var(--surface-elevated);\n      color: var(--text);\n      font-family: \'Inter\', sans-serif;\n      font-size: 13.5px;\n      line-height: 1.35;\n      outline: none;\n    }\n    input:focus {\n      border-color: var(--accent);\n    }\n    .btn {\n      display: inline-flex;\n      align-items: center;\n      justify-content: center;\n      gap: 6px;\n      border: none;\n      border-radius: 11px;\n      padding: 11px 14px;\n      font-family: \'Inter\', sans-serif;\n      font-size: 13px;\n      font-weight: 600;\n      cursor: pointer;\n      white-space: nowrap;\n      line-height: 1.2;\n    }\n    .btn-primary {\n      width: 100%;\n      background: var(--primary);\n      color: var(--primary-text);\n      margin-top: 4px;\n    }\n    .btn-sm {\n      padding: 7px 11px;\n      font-size: 12px;\n      border-radius: 9px;\n    }\n    .btn-blue {\n      background: var(--accent);\n      color: #ffffff;\n    }\n    .btn-green {\n      background: var(--success);\n      color: #ffffff;\n    }\n    .btn-red {\n      background: var(--danger);\n      color: #ffffff;\n    }\n    .acc-item {\n      display: flex;\n      align-items: center;\n      justify-content: space-between;\n      gap: 10px;\n      padding: 10px 12px;\n      border-radius: 12px;\n      background: var(--surface-elevated);\n      border: 1px solid var(--border);\n      margin-top: 8px;\n    }\n    .acc-meta {\n      min-width: 0;\n      flex: 1;\n    }\n    .acc-name {\n      font-weight: 600;\n      font-size: 13px;\n      line-height: 1.35;\n      overflow: hidden;\n      text-overflow: ellipsis;\n      white-space: nowrap;\n    }\n    .acc-sub {\n      color: var(--text-secondary);\n      font-size: 11.5px;\n      line-height: 1.3;\n      margin-top: 2px;\n      overflow: hidden;\n      text-overflow: ellipsis;\n      white-space: nowrap;\n    }\n    .subtabs {\n      display: flex;\n      gap: 6px;\n      padding: 4px;\n      border-radius: 12px;\n      background: var(--surface);\n      border: 1px solid var(--border);\n    }\n    .subtab-btn {\n      flex: 1;\n      padding: 8px 10px;\n      border-radius: 9px;\n      border: none;\n      background: transparent;\n      color: var(--text-secondary);\n      font-family: \'Inter\', sans-serif;\n      font-weight: 600;\n      font-size: 12.5px;\n      line-height: 1.2;\n      cursor: pointer;\n      white-space: nowrap;\n    }\n    .subtab-btn.active {\n      background: var(--primary);\n      color: var(--primary-text);\n    }\n    .modal-backdrop {\n      display: none;\n      position: fixed;\n      inset: 0;\n      background: rgba(0, 0, 0, 0.72);\n      backdrop-filter: blur(4px);\n      z-index: 60;\n      align-items: center;\n      justify-content: center;\n      padding: 16px;\n    }\n    .modal-backdrop.open {\n      display: flex;\n    }\n    .bottom-nav {\n      flex-shrink: 0;\n      display: grid;\n      grid-template-columns: repeat(3, 1fr);\n      gap: 8px;\n      padding: 10px 14px;\n      background: var(--surface);\n      border-top: 1px solid var(--border);\n    }\n    .nav-btn {\n      padding: 10px 8px;\n      border-radius: 11px;\n      border: 1px solid var(--border);\n      background: var(--surface-elevated);\n      color: var(--text-secondary);\n      font-family: \'Inter\', sans-serif;\n      font-weight: 600;\n      font-size: 12.5px;\n      line-height: 1.2;\n      cursor: pointer;\n      white-space: nowrap;\n    }\n    .nav-btn.active {\n      background: var(--primary);\n      color: var(--primary-text);\n      border-color: var(--primary);\n    }\n    .hidden {\n      display: none;\n    }\n    .wallet-box {\n      margin-top: 10px;\n      padding: 10px 12px;\n      border-radius: 12px;\n      background: var(--surface-elevated);\n      border: 1px solid var(--border);\n    }\n  </style>\n</head>\n<body>\n  <div class="app-shell" onclick="closeAccountDropdown()">\n    <header class="topbar">\n      <div class="brand-group">\n        <div\n          id="carLogoTrigger"\n          class="car-logo-trigger"\n          title="GBX Uber Pro"\n          aria-label="GBX Uber Pro Vehicle Icon"\n        >\n          <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">\n            <path d="M5 17h14v-5l-2.2-5.2A2 2 0 0 0 14.96 5.5H9.04a2 2 0 0 0-1.84 1.3L5 12v5z" />\n            <circle cx="7.5" cy="17.5" r="1.75" />\n            <circle cx="16.5" cy="17.5" r="1.75" />\n            <path d="M5 12h14" />\n          </svg>\n        </div>\n        <span class="brand-title">GBX Uber Pro</span>\n      </div>\n\n      <div class="top-controls" onclick="event.stopPropagation()">\n        <div class="account-switcher-wrap">\n          <button id="accountPillBtn" class="account-pill-btn" type="button" onclick="toggleAccountDropdown()">\n            <span id="topAccountBadge" class="account-pill-label">No Account</span>\n            <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round">\n              <polyline points="6 9 12 15 18 9"></polyline>\n            </svg>\n          </button>\n          <div id="accountDropdownMenu" class="account-dropdown">\n            <div class="dropdown-header">Switch Account</div>\n            <div id="accountDropdownList"></div>\n          </div>\n        </div>\n\n        <button id="themeToggleBtn" class="icon-circle-btn" type="button" onclick="toggleTheme()" aria-label="Toggle Theme">\n          <svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">\n            <path d="M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z"></path>\n          </svg>\n        </button>\n\n        <button id="uberProfileBtn" class="avatar-circle-btn" type="button" onclick="openUberProfile()" disabled aria-label="Account Profile">\n          <span id="profileAvatarInitials">U</span>\n        </button>\n      </div>\n    </header>\n\n    <main class="container">\n      <section id="tab-uber">\n        <div class="card">\n          <div class="section-header">\n            <h2 class="title">Ride Dispatch</h2>\n          </div>\n          <div class="kv-row">\n            <span class="kv-label">Active Session</span>\n            <span id="uberActiveAccountText" class="kv-val mono">No Account</span>\n          </div>\n          <div class="field-group">\n            <div class="input-wrap">\n              <label class="input-label" for="pickupInput">Pickup Location</label>\n              <input id="pickupInput" type="text" placeholder="Enter pickup address or landmark" />\n            </div>\n            <div class="input-wrap">\n              <label class="input-label" for="dropInput">Drop-off Location</label>\n              <input id="dropInput" type="text" placeholder="Enter destination address" />\n            </div>\n            <button class="btn btn-primary" type="button" onclick="saveRideDraft()">Update Route Draft</button>\n          </div>\n          <div id="rideActionResult" class="muted" style="margin-top: 8px;"></div>\n        </div>\n      </section>\n\n      <section id="tab-ride" class="hidden">\n        <div class="subtabs">\n          <button id="subtab-this" class="subtab-btn active" type="button" onclick="switchRideSubtab(\'this\')">This Account</button>\n          <button id="subtab-all" class="subtab-btn" type="button" onclick="switchRideSubtab(\'all\')">All Accounts</button>\n        </div>\n        <div id="rideListBox" class="card">\n          <h2 class="title">Completed Rides</h2>\n          <div class="muted">Loading completed rides...</div>\n        </div>\n      </section>\n\n      <section id="tab-account" class="hidden">\n        <div class="card">\n          <div class="section-header">\n            <h2 class="title">Telegram Identity</h2>\n          </div>\n          <div id="tgProfileBox" class="muted">Loading Telegram profile...</div>\n        </div>\n        <div class="card">\n          <div class="section-header">\n            <h2 class="title">Saved Accounts</h2>\n          </div>\n          <div id="yourAccountsBox" class="muted">Loading saved accounts...</div>\n        </div>\n      </section>\n    </main>\n\n    <div id="uberProfileModal" class="modal-backdrop" onclick="closeUberProfile()">\n      <div class="card" style="width: 100%; max-width: 390px;" onclick="event.stopPropagation()">\n        <div class="section-header">\n          <h2 class="title">Uber Account Profile</h2>\n          <button class="btn btn-sm btn-red" type="button" onclick="closeUberProfile()">Close</button>\n        </div>\n        <div id="uberProfileBody" class="muted"></div>\n      </div>\n    </div>\n\n    <div id="hiddenPasskeyModal" class="modal-backdrop" onclick="closeHiddenPasskeyModal()">\n      <div class="card" style="width: 100%; max-width: 390px;" onclick="event.stopPropagation()">\n        <div class="section-header">\n          <h2 class="title">Device Passkey Verification</h2>\n          <button class="btn btn-sm btn-red" type="button" onclick="closeHiddenPasskeyModal()">Close</button>\n        </div>\n        <p class="muted" style="margin: 0 0 12px 0;">\n          Authenticate using your device biometric or passkey credential.\n        </p>\n        <div style="display: flex; gap: 8px;">\n          <button id="pkRegisterBtn" class="btn btn-sm btn-blue" style="flex: 1;" type="button" onclick="registerPasskey()">Register</button>\n          <button id="pkVerifyBtn" class="btn btn-sm btn-green" style="flex: 1;" type="button" onclick="verifyPasskey()" disabled>Verify</button>\n        </div>\n        <div id="pkStatusText" class="muted mono" style="margin-top: 10px;">Ready</div>\n      </div>\n    </div>\n\n    <nav class="bottom-nav">\n      <button id="nav-uber" class="nav-btn active" type="button" onclick="switchTab(\'uber\')">Ride</button>\n      <button id="nav-ride" class="nav-btn" type="button" onclick="switchTab(\'ride\')">My Rides</button>\n      <button id="nav-account" class="nav-btn" type="button" onclick="switchTab(\'account\')">Account</button>\n    </nav>\n  </div>\n\n  <script>\n    const tg = window.Telegram && window.Telegram.WebApp ? window.Telegram.WebApp : null;\n    if (tg) { tg.ready(); tg.expand(); }\n\n    let APP_STATE = {\n      telegram_user: {},\n      active_accounts: [],\n      selected_account: null,\n      ride_history: [],\n      mini_web_theme: "dark"\n    };\n    let currentRideSubtab = "this";\n    let storedPasskeyId = null;\n\n    (function bindCarLongPress() {\n      const carEl = document.getElementById("carLogoTrigger");\n      if (!carEl) return;\n      let pressTimer = null;\n\n      const startPress = () => {\n        clearTimeout(pressTimer);\n        pressTimer = setTimeout(() => {\n          openHiddenPasskeyModal();\n        }, 800);\n      };\n      const cancelPress = () => {\n        clearTimeout(pressTimer);\n      };\n\n      carEl.addEventListener("touchstart", startPress, { passive: true });\n      carEl.addEventListener("touchend", cancelPress);\n      carEl.addEventListener("touchmove", cancelPress);\n      carEl.addEventListener("mousedown", startPress);\n      carEl.addEventListener("mouseup", cancelPress);\n      carEl.addEventListener("mouseleave", cancelPress);\n    })();\n\n    function openHiddenPasskeyModal() {\n      syncStoredPasskeyState();\n      document.getElementById("hiddenPasskeyModal").classList.add("open");\n    }\n\n    function closeHiddenPasskeyModal() {\n      document.getElementById("hiddenPasskeyModal").classList.remove("open");\n    }\n\n    function getPasskeyStorageKey() {\n      const acc = APP_STATE.selected_account;\n      const u = APP_STATE.telegram_user || {};\n      const email = (acc && acc.email) || (u.id ? `user_${u.id}@telegram.local` : "user@telegram.local");\n      return `webauthn_cred_${encodeURIComponent(email.trim().toLowerCase())}`;\n    }\n\n    function randomBytes(len) {\n      const arr = new Uint8Array(len);\n      crypto.getRandomValues(arr);\n      return arr;\n    }\n\n    function toBase64Url(buf) {\n      const bytes = new Uint8Array(buf);\n      let binary = "";\n      for (let i = 0; i < bytes.length; i++) binary += String.fromCharCode(bytes[i]);\n      return btoa(binary).replace(/\\+/g, "-").replace(/\\//g, "_").replace(/=+$/, "");\n    }\n\n    function syncStoredPasskeyState() {\n      const saved = localStorage.getItem(getPasskeyStorageKey());\n      storedPasskeyId = saved || null;\n      const verifyBtn = document.getElementById("pkVerifyBtn");\n      if (verifyBtn) verifyBtn.disabled = !storedPasskeyId;\n    }\n\n    function sendPasskeyPayload(payload) {\n      if (tg && tg.initDataUnsafe && tg.initDataUnsafe.user) {\n        tg.sendData(JSON.stringify(payload));\n      }\n    }\n\n    async function registerPasskey() {\n      const statusEl = document.getElementById("pkStatusText");\n      try {\n        const acc = APP_STATE.selected_account;\n        const u = APP_STATE.telegram_user || {};\n        const userEmail = (acc && acc.email) || (u.id ? `user_${u.id}@telegram.local` : "user@telegram.local");\n        const userName = (acc && acc.account_name) || u.first_name || "Telegram User";\n\n        const credential = await navigator.credentials.create({\n          publicKey: {\n            challenge: randomBytes(32),\n            rp: { name: "GBX Uber Pro", id: window.location.hostname },\n            user: { id: randomBytes(16), name: userEmail, displayName: userName },\n            pubKeyCredParams: [{ alg: -7, type: "public-key" }, { alg: -257, type: "public-key" }],\n            authenticatorSelection: { userVerification: "required" },\n            timeout: 60000\n          }\n        });\n\n        const rawIdB64 = toBase64Url(credential.rawId);\n        storedPasskeyId = rawIdB64;\n        localStorage.setItem(getPasskeyStorageKey(), rawIdB64);\n        syncStoredPasskeyState();\n\n        const payload = {\n          action: "passkey_registered",\n          email: userEmail,\n          name: userName,\n          id: credential.id,\n          type: credential.type,\n          clientDataJSON_b64url: toBase64Url(credential.response.clientDataJSON),\n          attestationObject_b64url: toBase64Url(credential.response.attestationObject)\n        };\n        statusEl.textContent = "Registered: " + credential.id;\n        sendPasskeyPayload(payload);\n      } catch (err) {\n        statusEl.textContent = "Error: " + (err && err.message ? err.message : "Failed");\n      }\n    }\n\n    async function verifyPasskey() {\n      const statusEl = document.getElementById("pkStatusText");\n      try {\n        if (!storedPasskeyId) return;\n        const acc = APP_STATE.selected_account;\n        const u = APP_STATE.telegram_user || {};\n        const userEmail = (acc && acc.email) || (u.id ? `user_${u.id}@telegram.local` : "user@telegram.local");\n        const userName = (acc && acc.account_name) || u.first_name || "Telegram User";\n        const pad = "=".repeat((4 - (storedPasskeyId.length % 4)) % 4);\n        const rawIdBytes = Uint8Array.from(\n          atob((storedPasskeyId + pad).replace(/-/g, "+").replace(/_/g, "/")),\n          (c) => c.charCodeAt(0)\n        );\n\n        const assertion = await navigator.credentials.get({\n          publicKey: {\n            challenge: randomBytes(32),\n            rpId: window.location.hostname,\n            allowCredentials: [{ id: rawIdBytes, type: "public-key" }],\n            userVerification: "required",\n            timeout: 60000\n          }\n        });\n\n        const payload = {\n          action: "passkey_verified",\n          email: userEmail,\n          name: userName,\n          id: assertion.id,\n          type: assertion.type,\n          clientDataJSON_b64url: toBase64Url(assertion.response.clientDataJSON),\n          authenticatorData_b64url: toBase64Url(assertion.response.authenticatorData),\n          signature_b64url: toBase64Url(assertion.response.signature)\n        };\n        statusEl.textContent = "Verified: " + assertion.id;\n        sendPasskeyPayload(payload);\n      } catch (err) {\n        statusEl.textContent = "Error: " + (err && err.message ? err.message : "Failed");\n      }\n    }\n\n    function applyTheme(theme) {\n      const t = theme === "light" ? "light" : "dark";\n      document.documentElement.setAttribute("data-theme", t);\n      APP_STATE.mini_web_theme = t;\n    }\n\n    async function toggleTheme() {\n      const nextTheme = APP_STATE.mini_web_theme === "dark" ? "light" : "dark";\n      applyTheme(nextTheme);\n      await apiCall("/api/miniweb/theme", { theme: nextTheme });\n    }\n\n    function getInitData() {\n      return tg && tg.initData ? tg.initData : "";\n    }\n\n    async function apiCall(path, body = {}) {\n      const payload = Object.assign({}, body, { init_data: getInitData() });\n      const res = await fetch(path, {\n        method: "POST",\n        headers: { "Content-Type": "application/json" },\n        body: JSON.stringify(payload)\n      });\n      return await res.json();\n    }\n\n    function toggleAccountDropdown() {\n      const menu = document.getElementById("accountDropdownMenu");\n      menu.classList.toggle("open");\n    }\n\n    function closeAccountDropdown() {\n      const menu = document.getElementById("accountDropdownMenu");\n      if (menu) menu.classList.remove("open");\n    }\n\n    function switchTab(tabName) {\n      ["uber", "ride", "account"].forEach((t) => {\n        document.getElementById("tab-" + t).classList.toggle("hidden", t !== tabName);\n        document.getElementById("nav-" + t).classList.toggle("active", t === tabName);\n      });\n      renderAll();\n    }\n\n    function switchRideSubtab(sub) {\n      currentRideSubtab = sub;\n      document.getElementById("subtab-this").classList.toggle("active", sub === "this");\n      document.getElementById("subtab-all").classList.toggle("active", sub === "all");\n      renderRides();\n    }\n\n    function openUberProfile() {\n      const acc = APP_STATE.selected_account;\n      if (!acc) return;\n      const fullName = ((acc.first_name || "") + " " + (acc.last_name || "")).trim() || acc.account_name || "Uber User";\n      const balance = acc.wallet_balance || "N/A";\n      document.getElementById("uberProfileBody").innerHTML = `\n        <div class="kv-row"><span class="kv-label">Name</span><span class="kv-val">${fullName}</span></div>\n        <div class="kv-row"><span class="kv-label">Email</span><span class="kv-val">${acc.email || "-"}</span></div>\n        <div class="kv-row"><span class="kv-label">Account ID</span><span class="kv-val mono">${acc.account_id || "-"}</span></div>\n        <div class="wallet-box"><div class="kv-row"><span class="kv-label">Wallet Balance</span><span class="kv-val mono">${balance}</span></div></div>\n      `;\n      document.getElementById("uberProfileModal").classList.add("open");\n    }\n\n    function closeUberProfile() {\n      document.getElementById("uberProfileModal").classList.remove("open");\n    }\n\n    function renderHeader() {\n      const acc = APP_STATE.selected_account;\n      const list = APP_STATE.active_accounts || [];\n      const badge = document.getElementById("topAccountBadge");\n      const profileBtn = document.getElementById("uberProfileBtn");\n      const initialsEl = document.getElementById("profileAvatarInitials");\n      const activeText = document.getElementById("uberActiveAccountText");\n      const dropdownList = document.getElementById("accountDropdownList");\n\n      if (acc) {\n        const label = acc.email || acc.account_name || acc.account_id;\n        const nameSource = (acc.first_name || acc.account_name || acc.email || "U").trim();\n        badge.textContent = label;\n        activeText.textContent = label;\n        initialsEl.textContent = nameSource.charAt(0).toUpperCase();\n        profileBtn.disabled = false;\n      } else {\n        badge.textContent = "No Account";\n        activeText.textContent = "No Account";\n        initialsEl.textContent = "U";\n        profileBtn.disabled = true;\n      }\n\n      if (!list.length) {\n        dropdownList.innerHTML = `<div class="muted" style="padding: 8px 10px;">No saved accounts</div>`;\n      } else {\n        const selId = acc ? acc.account_id : null;\n        dropdownList.innerHTML = list.map((item) => {\n          const isCurrent = item.account_id === selId;\n          const title = item.account_name || item.email || item.account_id;\n          return `\n            <button class="dropdown-item" type="button" onclick="selectAccount(\'${item.account_id}\'); closeAccountDropdown();">\n              <div class="dropdown-item-info">\n                <div class="dropdown-item-title">${title}</div>\n                <div class="dropdown-item-sub">${item.email || item.account_id}</div>\n              </div>\n              ${isCurrent ? \'<span class="active-dot"></span>\' : \'\'}\n            </button>\n          `;\n        }).join("");\n      }\n    }\n\n    function renderAccountTab() {\n      const u = APP_STATE.telegram_user || {};\n      document.getElementById("tgProfileBox").innerHTML = `\n        <div class="kv-row"><span class="kv-label">User ID</span><span class="kv-val mono">${u.id || "-"}</span></div>\n        <div class="kv-row"><span class="kv-label">Username</span><span class="kv-val">${u.username ? "@" + u.username : "-"}</span></div>\n        <div class="kv-row"><span class="kv-label">First Name</span><span class="kv-val">${u.first_name || "-"}</span></div>\n        <div class="kv-row"><span class="kv-label">Last Name</span><span class="kv-val">${u.last_name || "-"}</span></div>\n        <div class="kv-row"><span class="kv-label">Language</span><span class="kv-val">${u.language_code || "-"}</span></div>\n      `;\n      const list = APP_STATE.active_accounts || [];\n      const box = document.getElementById("yourAccountsBox");\n      if (!list.length) {\n        box.innerHTML = "<div class=\'muted\'>No saved accounts found.</div>";\n        return;\n      }\n      const selId = APP_STATE.selected_account ? APP_STATE.selected_account.account_id : null;\n      box.innerHTML = list.slice(0, 3).map((acc) => {\n        const isCurrent = acc.account_id === selId;\n        const name = acc.account_name || acc.email || acc.account_id;\n        return `\n          <div class="acc-item">\n            <div class="acc-meta">\n              <div class="acc-name">${name}</div>\n              <div class="acc-sub">${acc.email || ""}</div>\n            </div>\n            <button class="btn btn-sm ${isCurrent ? "btn-green" : "btn-blue"}" type="button" onclick="selectAccount(\'${acc.account_id}\')">\n              ${isCurrent ? "Active" : "Switch"}\n            </button>\n          </div>\n        `;\n      }).join("");\n    }\n\n    function renderRides() {\n      const box = document.getElementById("rideListBox");\n      const allRides = (APP_STATE.ride_history || []).filter(\n        (r) => String(r.status || "").toLowerCase() === "completed" || r.completed === true\n      );\n      const selAcc = APP_STATE.selected_account;\n\n      if (currentRideSubtab === "this") {\n        if (!selAcc) {\n          box.innerHTML = "<h2 class=\'title\'>This Account</h2><div class=\'muted\' style=\'margin-top:6px;\'>No account connected.</div>";\n          return;\n        }\n        const filtered = allRides.filter((r) => r.account_id === selAcc.account_id).slice(0, 4);\n        box.innerHTML = `<h2 class="title" style="margin-bottom:8px;">This Account (${selAcc.email || selAcc.account_id})</h2>` +\n          (filtered.length\n            ? filtered.map((r) => `\n                <div class="acc-item">\n                  <div class="acc-meta">\n                    <div class="acc-name mono">Ride ${r.ride_id || "-"}</div>\n                    <div class="acc-sub">${r.pickup || "-"} → ${r.drop || "-"}</div>\n                    <div class="acc-sub">Status: ${r.status || "Completed"}</div>\n                  </div>\n                </div>\n              `).join("")\n            : "<div class=\'muted\'>No completed Uber rides fetched for this account yet.</div>");\n      } else {\n        const items = allRides.slice(0, 4);\n        box.innerHTML = `<h2 class="title" style="margin-bottom:8px;">All Accounts</h2>` +\n          (items.length\n            ? items.map((r) => `\n                <div class="acc-item">\n                  <div class="acc-meta">\n                    <div class="acc-name mono">Ride ${r.ride_id || "-"}</div>\n                    <div class="acc-sub">${r.account_id || "-"} | ${r.email || "-"}</div>\n                    <div class="acc-sub">${r.pickup || "-"} → ${r.drop || "-"}</div>\n                    <div class="acc-sub">Status: ${r.status || "Completed"}</div>\n                  </div>\n                </div>\n              `).join("")\n            : "<div class=\'muted\'>No completed Uber rides recorded across accounts yet.</div>");\n      }\n    }\n\n    function renderAll() {\n      applyTheme(APP_STATE.mini_web_theme);\n      renderHeader();\n      renderAccountTab();\n      renderRides();\n      syncStoredPasskeyState();\n    }\n\n    async function selectAccount(accountId) {\n      const data = await apiCall("/api/miniweb/switch-account", { account_id: accountId });\n      if (data && data.ok && data.state) {\n        APP_STATE = data.state;\n        renderAll();\n      }\n    }\n\n    async function saveRideDraft() {\n      const pickup = document.getElementById("pickupInput").value.trim();\n      const drop = document.getElementById("dropInput").value.trim();\n      const data = await apiCall("/api/miniweb/ride-sync", { pickup, drop });\n      const out = document.getElementById("rideActionResult");\n      if (data && data.ok) {\n        if (data.state) APP_STATE = data.state;\n        renderAll();\n        out.textContent = "Route draft updated (only completed Uber rides appear in My Rides).";\n      } else {\n        out.textContent = (data && data.error) || "Unable to update route draft.";\n      }\n    }\n\n    async function loadBootstrap() {\n      const params = new URLSearchParams(window.location.search);\n      const qAcc = params.get("account_id") || "";\n      const qTab = params.get("tab") || "uber";\n      const data = await apiCall("/api/miniweb/bootstrap", { account_id: qAcc });\n      if (data && data.ok && data.state) {\n        APP_STATE = data.state;\n      } else if (tg && tg.initDataUnsafe && tg.initDataUnsafe.user) {\n        APP_STATE.telegram_user = tg.initDataUnsafe.user;\n      }\n      renderAll();\n      if (["uber", "ride", "account"].includes(qTab)) {\n        switchTab(qTab);\n      }\n    }\n\n    loadBootstrap();\n  </script>\n</body>\n</html>\n'


def _verify_telegram_webapp_init_data(init_data: str, bot_token: str) -> dict | None:
    if not init_data or not bot_token:
        return None
    try:
        pairs = dict(parse_qsl(init_data, keep_blank_values=True))
        received_hash = pairs.pop("hash", None)
        if not received_hash:
            return None
        data_check_string = "\n".join(f"{k}={pairs[k]}" for k in sorted(pairs.keys()))
        secret_key = hmac.new(b"WebAppData", bot_token.encode("utf-8"), hashlib.sha256).digest()
        computed_hash = hmac.new(secret_key, data_check_string.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(computed_hash, received_hash):
            return None
        user_raw = pairs.get("user")
        return json.loads(user_raw) if user_raw else {}
    except Exception:
        return None


def build_mini_web_snapshot(user_id: int, tg_user_override: dict | None = None) -> dict:
    sess = get_user_session(int(user_id))
    selected = get_selected_account(int(user_id))
    tg_info = tg_user_override or {
        "id": int(user_id),
        "first_name": (sess.get("saved_name") or {}).get("first_name", ""),
        "last_name": (sess.get("saved_name") or {}).get("last_name", ""),
    }
    completed_rides = [
        r for r in (sess.get("ride_history") or [])
        if str(r.get("status") or "").strip().lower() == "completed" or r.get("completed") is True
    ]
    return {
        "telegram_user": tg_info,
        "active_accounts": list(sess.get("active_accounts") or []),
        "selected_account": selected,
        "ride_history": completed_rides,
        "mini_web_theme": sess.get("mini_web_theme") or "dark",
    }


def start_mini_web_server(bot_token: str, host: str = "0.0.0.0", port: int = 8080):
    class MiniWebHandler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def _send_json(self, payload: dict, status_code: int = 200):
            raw = json.dumps(payload).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _send_html(self, html_str: str, status_code: int = 200):
            raw = html_str.encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _resolve_user(self, body: dict) -> tuple[int | None, dict | None]:
            init_data = str(body.get("init_data") or "")
            verified_user = _verify_telegram_webapp_init_data(init_data, bot_token)
            if isinstance(verified_user, dict) and verified_user.get("id"):
                return int(verified_user["id"]), verified_user
            fallback_uid = body.get("user_id")
            if str(fallback_uid or "").isdigit():
                return int(fallback_uid), None
            return None, None

        def _get_origin_base(self) -> str:
            env_base = os.getenv("MINI_WEB_BASE_URL", "").strip().rstrip("/")
            if env_base:
                return env_base
            host_hdr = self.headers.get("Host") or f"{host}:{port}"
            scheme = self.headers.get("X-Forwarded-Proto") or "http"
            return f"{scheme}://{host_hdr}".rstrip("/")

        def do_GET(self):
            clean_path = self.path.split("?", 1)[0]
            if clean_path.startswith("/verify/"):
                task_id = clean_path.split("/verify/", 1)[1].strip("/")
                task = _refresh_handoff_task_status(task_id)
                if not task:
                    self._send_json({"detail": "Invalid task_id"}, 404)
                    return
                if task["status"] != "pending":
                    self._send_html(
                        f"<h3>Task {task['status'].upper()}</h3><p>This verification link is no longer active.</p>",
                        410,
                    )
                    return
                self._send_html(
                    _build_handoff_verify_html(task_id, task["challenge"], PASSKEY_RP_ID),
                    200,
                )
                return

            if clean_path.startswith("/task-status/"):
                task_id = clean_path.split("/task-status/", 1)[1].strip("/")
                code, res_body = get_passkey_handoff_task_status(task_id)
                self._send_json(res_body, code)
                return

            if clean_path in {"/", "/gbx-uber-pro", "/get-ride", "/u-wallet", "/create-account"}:
                if os.path.exists("index.html"):
                    try:
                        with open("index.html", "r", encoding="utf-8") as f:
                            self._send_html(f.read())
                            return
                    except Exception:
                        pass
                self._send_html(GBX_MINI_WEB_HTML)
                return
            if clean_path in {"/passkey", "/passkey.html"}:
                if os.path.exists("passkey.html"):
                    try:
                        with open("passkey.html", "r", encoding="utf-8") as f:
                            self._send_html(f.read())
                            return
                    except Exception:
                        pass
                self._send_html(PASSKEY_WEB_HTML)
                return
            self._send_json({"ok": False, "error": "Not found"}, 404)

        def do_POST(self):
            length = int(self.headers.get("Content-Length", "0") or "0")
            raw_body = self.rfile.read(length) if length > 0 else b"{}"
            try:
                body = json.loads(raw_body.decode("utf-8")) if raw_body else {}
            except ValueError:
                self._send_json({"ok": False, "error": "Invalid JSON"}, 400)
                return

            clean_path = self.path.split("?", 1)[0]

            if clean_path == "/create-task":
                created = create_passkey_handoff_task(
                    origin_base=self._get_origin_base(),
                    user_id=body.get("user_id") if str(body.get("user_id") or "").isdigit() else None,
                    email=str(body.get("email") or ""),
                    name=str(body.get("name") or ""),
                )
                self._send_json(created, 200)
                return

            if clean_path == "/complete-task":
                incoming_cookies = self.headers.get("cookie")
                code, res_body = complete_passkey_handoff_task(body, incoming_cookies=incoming_cookies)
                self._send_json(res_body, code)
                return

            uid, tg_user = self._resolve_user(body)
            if uid is None:
                self._send_json({"ok": False, "error": "Unauthorized or missing user context"}, 401)
                return

            sess = get_user_session(uid)

            if clean_path == "/api/miniweb/bootstrap":
                req_acc = str(body.get("account_id") or "").strip()
                if req_acc:
                    switch_active_account(uid, req_acc)
                self._send_json({"ok": True, "state": build_mini_web_snapshot(uid, tg_user)})
                return

            if clean_path == "/api/miniweb/switch-account":
                target_acc = str(body.get("account_id") or "").strip()
                switch_active_account(uid, target_acc)
                self._send_json({"ok": True, "state": build_mini_web_snapshot(uid, tg_user)})
                return

            if clean_path == "/api/miniweb/theme":
                theme = "light" if str(body.get("theme")).lower() == "light" else "dark"
                sess["mini_web_theme"] = theme
                persist_uber_user_session(uid, sess)
                self._send_json({"ok": True, "theme": theme})
                return

            if clean_path == "/api/miniweb/ride-sync":
                r_state = dict(sess.get("ride_state") or {})
                if body.get("pickup"):
                    r_state["pickup_location"] = str(body["pickup"]).strip()
                if body.get("drop"):
                    r_state["drop_location"] = str(body["drop"]).strip()
                handle_ride_state_input(
                    state=r_state,
                    step="pickup",
                    value=str(r_state.get("pickup_location") or ""),
                    user_id=uid,
                )
                self._send_json({"ok": True, "state": build_mini_web_snapshot(uid, tg_user)})
                return

            self._send_json({"ok": False, "error": "Unknown endpoint"}, 404)

    server = ThreadingHTTPServer((host, port), MiniWebHandler)
    th = threading.Thread(target=server.serve_forever, daemon=True)
    th.start()
    return server


if __name__ == "__main__":
    bot_token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    if bot_token:
        web_port = int(os.getenv("PORT", os.getenv("MINI_WEB_PORT", "8080")) or "8080")
        start_mini_web_server(bot_token=bot_token, host="0.0.0.0", port=web_port)
        tg_app = create_telegram_bot_application(bot_token)
        tg_app.run_polling(allowed_updates=Update.ALL_TYPES)
    else:
        pw = UberPlaywrightSession(headless=False, spoof_device=True)
        try:
            pw.start()
            res = fetch_wallet_balance_via_new_page(pw, account_id=None, fresh_context=True)
            print(res.get("account_id"), res.get("title"), res.get("balance"), res.get("error"))
        finally:
            pw.close()
