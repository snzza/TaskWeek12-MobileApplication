"""[Materi 10 - Latihan F] WebSocket: server memberi tahu aplikasi SEKETIKA,
jadi aplikasi tidak perlu bertanya (polling) setiap 5 detik.

Alamat:  ws://<server>:5000/api/me/ws

Alur:
  1. Aplikasi membuka koneksi, lalu mengirim pesan pertama
       {"type": "auth", "token": "<Firebase ID token>"}
     (token tidak ditaruh di URL, karena URL tercatat di log server).
  2. Server membalas {"type": "ready"} dan menyimpan koneksinya.
  3. Setiap ada kejadian, server mengirim event kecil, contoh:
       {"type": "chat", "chat_id": 5, "message_id": 42}
     Isi pesan TIDAK ikut dikirim; aplikasi mengambilnya lewat API seperti biasa.

Daftar koneksi disimpan di memori satu proses Python. Cukup untuk "python app.py".
Kalau server dijalankan dengan banyak proses, dibutuhkan perantara seperti Redis.
"""
import json
import threading

from flask_sock import Sock
from simple_websocket import ConnectionClosed

import auth
import fcm
from db import close_db, execute, query_all, query_one

sock = Sock()

AUTH_TIMEOUT = 10  # detik menunggu pesan "auth"

_lock = threading.Lock()
_clients: dict[int, set["_Client"]] = {}


class _Client:
    """Satu koneksi. Lock mencegah dua thread menulis bersamaan ke socket yang sama."""

    def __init__(self, ws):
        self.ws = ws
        self.lock = threading.Lock()

    def send(self, text: str):
        with self.lock:
            self.ws.send(text)


def broadcast(user_ids: list[int], event: dict) -> int:
    """Kirim event ke semua koneksi milik user_ids. Mengembalikan jumlah yang terkirim."""
    with _lock:
        targets = [(uid, c) for uid in user_ids for c in _clients.get(uid, ())]
    text = json.dumps(event)
    sent = 0
    for uid, client in targets:
        try:
            client.send(text)
            sent += 1
        except (ConnectionClosed, OSError):
            _remove(uid, client)
    return sent


def _remove(user_id: int, client: _Client):
    with _lock:
        group = _clients.get(user_id)
        if group:
            group.discard(client)
            if not group:
                del _clients[user_id]


def _authenticate(ws) -> int | None:
    """Baca pesan pertama, verifikasi token, kembalikan id user (None = ditolak)."""
    raw = ws.receive(timeout=AUTH_TIMEOUT)
    try:
        data = json.loads(raw or "")
        if data.get("type") != "auth":
            return None
        claims = auth.id_token.verify_firebase_token(
            data.get("token"), auth._google_request,
            audience=fcm.get_project_id(), clock_skew_in_seconds=10,
        )
    except Exception:  # bukan JSON, token palsu, atau token kedaluwarsa
        return None
    user = query_one("SELECT id, is_active FROM users WHERE firebase_uid = %s", (claims["sub"],))
    return user["id"] if user and user["is_active"] else None


@sock.route("/api/me/ws")
def chat_socket(ws):
    user_id = _authenticate(ws)
    if user_id is None:
        ws.close(1008, "Token tidak valid")
        return

    client = _Client(ws)
    with _lock:
        _clients.setdefault(user_id, set()).add(client)
    try:
        # Tersambung = sedang online → lawan chat langsung diberi tahu
        execute("UPDATE users SET last_seen_at = NOW() WHERE id = %s", (user_id,))
        partners = [r["user_id"] for r in query_all(
            "SELECT DISTINCT o.user_id FROM conversation_members me "
            "JOIN conversation_members o ON o.conversation_id = me.conversation_id AND o.user_id <> me.user_id "
            "WHERE me.user_id = %s", (user_id,),
        )]
        close_db()  # koneksi MySQL tidak ditahan selama socket terbuka
        client.send(json.dumps({"type": "ready"}))
        broadcast(partners, {"type": "presence", "user_id": user_id})
        while True:
            ws.receive()  # menunggu sampai aplikasi menutup koneksi
    except ConnectionClosed:
        pass
    finally:
        _remove(user_id, client)
