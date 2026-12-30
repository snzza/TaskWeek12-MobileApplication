"""[Materi 10] API CHAT untuk aplikasi Flutter (seperti WhatsApp).

Semua endpoint wajib header:  Authorization: Bearer <Firebase ID Token>

| Method | Endpoint                                  | Fungsi                                 |
|--------|-------------------------------------------|----------------------------------------|
| GET    | /api/me/contacts?search=                  | daftar user yang bisa diajak chat      |
| GET    | /api/me/chats                             | daftar percakapan saya (+ belum dibaca)|
| POST   | /api/me/chats                             | buka / buat chat dengan user lain      |
| GET    | /api/me/chats/<id>/messages               | ambil pesan (?after_id= / ?before_id=) |
| POST   | /api/me/chats/<id>/messages               | kirim pesan                            |
| PATCH  | /api/me/chats/<id>/read                   | tandai sudah dibaca (centang biru)     |
| DELETE | /api/me/chats/<id>/messages/<message_id>  | hapus pesan sendiri ([Latihan B])      |
| POST   | /api/me/chats/<id>/typing                 | "sedang mengetik..." ([Latihan C])     |
| POST   | /api/me/groups                            | buat grup ([Latihan D])                |
| POST   | /api/me/chats/<id>/images                 | kirim gambar, multipart ([Latihan E])  |
| GET    | /api/me/chats/<id>/images/<nama>          | ambil file gambar ([Latihan E])        |
| WS     | /api/me/ws                                | WebSocket, lihat realtime.py ([Latihan F]) |

Cara kerja "real-time":
  1. Pesan disimpan ke MySQL (sumber kebenaran).
  2. Server mengirim push FCM ke HP penerima → aplikasi langsung mengambil pesan baru.
  3. Aplikasi juga mengecek berkala (polling) sebagai cadangan jika push terlambat.
  4. [Latihan F] Selama aplikasi terbuka, event dikirim lewat WebSocket (seketika),
     sehingga polling cukup jarang. FCM tetap dipakai saat aplikasi tertutup.

Status "Online": setiap request aplikasi memperbarui users.last_seen_at
(lihat touch_last_seen). Online = aktif dalam ONLINE_SECONDS terakhir.
"""
import os
import uuid
from datetime import datetime, timedelta

from flask import Blueprint, g, request, send_from_directory
from pymysql.err import IntegrityError

from auth import require_firebase_user
from db import execute, query_all, query_one
from push import push_to_users
from realtime import broadcast
from responses import error, ok

bp = Blueprint("chat_api", __name__, url_prefix="/api/me")

MAX_BODY = 2000          # panjang maksimal satu pesan
DEFAULT_LIMIT = 30       # jumlah pesan per halaman
CONTACT_FIELDS = "id, name, email, nim, prodi, role, photo_url"
DELETED_TEXT = "Pesan ini telah dihapus"   # [Latihan B] pengganti isi pesan yang dihapus
DELETE_WINDOW = timedelta(hours=1)       # [Latihan B] batas waktu menghapus pesan
MAX_TITLE = 100                          # [Latihan D] panjang maksimal nama grup
MAX_IMAGE = 5 * 1024 * 1024              # [Latihan E] ukuran maksimal gambar: 5 MB
UPLOAD_DIR = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "uploads", "chat")
ONLINE_SECONDS = 60      # dianggap "Online" jika aktif dalam 60 detik terakhir
TOUCH_SECONDS = 30       # last_seen_at diperbarui paling sering 1x per 30 detik


def _presence(alias: str = "") -> str:
    """Kolom status online. Dihitung di MySQL (jam server), bukan di HP,
    karena jam HP bisa berbeda dengan jam server."""
    a = f"{alias}." if alias else ""
    return (f"{a}last_seen_at, ({a}last_seen_at IS NOT NULL AND "
            f"{a}last_seen_at >= NOW() - INTERVAL {ONLINE_SECONDS} SECOND) AS is_online")


# ================================================================
#  Status online: dicatat otomatis setelah SETIAP request aplikasi
# ================================================================
@bp.after_app_request
def touch_last_seen(response):
    """Berlaku untuk semua endpoint yang memakai @require_firebase_user (g.user terisi),
    termasuk /api/me/... dari materi 9 — jadi file auth.py tidak perlu diubah."""
    user = g.get("user")
    if user and response.status_code < 400:
        last = user.get("last_seen_at")
        if last is None or (datetime.now() - last).total_seconds() > TOUCH_SECONDS:
            try:
                execute("UPDATE users SET last_seen_at = NOW() WHERE id = %s", (user["id"],))
            except Exception as e:  # kolom belum ada (schema_chat.sql bagian 4 belum dijalankan)
                print(f"[CHAT] Gagal memperbarui last_seen_at: {e}")
    return response


# ================================================================
#  Fungsi bantu
# ================================================================
def _need_login_first():
    return error("User belum terdaftar. Panggil POST /api/me/login terlebih dahulu.", 404)


def _membership(chat_id: int) -> dict | None:
    """Baris conversation_members milik user yang login (None = bukan anggota)."""
    return query_one(
        "SELECT * FROM conversation_members WHERE conversation_id = %s AND user_id = %s",
        (chat_id, g.user["id"]),
    )


def _other_members(chat_id: int) -> list[int]:
    """Id semua anggota chat selain user yang login."""
    return [r["user_id"] for r in query_all(
        "SELECT user_id FROM conversation_members WHERE conversation_id = %s AND user_id <> %s",
        (chat_id, g.user["id"]),
    )]


def _notify(user_ids: list[int], data: dict, **push_options) -> dict:
    """[Latihan F] Beri tahu anggota lain lewat DUA jalur:
    WebSocket (aplikasi sedang terbuka) dan FCM (aplikasi mungkin tertutup)."""
    broadcast(user_ids, data)
    return push_to_users(user_ids, data=data, **push_options)


def _others_progress(chat_id: int) -> tuple[int, int]:
    """Sampai pesan mana SEMUA anggota lain sudah menerima & membaca.
    Untuk chat private hanya ada 1 anggota lain. Untuk grup dipakai MIN
    (centang biru jika semua anggota sudah membaca)."""
    row = query_one(
        "SELECT MIN(last_delivered_message_id) AS delivered, MIN(last_read_message_id) AS read_id "
        "FROM conversation_members WHERE conversation_id = %s AND user_id <> %s",
        (chat_id, g.user["id"]),
    )
    return int(row["delivered"] or 0), int(row["read_id"] or 0)


def _mark_delivered(chat_ids: list[int] | None = None):
    """Saat aplikasi mengambil data, berarti pesan sudah SAMPAI di HP → centang dua."""
    # [Latihan F] chat mana yang punya pesan baru untuk saya → pengirimnya diberi tahu
    pending = query_all(
        "SELECT cm.conversation_id FROM conversation_members cm WHERE cm.user_id = %s "
        "AND cm.last_delivered_message_id < "
        "(SELECT COALESCE(MAX(m.id), 0) FROM messages m WHERE m.conversation_id = cm.conversation_id)",
        (g.user["id"],),
    )
    changed = [r["conversation_id"] for r in pending if not chat_ids or r["conversation_id"] in chat_ids]
    if not changed:
        return
    sql = (
        "UPDATE conversation_members cm SET cm.last_delivered_message_id = GREATEST("
        "  cm.last_delivered_message_id,"
        "  (SELECT COALESCE(MAX(m.id), 0) FROM messages m WHERE m.conversation_id = cm.conversation_id)"
        ") WHERE cm.user_id = %s"
    )
    params = [g.user["id"]]
    if chat_ids:
        sql += f" AND cm.conversation_id IN ({', '.join(['%s'] * len(chat_ids))})"
        params += chat_ids
    execute(sql, params)
    for chat_id in changed:
        broadcast(_other_members(chat_id), {"type": "chat_delivered", "chat_id": chat_id})


def _clean_person(row: dict, with_phone: bool = False) -> dict:
    """Data user untuk aplikasi chat (+ status online)."""
    keys = ["id", "name", "email", "nim", "prodi", "role", "photo_url", "last_seen_at"]
    if with_phone:
        keys.append("phone")  # hanya untuk lawan bicara, tidak di daftar kontak
    person = {k: row.get(k) for k in keys}
    person["is_online"] = bool(row.get("is_online"))
    return person


def _peer_of(chat_id: int) -> dict | None:
    """Lawan bicara di chat PRIVATE (None untuk grup)."""
    row = query_one(
        f"SELECT u.{CONTACT_FIELDS.replace(', ', ', u.')}, u.phone, {_presence('u')} "
        "FROM conversation_members cm JOIN users u ON u.id = cm.user_id "
        "JOIN conversations c ON c.id = cm.conversation_id "
        "WHERE cm.conversation_id = %s AND cm.user_id <> %s AND c.type = 'private'",
        (chat_id, g.user["id"]),
    )
    return _clean_person(row, with_phone=True) if row else None


def _clean_message(row: dict) -> dict:
    return {
        "id": row["id"],
        "conversation_id": row["conversation_id"],
        "sender_id": row["sender_id"],
        "sender_name": row.get("sender_name"),
        # [Latihan B] pesan yang dihapus → isinya diganti, siapa pun yang membaca
        "body": DELETED_TEXT if row.get("deleted_at") else row["body"],
        "image_url": None if row.get("deleted_at") else row.get("image_url"),  # [Latihan E]
        "client_id": row["client_id"],
        "created_at": row["created_at"],
        "is_mine": row["sender_id"] == g.user["id"],
        "is_deleted": row.get("deleted_at") is not None,
    }


MESSAGE_SELECT = (
    "SELECT m.id, m.conversation_id, m.sender_id, m.body, m.client_id, m.created_at, m.deleted_at, m.image_url, "
    "COALESCE(u.name, u.email) AS sender_name "
    "FROM messages m JOIN users u ON u.id = m.sender_id "
)


def _load_chats(chat_id: int | None = None, only_with_messages: bool = True) -> list[dict]:
    """Daftar percakapan user yang login, lengkap dengan lawan bicara,
    pesan terakhir, jumlah belum dibaca, dan progres baca anggota lain."""
    where = "me.user_id = %s"
    params: list = [g.user["id"]]
    if chat_id is not None:
        where += " AND c.id = %s"
        params.append(chat_id)
    if only_with_messages:
        # chat kosong tidak ditampilkan (seperti WhatsApp), kecuali grup ([Latihan D]):
        # anggota perlu melihat grupnya walau belum ada pesan
        where += " AND (m.id IS NOT NULL OR c.type = 'group')"

    rows = query_all(
        "SELECT c.id, c.type, c.title, c.created_at, "
        "  m.id AS last_id, m.sender_id AS last_sender_id, m.body AS last_body, "
        "  m.client_id AS last_client_id, m.created_at AS last_created_at, "
        "  m.deleted_at AS last_deleted_at, m.image_url AS last_image_url, "
        "  (SELECT COUNT(*) FROM messages x WHERE x.conversation_id = c.id "
        "     AND x.id > me.last_read_message_id AND x.sender_id <> me.user_id) AS unread_count "
        "FROM conversation_members me "
        "JOIN conversations c ON c.id = me.conversation_id "
        "LEFT JOIN messages m ON m.id = (SELECT MAX(id) FROM messages WHERE conversation_id = c.id) "
        f"WHERE {where} "
        "ORDER BY COALESCE(m.created_at, c.created_at) DESC, c.id DESC",
        params,
    )
    if not rows:
        return []

    # Anggota LAIN dari semua percakapan di atas — cukup satu query
    ids = [r["id"] for r in rows]
    members = query_all(
        f"SELECT cm.conversation_id, cm.last_delivered_message_id, cm.last_read_message_id, "
        f"  u.{CONTACT_FIELDS.replace(', ', ', u.')}, u.phone, {_presence('u')} "
        f"FROM conversation_members cm JOIN users u ON u.id = cm.user_id "
        f"WHERE cm.conversation_id IN ({', '.join(['%s'] * len(ids))}) AND cm.user_id <> %s",
        [*ids, g.user["id"]],
    )
    by_chat: dict[int, list[dict]] = {}
    for mem in members:
        by_chat.setdefault(mem["conversation_id"], []).append(mem)

    result = []
    for r in rows:
        others = by_chat.get(r["id"], [])
        peer = None
        if r["type"] == "private" and others:
            peer = _clean_person(others[0], with_phone=True)
        title = r["title"] or (peer and (peer["name"] or peer["email"])) or "Chat"
        last_message = None
        if r["last_id"]:
            last_message = {
                "id": r["last_id"],
                "conversation_id": r["id"],
                "sender_id": r["last_sender_id"],
                "body": DELETED_TEXT if r["last_deleted_at"] else r["last_body"],
                "image_url": None if r["last_deleted_at"] else r["last_image_url"],
                "client_id": r["last_client_id"],
                "created_at": r["last_created_at"],
                "is_mine": r["last_sender_id"] == g.user["id"],
                "is_deleted": r["last_deleted_at"] is not None,
            }
        result.append({
            "id": r["id"],
            "type": r["type"],
            "title": title,
            "peer": peer,
            "member_count": len(others) + 1,
            "last_message": last_message,
            "unread_count": int(r["unread_count"]),
            "delivered_up_to": min((o["last_delivered_message_id"] for o in others), default=0),
            "read_up_to": min((o["last_read_message_id"] for o in others), default=0),
        })
    return result


# ================================================================
#  1. KONTAK
# ================================================================
@bp.get("/contacts")
@require_firebase_user
def contacts():
    """Semua user aktif selain diri sendiri. ?search= mencari nama / email / NIM."""
    if g.user is None:
        return _need_login_first()
    search = request.args.get("search", "").strip()
    sql = f"SELECT {CONTACT_FIELDS}, {_presence()} FROM users WHERE is_active = 1 AND id <> %s"
    params: list = [g.user["id"]]
    if search:
        sql += " AND (name LIKE %s OR email LIKE %s OR nim LIKE %s)"
        like = f"%{search}%"
        params += [like, like, like]
    sql += " ORDER BY COALESCE(name, email) LIMIT 50"
    return ok([_clean_person(r) for r in query_all(sql, params)])


# ================================================================
#  2. DAFTAR PERCAKAPAN
# ================================================================
@bp.get("/chats")
@require_firebase_user
def list_chats():
    if g.user is None:
        return _need_login_first()
    _mark_delivered()  # semua pesan yang terlihat di daftar → sudah sampai
    chats = _load_chats()
    total_unread = sum(c["unread_count"] for c in chats)
    return ok(chats, total_unread=total_unread)


@bp.post("/chats")
@require_firebase_user
def open_chat():
    """Body: {"user_id": 7}. Membuka chat private dengan user 7.
    Jika sudah pernah ada → 200 (chat lama), jika belum → 201 (chat baru)."""
    if g.user is None:
        return _need_login_first()
    body = request.get_json(silent=True) or {}
    other_id = body.get("user_id")
    if not isinstance(other_id, int):
        return error("Data tidak valid", 422, {"user_id": "Wajib angka (id user)"})
    if other_id == g.user["id"]:
        return error("Data tidak valid", 422, {"user_id": "Tidak bisa chat dengan diri sendiri"})
    other = query_one("SELECT id FROM users WHERE id = %s AND is_active = 1", (other_id,))
    if other is None:
        return error("User tujuan tidak ditemukan", 404)

    a, b = sorted([g.user["id"], other_id])
    key = f"{a}-{b}"
    existing = query_one("SELECT id FROM conversations WHERE private_key = %s", (key,))
    status, message = 200, "Chat sudah ada"
    if existing:
        chat_id = existing["id"]
    else:
        try:
            chat_id = execute(
                "INSERT INTO conversations (type, private_key, created_by) VALUES ('private', %s, %s)",
                (key, g.user["id"]),
            )
            execute(
                "INSERT INTO conversation_members (conversation_id, user_id) VALUES (%s, %s), (%s, %s)",
                (chat_id, a, chat_id, b),
            )
            status, message = 201, "Chat baru dibuat"
        except IntegrityError:
            # Dua orang membuka chat bersamaan → pakai yang sudah dibuat duluan
            chat_id = query_one("SELECT id FROM conversations WHERE private_key = %s", (key,))["id"]

    chat = _load_chats(chat_id, only_with_messages=False)[0]
    return ok(chat, message, status)


# ================================================================
#  3. PESAN
# ================================================================
@bp.get("/chats/<int:chat_id>/messages")
@require_firebase_user
def get_messages(chat_id):
    """Query parameter (pilih salah satu):
    (kosong)       → pesan TERBARU (saat ruang chat dibuka)
    ?after_id=120  → pesan SETELAH id 120 (pesan baru, dipakai polling)
    ?before_id=80  → pesan SEBELUM id 80 (scroll ke atas, pesan lama)
    ?limit=30      → jumlah maksimal (default 30, maks 100)
    """
    if g.user is None:
        return _need_login_first()
    if _membership(chat_id) is None:
        return error("Chat tidak ditemukan", 404)

    limit = min(max(request.args.get("limit", DEFAULT_LIMIT, type=int), 1), 100)
    after_id = request.args.get("after_id", type=int)
    before_id = request.args.get("before_id", type=int)

    if after_id is not None:
        rows = query_all(
            MESSAGE_SELECT + "WHERE m.conversation_id = %s AND m.id > %s ORDER BY m.id ASC LIMIT %s",
            (chat_id, after_id, limit),
        )
    else:
        sql = MESSAGE_SELECT + "WHERE m.conversation_id = %s"
        params: list = [chat_id]
        if before_id is not None:
            sql += " AND m.id < %s"
            params.append(before_id)
        sql += " ORDER BY m.id DESC LIMIT %s"
        params.append(limit)
        rows = list(reversed(query_all(sql, params)))  # tampilkan urut lama → baru

    has_more = after_id is None and len(rows) == limit
    _mark_delivered([chat_id])
    delivered, read_id = _others_progress(chat_id)
    return ok(
        [_clean_message(r) for r in rows],
        delivered_up_to=delivered,
        read_up_to=read_id,
        has_more=has_more,
        peer=_peer_of(chat_id),  # nama, HP, status online → AppBar ruang chat
        **_chat_info(chat_id),
    )


def _chat_info(chat_id: int) -> dict:
    """[Latihan D] Jenis chat + daftar anggota (hanya grup) untuk ruang chat."""
    chat = query_one("SELECT type FROM conversations WHERE id = %s", (chat_id,))
    if chat["type"] != "group":
        return {"type": chat["type"], "members": []}
    members = query_all(
        f"SELECT u.{CONTACT_FIELDS.replace(', ', ', u.')}, {_presence('u')} "
        "FROM conversation_members cm JOIN users u ON u.id = cm.user_id "
        "WHERE cm.conversation_id = %s ORDER BY u.name",
        (chat_id,),
    )
    return {"type": "group", "members": [_clean_person(m) for m in members]}


@bp.post("/chats/<int:chat_id>/messages")
@require_firebase_user
def send_message(chat_id):
    """Body: {"body": "Halo!", "client_id": "a1b2c3"}  (client_id opsional)."""
    if g.user is None:
        return _need_login_first()
    if _membership(chat_id) is None:
        return error("Chat tidak ditemukan", 404)

    data = request.get_json(silent=True) or {}
    text = str(data.get("body", "")).strip()
    client_id = str(data.get("client_id") or "").strip()[:64] or None
    if not text:
        return error("Data tidak valid", 422, {"body": "Pesan tidak boleh kosong"})
    if len(text) > MAX_BODY:
        return error("Data tidak valid", 422, {"body": f"Maksimal {MAX_BODY} karakter"})

    # Pesan yang sama dikirim ulang (retry) → kembalikan yang lama, jangan dobel
    dup = _find_duplicate(client_id)
    if dup:
        return ok(_clean_message(dup), "Pesan sudah pernah diterima")
    return _save_and_notify(chat_id, text, client_id)


def _find_duplicate(client_id: str | None) -> dict | None:
    if not client_id:
        return None
    return query_one(MESSAGE_SELECT + "WHERE m.sender_id = %s AND m.client_id = %s",
                     (g.user["id"], client_id))


def _save_and_notify(chat_id: int, text: str, client_id: str | None, image_url: str | None = None):
    """Simpan pesan (teks atau gambar), lalu beri tahu semua anggota lain."""
    try:
        message_id = execute(
            "INSERT INTO messages (conversation_id, sender_id, body, client_id, image_url) "
            "VALUES (%s, %s, %s, %s, %s)",
            (chat_id, g.user["id"], text, client_id, image_url),
        )
    except IntegrityError:
        _delete_image_file(image_url)  # kalah cepat dari kiriman yang sama → file ini tidak terpakai
        return ok(_clean_message(_find_duplicate(client_id)), "Pesan sudah pernah diterima")

    # Pesan sendiri otomatis dianggap sudah dibaca oleh pengirimnya
    execute(
        "UPDATE conversation_members SET last_read_message_id = %s, last_delivered_message_id = %s "
        "WHERE conversation_id = %s AND user_id = %s",
        (message_id, message_id, chat_id, g.user["id"]),
    )
    message = _clean_message(query_one(MESSAGE_SELECT + "WHERE m.id = %s", (message_id,)))

    # Push ke HP semua anggota lain
    chat = query_one("SELECT type, title FROM conversations WHERE id = %s", (chat_id,))
    receivers = _other_members(chat_id)
    sender_name = message["sender_name"]
    title = sender_name if chat["type"] == "private" else f"{chat['title']}: {sender_name}"
    summary = _notify(
        receivers,
        data={
            "type": "chat",
            "chat_id": chat_id,
            "message_id": message_id,
            "sender_id": g.user["id"],
            "sender_name": sender_name,
            "chat_title": chat["title"] or sender_name,
            "chat_type": chat["type"],  # [Latihan D]
        },
        title=title,
        body=text[:100] or "📷 Foto",  # [Latihan E] gambar tanpa keterangan
        tag=f"chat_{chat_id}",  # notifikasi dari chat yang sama saling menggantikan
    )
    return ok(message, "Pesan terkirim", 201, push=summary)


@bp.patch("/chats/<int:chat_id>/read")
@require_firebase_user
def mark_chat_read(chat_id):
    """Tandai semua pesan di chat ini sudah dibaca (atau sampai last_message_id)."""
    if g.user is None:
        return _need_login_first()
    member = _membership(chat_id)
    if member is None:
        return error("Chat tidak ditemukan", 404)

    body = request.get_json(silent=True) or {}
    max_id = int(query_one(
        "SELECT COALESCE(MAX(id), 0) AS max_id FROM messages WHERE conversation_id = %s", (chat_id,)
    )["max_id"])
    last_id = body.get("last_message_id")
    # Tidak dikirim → baca semua. Dikirim → tidak boleh melebihi pesan terakhir yang ada.
    last_id = min(last_id, max_id) if isinstance(last_id, int) else max_id

    new_read = max(member["last_read_message_id"], last_id)
    if new_read > member["last_read_message_id"]:
        execute(
            "UPDATE conversation_members SET last_read_message_id = %s, "
            "last_delivered_message_id = GREATEST(last_delivered_message_id, %s) WHERE id = %s",
            (new_read, new_read, member["id"]),
        )
        # Beri tahu pengirim agar centangnya berubah biru (push data-only, tidak muncul di HP)
        _notify(
            _other_members(chat_id),
            data={"type": "chat_read", "chat_id": chat_id, "reader_id": g.user["id"],
                  "last_read_message_id": new_read},
            data_only=True,
        )
    return ok({"chat_id": chat_id, "last_read_message_id": new_read}, "Ditandai sudah dibaca")


# ================================================================
#  [Latihan B] HAPUS PESAN
# ================================================================
@bp.delete("/chats/<int:chat_id>/messages/<int:message_id>")
@require_firebase_user
def delete_message(chat_id, message_id):
    """Hapus pesan SENDIRI, maksimal 1 jam setelah dikirim.
    Baris pesan tidak dihapus dari tabel (id tetap dipakai untuk centang & pagination);
    isinya diganti DELETED_TEXT dan deleted_at diisi."""
    if g.user is None:
        return _need_login_first()
    if _membership(chat_id) is None:
        return error("Chat tidak ditemukan", 404)

    row = query_one(MESSAGE_SELECT + "WHERE m.id = %s AND m.conversation_id = %s", (message_id, chat_id))
    if row is None:
        return error("Pesan tidak ditemukan", 404)
    if row["sender_id"] != g.user["id"]:
        return error("Hanya pengirim yang boleh menghapus pesan ini", 403)
    if row["deleted_at"] is not None:
        return ok(_clean_message(row), "Pesan sudah dihapus sebelumnya")
    if datetime.now() - row["created_at"] > DELETE_WINDOW:
        return error("Pesan hanya bisa dihapus maksimal 1 jam setelah dikirim", 403)

    execute("UPDATE messages SET body = %s, image_url = NULL, deleted_at = NOW() WHERE id = %s",
            (DELETED_TEXT, message_id))
    _delete_image_file(row["image_url"])  # [Latihan E] fotonya ikut dihapus dari server
    message = _clean_message(query_one(MESSAGE_SELECT + "WHERE m.id = %s", (message_id,)))

    # Beri tahu HP lawan agar gelembungnya ikut berubah (data-only, tidak muncul di HP)
    _notify(
        _other_members(chat_id),
        data={"type": "chat_deleted", "chat_id": chat_id, "message_id": message_id},
        data_only=True,
    )
    return ok(message, "Pesan dihapus")


# ================================================================
#  [Latihan C] "SEDANG MENGETIK..."
# ================================================================
@bp.post("/chats/<int:chat_id>/typing")
@require_firebase_user
def typing(chat_id):
    """Dipanggil aplikasi (dengan jeda) saat user mengetik. Tidak disimpan ke database,
    hanya diteruskan sebagai push data-only {type: "typing"} ke anggota lain."""
    if g.user is None:
        return _need_login_first()
    if _membership(chat_id) is None:
        return error("Chat tidak ditemukan", 404)

    summary = _notify(
        _other_members(chat_id),
        data={"type": "typing", "chat_id": chat_id, "user_id": g.user["id"],
              "user_name": g.user["name"] or g.user["email"]},  # nama dipakai di grup ([Latihan D])
        data_only=True,
    )
    return ok({"chat_id": chat_id}, "Status mengetik dikirim", push=summary)


# ================================================================
#  [Latihan D] GRUP
# ================================================================
@bp.post("/groups")
@require_firebase_user
def create_group():
    """Body: {"title": "Kelas Mobile A", "user_ids": [2, 3, 5]}
    Pembuat grup otomatis menjadi anggota."""
    if g.user is None:
        return _need_login_first()
    data = request.get_json(silent=True) or {}
    title = str(data.get("title") or "").strip()
    raw_ids = data.get("user_ids")

    errors = {}
    if not title:
        errors["title"] = "Nama grup wajib diisi"
    elif len(title) > MAX_TITLE:
        errors["title"] = f"Maksimal {MAX_TITLE} karakter"
    # type(i) is int: True/False di Python juga dianggap int, jadi harus ditolak
    if not isinstance(raw_ids, list) or not all(type(i) is int for i in raw_ids):
        errors["user_ids"] = "Wajib berupa daftar id user, contoh [2, 3, 5]"
    else:
        user_ids = sorted(set(raw_ids) - {g.user["id"]})
        if not user_ids:
            errors["user_ids"] = "Pilih minimal 1 anggota lain"
    if errors:
        return error("Data tidak valid", 422, errors)

    marks = ", ".join(["%s"] * len(user_ids))
    found = query_all(f"SELECT id FROM users WHERE is_active = 1 AND id IN ({marks})", user_ids)
    if len(found) != len(user_ids):
        return error("Ada user yang tidak ditemukan", 404)

    chat_id = execute(
        "INSERT INTO conversations (type, title, created_by) VALUES ('group', %s, %s)",
        (title, g.user["id"]),
    )
    members = [g.user["id"], *user_ids]
    values = ", ".join(["(%s, %s)"] * len(members))
    execute(f"INSERT INTO conversation_members (conversation_id, user_id) VALUES {values}",
            [x for uid in members for x in (chat_id, uid)])
    broadcast(user_ids, {"type": "group_created", "chat_id": chat_id})
    return ok(_load_chats(chat_id, only_with_messages=False)[0], "Grup dibuat", 201)


# ================================================================
#  [Latihan E] GAMBAR
# ================================================================
def _image_extension(head: bytes) -> str | None:
    """Kenali jenis gambar dari byte awalnya, bukan dari nama file (nama bisa dipalsukan)."""
    if head.startswith(b"\xff\xd8\xff"):
        return "jpg"
    if head.startswith(b"\x89PNG\r\n\x1a\n"):
        return "png"
    if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
        return "webp"
    if head[:6] in (b"GIF87a", b"GIF89a"):
        return "gif"
    return None


def _delete_image_file(image_url: str | None):
    if not image_url:
        return
    try:
        os.remove(os.path.join(UPLOAD_DIR, os.path.basename(image_url)))
    except OSError as e:
        print(f"[CHAT] Gagal menghapus file gambar: {e}")


@bp.post("/chats/<int:chat_id>/images")
@require_firebase_user
def send_image(chat_id):
    """multipart/form-data:  image = file (wajib), body = keterangan, client_id (opsional)."""
    if g.user is None:
        return _need_login_first()
    if _membership(chat_id) is None:
        return error("Chat tidak ditemukan", 404)
    # Tolak sebelum file dibaca (+64 KB untuk pembungkus multipart)
    if (request.content_length or 0) > MAX_IMAGE + 64 * 1024:
        return error("Ukuran gambar maksimal 5 MB", 413)

    text = str(request.form.get("body", "")).strip()
    client_id = str(request.form.get("client_id") or "").strip()[:64] or None
    if len(text) > MAX_BODY:
        return error("Data tidak valid", 422, {"body": f"Maksimal {MAX_BODY} karakter"})
    dup = _find_duplicate(client_id)
    if dup:
        return ok(_clean_message(dup), "Pesan sudah pernah diterima")

    file = request.files.get("image")
    content = file.read(MAX_IMAGE + 1) if file else b""
    if not content:
        return error("Data tidak valid", 422, {"image": "File gambar wajib dikirim"})
    if len(content) > MAX_IMAGE:
        return error("Ukuran gambar maksimal 5 MB", 413)
    ext = _image_extension(content[:12])
    if ext is None:
        return error("Data tidak valid", 422, {"image": "Format harus JPG, PNG, WEBP, atau GIF"})

    name = f"{uuid.uuid4().hex}.{ext}"  # nama acak: tidak menimpa file lain & tidak bisa ditebak
    os.makedirs(UPLOAD_DIR, exist_ok=True)
    with open(os.path.join(UPLOAD_DIR, name), "wb") as f:
        f.write(content)
    return _save_and_notify(chat_id, text, client_id, image_url=f"/me/chats/{chat_id}/images/{name}")


@bp.get("/chats/<int:chat_id>/images/<name>")
@require_firebase_user
def get_image(chat_id, name):
    """File gambar. Wajib token, dan hanya anggota chat yang boleh melihat."""
    if g.user is None:
        return _need_login_first()
    image_url = f"/me/chats/{chat_id}/images/{name}"
    if _membership(chat_id) is None or not query_one(
        "SELECT id FROM messages WHERE conversation_id = %s AND image_url = %s", (chat_id, image_url)
    ):
        return error("Gambar tidak ditemukan", 404)
    return send_from_directory(UPLOAD_DIR, name, max_age=3600)
