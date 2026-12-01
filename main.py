import asyncio
import gc
import json
import logging
import os
import re
import time
import aiosqlite
from vkbottle import API
from vkbottle.bot import Bot, Message
from vkbottle.dispatch.views.bot.message import BotMessageView

# --- ПАТЧ ДЛЯ VKBOTTLE: ОЧИСТКА НЕИЗВЕСТНЫХ РАЗМЕРОВ ФОТО ДО ВАЛИДАЦИИ PYDANTIC ---
ALLOWED_PHOTO_SIZES = {
    "s", "m", "x", "o", "p", "q", "r", "k", "l", "y", "z", "c", "w",
    "a", "b", "e", "i", "d", "j", "temp", "h", "g", "n", "f", "max"
}

def _sanitize_vk_object(obj):
    if isinstance(obj, dict):
        if "sizes" in obj and isinstance(obj["sizes"], list):
            obj["sizes"] = [
                sz for sz in obj["sizes"]
                if not isinstance(sz, dict) or sz.get("type") in ALLOWED_PHOTO_SIZES
            ]
        for v in obj.values():
            _sanitize_vk_object(v)
    elif isinstance(obj, list):
        for item in obj:
            _sanitize_vk_object(item)

_orig_get_message = BotMessageView.get_message

@staticmethod
async def _patched_get_message(event, ctx_api, replace_mention):
    _sanitize_vk_object(event)
    return await _orig_get_message(event, ctx_api, replace_mention)

BotMessageView.get_message = _patched_get_message

# --- НАСТРОЙКИ БОТА ---
GROUP_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("GROUP_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")

SUPER_ADMINS = [524426501]
TARGET_PEER_ID = 2000000014      # ID чата (0 = работает везде)
REQUIRED_LIKES = 10              # Сколько последних уникальных постов нужно лайкнуть (макс. 25)
MAX_DB_POSTS = 100               # Лимит записей в базе данных на один чат

DELETE_DELAY = 120               # Удаление обычных ответов бота (120 сек = 2 мин)
PENALTY_DELETE_DELAY = 900       # Удаление уведомлений о нарушениях и банах (900 сек = 15 мин)
CLEANUP_INTERVAL = 10            # Интервал очистки очереди удаления и RAM (сек)

USER_CACHE_TTL = 3600            # Кэш имён пользователей (1 час)
ADMIN_CACHE_TTL = 600            # Кэш списка админов чата (10 минут)

USER_POST_COOLDOWN = 900         # Кулдаун на отправку ссылок от одного автора (15 мин = 900 сек)
SAME_LINK_COOLDOWN = 18000       # Кулдаун на повторную отправку одной и той же ссылки (5 часов = 18000 сек)
BAN_DURATION = 86400             # Длительность мута при повторном нарушении (24 часа = 86400 сек)

UNLIKE_CHECK_INTERVAL = 900      # Фоновая перепроверка снятых лайков каждые 15 мин
GHOST_CHECK_INTERVAL = 1800      # Фоновая проверка "постов-призраков" каждые 30 мин
TOKEN_CHECK_INTERVAL = 86400     # Проверка валидности USER_TOKEN каждые 24 часа

logging.basicConfig(level=logging.WARNING)
logging.getLogger("vkbottle").setLevel(logging.WARNING)
logging.getLogger("aiosqlite").setLevel(logging.WARNING)

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
DB_NAME = "likes_bot.db"

db_conn: aiosqlite.Connection | None = None

user_mention_cache: dict[int, tuple[str, float]] = {}
admin_cache: dict[int, tuple[set[int], float]] = {}
processed_messages: dict[tuple[int, int], float] = {}

FULL_URL_REGEX = re.compile(
    r"(https?://(?:[a-zA-Z0-9-]+\.)?vk\.(?:com|ru)/(wall|photo|clip|video)(-?\d+)_(\d+)[^\s]*)"
)
SHORT_ITEM_REGEX = re.compile(r"(wall|photo|clip|video)(-?\d+)_(\d+)")

TYPE_MAP = {
    "wall": "post",
    "photo": "photo",
    "clip": "video",
    "video": "video",
}


async def api_call_with_retry(coro_factory, retries: int = 3):
    """Тихий режим: 3 попытки при временных сбоях API ВК с паузой 1-2-4 сек."""
    delay = 1.0
    for attempt in range(1, retries + 1):
        try:
            return await coro_factory()
        except Exception as e:
            err_str = str(e).lower()
            is_transient = any(
                k in err_str
                for k in ("too many requests", "internal server error", "timeout", "connection", "502", "503", "504", "error 6", "error 9", "error 10")
            )
            if attempt == retries or not is_transient:
                raise
            await asyncio.sleep(delay)
            delay *= 2


async def check_user_token_validity():
    """Проверяет валидность USER_TOKEN и оповещает супер-админа при сбое."""
    try:
        res = await api_call_with_retry(lambda: user_api.users.get())
        if not res:
            raise RuntimeError("Пустой ответ users.get")
    except Exception as e:
        alert_text = (
            f"🚨 ВНИМАНИЕ (Бот-модератор лайков): USER_TOKEN перестал работать или истёк! "
            f"Ошибка: {e}. Срочно обновите токен в настройках Bothost.ru!"
        )
        for admin_id in SUPER_ADMINS:
            try:
                await bot.api.messages.send(peer_id=admin_id, message=alert_text, random_id=0)
            except Exception as send_err:
                print(f"Не удалось отправить алерт админу {admin_id}: {send_err}")


async def startup_tasks():
    """Инициализация БД, таблиц штрафов/очереди удаления и запуск фоновых задач."""
    global db_conn
    db_conn = await aiosqlite.connect(DB_NAME)
    await db_conn.execute("PRAGMA journal_mode=WAL;")

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS posts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            peer_id INTEGER,
            item_type TEXT,
            owner_id INTEGER,
            item_id INTEGER,
            author_id INTEGER,
            url TEXT,
            created_at REAL DEFAULT 0
        )
    """)
    for col_sql in [
        "ALTER TABLE posts ADD COLUMN item_type TEXT DEFAULT 'post'",
        "ALTER TABLE posts ADD COLUMN created_at REAL DEFAULT 0",
    ]:
        try:
            await db_conn.execute(col_sql)
        except Exception:
            pass

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS delete_queue (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            peer_id INTEGER,
            cmid INTEGER,
            delete_at REAL
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS user_penalties (
            peer_id INTEGER,
            user_id INTEGER,
            unlike_strikes INTEGER DEFAULT 0,
            ghost_strikes INTEGER DEFAULT 0,
            ban_until REAL DEFAULT 0,
            PRIMARY KEY (peer_id, user_id)
        )
    """)

    await db_conn.execute("""
        CREATE TABLE IF NOT EXISTS unlike_checks (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            peer_id INTEGER,
            user_id INTEGER,
            items_json TEXT,
            check_after REAL,
            checked INTEGER DEFAULT 0
        )
    """)

    # Очистка возможных старых дубликатов постов
    await db_conn.execute("""
        DELETE FROM posts
        WHERE id NOT IN (
            SELECT MAX(id)
            FROM posts
            GROUP BY peer_id, COALESCE(item_type, 'post'), owner_id, item_id
        )
    """)
    await db_conn.commit()

    await check_user_token_validity()

    asyncio.create_task(background_maintenance_loop())
    asyncio.create_task(background_unlike_recheck_loop())
    asyncio.create_task(background_ghost_posts_loop())
    asyncio.create_task(background_token_monitor_loop())
    print("Бот №1 запущен: кэш админов, персистентная очередь удаления, анти-абуз и защита от призраков.")


async def enqueue_delete(peer_id: int, cmid: int, delay: int = DELETE_DELAY):
    """Сохраняет ID сообщения бота в SQLite для гарантированного удаления даже после рестарта."""
    if not cmid or db_conn is None:
        return
    delete_at = time.time() + delay
    await db_conn.execute(
        "INSERT INTO delete_queue (peer_id, cmid, delete_at) VALUES (?, ?, ?)",
        (peer_id, cmid, delete_at),
    )
    await db_conn.commit()


async def send_and_enqueue_delete(peer_id: int, text: str, delay: int = DELETE_DELAY):
    """Отправляет сообщение в чат и ставит его в персистентную очередь на удаление."""
    try:
        res = await api_call_with_retry(
            lambda: bot.api.messages.send(peer_id=peer_id, message=text, random_id=0)
        )
        # В vkbottle messages.send с peer_id может вернуть int (message_id) или объект
        cmid = getattr(res, "conversation_message_id", None)
        if not cmid and isinstance(res, int) and res > 0:
            try:
                msgs = await bot.api.messages.get_by_id(message_ids=[res])
                if msgs and msgs.items:
                    cmid = msgs.items[0].conversation_message_id
            except Exception:
                pass
        if cmid:
            await enqueue_delete(peer_id, cmid, delay=delay)
    except Exception as e:
        print(f"Ошибка отправки сообщения в чат {peer_id}: {e}")


async def reply_and_enqueue_delete(message: Message, text: str, delay: int = DELETE_DELAY):
    """Отвечает на сообщение и ставит ответ в персистентную очередь удаления."""
    try:
        sent_msg = await api_call_with_retry(lambda: message.answer(text))
        cmid = getattr(sent_msg, "conversation_message_id", None)
        if cmid:
            await enqueue_delete(message.peer_id, cmid, delay=delay)
    except Exception as e:
        print(f"Ошибка ответа на сообщение: {e}")


async def background_maintenance_loop():
    """Каждые 10 сек удаляет просроченные сообщения из SQLite-очереди и чистит RAM."""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        if db_conn is None:
            continue
        now = time.time()

        try:
            cursor = await db_conn.execute(
                "SELECT id, peer_id, cmid FROM delete_queue WHERE delete_at <= ?",
                (now,),
            )
            due_rows = await cursor.fetchall()

            if due_rows:
                row_ids = [r[0] for r in due_rows]
                by_peer: dict[int, list[int]] = {}
                for _, p_id, c_id in due_rows:
                    by_peer.setdefault(p_id, []).append(c_id)

                for p_id, cmids in by_peer.items():
                    try:
                        await api_call_with_retry(
                            lambda p=p_id, c=cmids: bot.api.messages.delete(
                                peer_id=p, cmids=c, delete_for_all=True
                            )
                        )
                    except Exception as e:
                        print(f"Ошибка пакетного удаления в чате {p_id}: {e}")

                placeholders = ",".join("?" for _ in row_ids)
                await db_conn.execute(f"DELETE FROM delete_queue WHERE id IN ({placeholders})", row_ids)
                await db_conn.commit()
        except Exception as e:
            print(f"Ошибка цикла очистки очереди удаления: {e}")

        if user_mention_cache:
            expired_users = [uid for uid, (_, exp) in user_mention_cache.items() if now >= exp]
            for uid in expired_users:
                del user_mention_cache[uid]

        if admin_cache:
            expired_admins = [pid for pid, (_, exp) in admin_cache.items() if now >= exp]
            for pid in expired_admins:
                del admin_cache[pid]

        if processed_messages:
            expired_msgs = [k for k, exp in processed_messages.items() if now >= exp]
            for k in expired_msgs:
                del processed_messages[k]

        gc.collect()


async def background_token_monitor_loop():
    """Раз в 24 часа проверяет валидность USER_TOKEN."""
    while True:
        await asyncio.sleep(TOKEN_CHECK_INTERVAL)
        await check_user_token_validity()


async def get_user_mention(user_id: int) -> str:
    """Возвращает кликабельное имя и фамилию с кэшированием."""
    now = time.time()
    cached = user_mention_cache.get(user_id)
    if cached and now < cached[1]:
        return cached[0]

    try:
        users = await api_call_with_retry(lambda: bot.api.users.get(user_ids=[user_id]))
        if users and len(users) > 0:
            mention = f"[id{user_id}|{users[0].first_name} {users[0].last_name}]"
            user_mention_cache[user_id] = (mention, now + USER_CACHE_TTL)
            return mention
    except Exception as e:
        print(f"Ошибка получения имени пользователя {user_id}: {e}")

    return f"[id{user_id}|Участник]"


async def is_chat_admin(peer_id: int, user_id: int) -> bool:
    """Проверяет, является ли пользователь админом/создателем беседы (с кэшем на 10 мин)."""
    if user_id in SUPER_ADMINS:
        return True

    now = time.time()
    cached = admin_cache.get(peer_id)
    if cached and now < cached[1]:
        return user_id in cached[0]

    try:
        members = await api_call_with_retry(
            lambda: bot.api.messages.get_conversation_members(peer_id=peer_id)
        )
        admins: set[int] = set(SUPER_ADMINS)
        for item in members.items:
            if getattr(item, "is_admin", False) or getattr(item, "is_owner", False):
                admins.add(item.member_id)
        admin_cache[peer_id] = (admins, now + ADMIN_CACHE_TTL)
        return user_id in admins
    except Exception as e:
        print(f"Ошибка проверки прав администратора: {e}")
    return False


async def is_user_profile_closed(user_id: int) -> bool:
    """Проверяет, закрыт ли профиль отправителя от API."""
    try:
        users = await api_call_with_retry(lambda: user_api.users.get(user_ids=[user_id]))
        if users and len(users) > 0:
            u = users[0]
            is_closed = bool(getattr(u, "is_closed", False))
            can_access = bool(getattr(u, "can_access_closed", True))
            return is_closed and not can_access
    except Exception as e:
        if "private" in str(e).lower():
            return True
    return False


async def is_item_publicly_accessible(item_type: str, owner_id: int, item_id: int) -> bool:
    """Проверяет перед добавлением в очередь, что пост/фото/видео/клип открыт и существует."""
    try:
        if item_type == "post":
            res = await api_call_with_retry(
                lambda: user_api.request("wall.getById", {"posts": f"{owner_id}_{item_id}"})
            )
            items = res.get("response", []) if isinstance(res, dict) else res
            if not items:
                return False
            post_obj = items[0]
            if post_obj.get("is_deleted") or post_obj.get("is_archived"):
                return False
            return True

        elif item_type == "video":
            res = await api_call_with_retry(
                lambda: user_api.request("video.get", {"videos": f"{owner_id}_{item_id}"})
            )
            items = res.get("response", {}).get("items", []) if isinstance(res, dict) else []
            return len(items) > 0

        elif item_type == "photo":
            res = await api_call_with_retry(
                lambda: user_api.request("photos.getById", {"photos": f"{owner_id}_{item_id}"})
            )
            items = res.get("response", []) if isinstance(res, dict) else res
            return len(items) > 0
    except Exception as e:
        err_lower = str(e).lower()
        if any(w in err_lower for w in ("private", "access denied", "not found", "deleted", "error 15", "error 18", "error 30", "error 100")):
            return False
    return True


async def check_likes_via_execute(user_id: int, items: list[tuple]) -> list[str]:
    """
    Проверяет лайки за один запрос API VK (execute).
    Если в очереди попался закрытый/удалённый пост — автоматически чистит его из БД и повторяет.
    """
    if not items or db_conn is None:
        return []

    current_items = list(items)

    for _attempt in range(5):
        if not current_items:
            return []

        js_items = [
            {
                "type": p_type,
                "owner_id": int(p_owner),
                "item_id": int(p_item),
                "url": p_url,
            }
            for p_type, p_owner, p_item, p_url in current_items
        ]

        items_json = json.dumps(js_items, ensure_ascii=False)
        vk_script = f"""
        var user_id = {int(user_id)};
        var items = {items_json};
        var missing = [];
        var i = 0;
        while (i < items.length) {{
            var it = items[i];
            var res = API.likes.isLiked({{
                "user_id": user_id,
                "type": it.type,
                "owner_id": it.owner_id,
                "item_id": it.item_id
            }});
            if (!res || res.liked == 0) {{
                missing.push(it.url);
            }}
            i = i + 1;
        }}
        return missing;
        """

        raw_res = await api_call_with_retry(
            lambda: user_api.request("execute", {"code": vk_script})
        )

        if isinstance(raw_res, dict) and raw_res.get("execute_errors"):
            err = raw_res["execute_errors"][0]
            err_msg = err.get("error_msg", "Ошибка доступа к записи")
            if any(w in err_msg.lower() for w in ("private", "access denied", "not found", "deleted")):
                bad_item = current_items.pop(0)
                await db_conn.execute(
                    "DELETE FROM posts WHERE COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?",
                    (bad_item[0], bad_item[1], bad_item[2]),
                )
                await db_conn.commit()
                continue
            raise RuntimeError(err_msg)

        result_list = raw_res.get("response", []) if isinstance(raw_res, dict) else (list(raw_res) if raw_res else [])

        seen = set()
        unique_missing = []
        for url in result_list:
            if url not in seen:
                seen.add(url)
                unique_missing.append(url)
        return unique_missing

    return []


async def get_penalty_record(peer_id: int, user_id: int) -> tuple[int, int, float]:
    """Возвращает (unlike_strikes, ghost_strikes, ban_until)."""
    cursor = await db_conn.execute(
        "SELECT unlike_strikes, ghost_strikes, ban_until FROM user_penalties WHERE peer_id = ? AND user_id = ?",
        (peer_id, user_id),
    )
    row = await cursor.fetchone()
    if not row:
        return 0, 0, 0.0
    return int(row[0] or 0), int(row[1] or 0), float(row[2] or 0.0)


async def apply_strike_and_notify(peer_id: int, user_id: int, kind: str, extra_url: str = ""):
    """
    Начисляет страйк ('unlike' или 'ghost').
    На 1-й раз — предупреждение в чат, на 2-й раз — мут на 24 часа.
    Все уведомления о нарушениях удаляются через PENALTY_DELETE_DELAY (15 минут).
    """
    if db_conn is None:
        return
    u_strikes, g_strikes, ban_until = await get_penalty_record(peer_id, user_id)
    mention = await get_user_mention(user_id)
    now = time.time()

    if kind == "unlike":
        u_strikes += 1
        if u_strikes == 1:
            text = (
                f"⚠️ {mention}, предупреждение (1/2)! Обнаружено, что вы убрали лайки с предыдущих публикаций "
                f"после отправки своей ссылки. При повторном нарушении доступ к отправке ссылок будет заблокирован на 24 часа."
            )
        else:
            ban_until = max(ban_until, now + BAN_DURATION)
            text = (
                f"⛔ {mention}, повторное снятие лайков! "
                f"Вам закрыт доступ к отправке ссылок в чат на 24 часа."
            )
    else:
        g_strikes += 1
        if g_strikes == 1:
            text = (
                f"⚠️ {mention}, предупреждение (1/2)! Ваша публикация ({extra_url}) была удалена или скрыта "
                f"после добавления в очередь. При повторном нарушении доступ к отправке ссылок будет заблокирован на 24 часа."
            )
        else:
            ban_until = max(ban_until, now + BAN_DURATION)
            text = (
                f"⛔ {mention}, повторное удаление или скрытие публикации после добавления в очередь! "
                f"Вам закрыт доступ к отправке ссылок в чат на 24 часа."
            )

    await db_conn.execute(
        """
        INSERT INTO user_penalties (peer_id, user_id, unlike_strikes, ghost_strikes, ban_until)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(peer_id, user_id) DO UPDATE SET
            unlike_strikes = excluded.unlike_strikes,
            ghost_strikes = excluded.ghost_strikes,
            ban_until = excluded.ban_until
        """,
        (peer_id, user_id, u_strikes, g_strikes, ban_until),
    )
    await db_conn.commit()
    await send_and_enqueue_delete(peer_id, text, delay=PENALTY_DELETE_DELAY)


async def background_unlike_recheck_loop():
    """Раз в 15 минут перепроверяет, не снял ли автор лайки после приёма своей ссылки."""
    while True:
        await asyncio.sleep(UNLIKE_CHECK_INTERVAL)
        if db_conn is None:
            continue
        now = time.time()
        try:
            cursor = await db_conn.execute(
                "SELECT id, peer_id, user_id, items_json FROM unlike_checks WHERE checked = 0 AND check_after <= ? LIMIT 20",
                (now,),
            )
            rows = await cursor.fetchall()
            for row_id, peer_id, user_id, items_json in rows:
                try:
                    items = json.loads(items_json)
                    missing = await check_likes_via_execute(user_id, items)
                    if missing:
                        await apply_strike_and_notify(peer_id, user_id, kind="unlike")
                except Exception as e:
                    print(f"Ошибка перепроверки снятых лайков для user_id={user_id}: {e}")
                finally:
                    await db_conn.execute("UPDATE unlike_checks SET checked = 1 WHERE id = ?", (row_id,))
                    await db_conn.commit()
                    await asyncio.sleep(0.5)
        except Exception as e:
            print(f"Ошибка фонового цикла перепроверки лайков: {e}")


async def background_ghost_posts_loop():
    """Раз в 30 минут проверяет последние 20 ссылок из базы на удаление или скрытие ('посты-призраки')."""
    while True:
        await asyncio.sleep(GHOST_CHECK_INTERVAL)
        if db_conn is None:
            continue
        try:
            cursor = await db_conn.execute(
                """
                SELECT id, peer_id, COALESCE(item_type, 'post'), owner_id, item_id, author_id, url
                FROM posts
                ORDER BY id DESC
                LIMIT 20
                """
            )
            rows = await cursor.fetchall()
            for post_row_id, peer_id, item_type, owner_id, item_id, author_id, url in rows:
                accessible = await is_item_publicly_accessible(item_type, owner_id, item_id)
                if not accessible:
                    await db_conn.execute("DELETE FROM posts WHERE id = ?", (post_row_id,))
                    await db_conn.commit()
                    await apply_strike_and_notify(peer_id, author_id, kind="ghost", extra_url=url)
                await asyncio.sleep(0.4)
        except Exception as e:
            print(f"Ошибка фоновой проверки постов-призраков: {e}")


async def resolve_target_user(raw_str: str) -> int | None:
    """Извлекает user_id из упоминания [id123|Имя], ссылки vk.ru/id123 или числа."""
    raw_str = raw_str.strip()
    m = re.search(r"\[id(\d+)\|", raw_str)
    if m:
        return int(m.group(1))
    if raw_str.isdigit():
        return int(raw_str)
    screen = re.sub(r"^https?://(?:m\.)?vk\.(?:com|ru)/", "", raw_str).split("?")[0].split("/")[0]
    if screen.startswith("id") and screen[2:].isdigit():
        return int(screen[2:])
    try:
        res = await bot.api.utils.resolve_screen_name(screen_name=screen)
        if res and res.type.value == "user":
            return res.object_id
    except Exception:
        pass
    return None


def format_remaining_time(seconds_left: float) -> str:
    mins = max(1, int(seconds_left // 60))
    if mins < 60:
        return f"{mins} мин."
    hours = mins // 60
    rem_mins = mins % 60
    if rem_mins == 0:
        return f"{hours} ч."
    return f"{hours} ч. {rem_mins} мин."


@bot.on.chat_message()
async def handle_chat_message(message: Message):
    if message.from_id < 0 or db_conn is None:
        return

    peer_id = message.peer_id
    cmid = message.conversation_message_id

    if cmid:
        msg_key = (peer_id, cmid)
        now = time.time()
        if msg_key in processed_messages and processed_messages[msg_key] > now:
            return
        processed_messages[msg_key] = now + 60

    text = (message.text or "").strip()
    lower_text = text.lower()
    user_id = message.from_id

    # --- КОМАНДА !айди ---
    if "!айди" in lower_text:
        await message.answer(f"🆔 ID этого чата (TARGET_PEER_ID): {peer_id}")
        return

    if TARGET_PEER_ID != 0 and peer_id != TARGET_PEER_ID:
        return

    # --- ПРИВЕТСТВИЕ НОВЫХ УЧАСТНИКОВ ---
    if message.action:
        action_type = getattr(message.action.type, "value", str(message.action.type))
        if action_type in ("chat_invite_user", "chat_invite_user_by_link"):
            new_member_id = getattr(message.action, "member_id", None) or message.from_id
            if new_member_id and new_member_id > 0:
                new_mention = await get_user_mention(new_member_id)
                await reply_and_enqueue_delete(
                    message,
                    f"Привет, {new_mention}! ❤️ Кидай ссылку на свой пост ВК, пролайкай авторов, "
                    f"которых пришлет бот, и ещё раз кинь ссылку — погнали поднимать охваты! ✨",
                    delay=DELETE_DELAY,
                )
        return

    mention = await get_user_mention(user_id)
    user_is_admin = await is_chat_admin(peer_id, user_id)

    # --- АДМИН-КОМАНДЫ ---
    if user_is_admin:
        if "!сброс" in lower_text:
            await db_conn.execute("DELETE FROM posts WHERE peer_id = ?", (peer_id,))
            await db_conn.commit()
            if cmid:
                await enqueue_delete(peer_id, cmid, delay=DELETE_DELAY)
            await reply_and_enqueue_delete(
                message,
                f"🧹 {mention} очистил(а) очередь! Список публикаций для проверки пуст.",
                delay=DELETE_DELAY,
            )
            return

        if lower_text.startswith("!разбан "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_target_user(arg)
            if target_id:
                await db_conn.execute(
                    "DELETE FROM user_penalties WHERE peer_id = ? AND user_id = ?",
                    (peer_id, target_id),
                )
                await db_conn.commit()
                t_mention = await get_user_mention(target_id)
                if cmid:
                    await enqueue_delete(peer_id, cmid, delay=DELETE_DELAY)
                await reply_and_enqueue_delete(
                    message,
                    f"🔓 {mention} снял(а) ограничения и обнулил(а) предупреждения для {t_mention}.",
                    delay=DELETE_DELAY,
                )
            return

        if lower_text.startswith("!штрафы "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_target_user(arg)
            if target_id:
                u_s, g_s, b_until = await get_penalty_record(peer_id, target_id)
                t_mention = await get_user_mention(target_id)
                now = time.time()
                ban_status = f"активна (осталось {format_remaining_time(b_until - now)})" if b_until > now else "нет"
                if cmid:
                    await enqueue_delete(peer_id, cmid, delay=DELETE_DELAY)
                await reply_and_enqueue_delete(
                    message,
                    f"📋 Статус {t_mention}:
"
                    f"• Предупреждений за снятие лайков: {u_s}
"
                    f"• Предупреждений за удаление/скрытие постов: {g_s}
"
                    f"• Блокировка ссылок: {ban_status}",
                    delay=DELETE_DELAY,
                )
            return

    # --- ПОИСК ССЫЛОК И ВЛОЖЕНИЙ ---
    full_match = FULL_URL_REGEX.search(text)
    short_match = SHORT_ITEM_REGEX.search(text)

    item_type, owner_id, item_id, post_url = None, None, None, None

    if full_match:
        post_url = full_match.group(1)
        prefix = full_match.group(2)
        item_type = TYPE_MAP[prefix]
        owner_id = int(full_match.group(3))
        item_id = int(full_match.group(4))
    elif short_match:
        prefix = short_match.group(1)
        item_type = TYPE_MAP[prefix]
        owner_id = int(short_match.group(2))
        item_id = int(short_match.group(3))
        post_url = f"https://vk.com/{prefix}{owner_id}_{item_id}"
    elif message.attachments:
        for att in message.attachments:
            if att.wall:
                item_type = "post"
                owner_id = att.wall.owner_id
                item_id = att.wall.id
                post_url = f"https://vk.com/wall{owner_id}_{item_id}"
                break
            elif att.photo:
                item_type = "photo"
                owner_id = att.photo.owner_id
                item_id = att.photo.id
                post_url = f"https://vk.com/photo{owner_id}_{item_id}"
                break
            elif att.video:
                item_type = "video"
                owner_id = att.video.owner_id
                item_id = att.video.id
                post_url = f"https://vk.com/clip{owner_id}_{item_id}"
                break

    # --- УДАЛЕНИЕ ПОСТОРОННИХ СООБЩЕНИЙ БЕЗ ССЫЛКИ ---
    if not item_type or not owner_id or not item_id:
        if user_is_admin:
            return

        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception as e:
                print(f"Не удалось удалить постороннее сообщение (cmid={cmid}): {e}")

        await reply_and_enqueue_delete(
            message,
            f"{mention}, в этом чате принимаются только ссылки на посты, фото или клипы ВК ❤️ Пришли просто ссылку, и погнали в игру! ✨",
            delay=DELETE_DELAY,
        )
        return

    now = time.time()

    # --- ПРОВЕРКИ ОГРАНИЧЕНИЙ ДЛЯ ОБЫЧНЫХ УЧАСТНИКОВ ---
    if not user_is_admin:
        # 1. Проверка временного мута (24 часа)
        _, _, ban_until = await get_penalty_record(peer_id, user_id)
        if ban_until > now:
            if cmid:
                try:
                    await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                except Exception:
                    pass
            left_str = format_remaining_time(ban_until - now)
            await reply_and_enqueue_delete(
                message,
                f"⛔ {mention}, вам временно запрещено отправлять ссылки в чат (осталось {left_str}) "
                f"за нарушение правил (снятие лайков или удаление/скрытие постов после публикации).",
                delay=PENALTY_DELETE_DELAY,
            )
            return

        # 2. Кулдаун на частоту публикаций от одного автора (15 минут)
        cursor = await db_conn.execute(
            "SELECT MAX(created_at) FROM posts WHERE peer_id = ? AND author_id = ?",
            (peer_id, user_id),
        )
        (last_user_post_at,) = await cursor.fetchone()
        if last_user_post_at and (now - float(last_user_post_at)) < USER_POST_COOLDOWN:
            if cmid:
                try:
                    await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                except Exception:
                    pass
            wait_mins = max(1, int((USER_POST_COOLDOWN - (now - float(last_user_post_at))) // 60) + 1)
            await reply_and_enqueue_delete(
                message,
                f"Ого, какая активность! ⚡ Чтобы всем авторам хватило внимания, у нас действует небольшой перерыв между сериями постов. "
                f"Заглядывай с новой ссылкой через {wait_mins} мин. — будем ждать! ✨",
                delay=DELETE_DELAY,
            )
            return

        # 3. Кулдаун на повторную отправку одной и той же ссылки (5 часов)
        cursor = await db_conn.execute(
            """
            SELECT MAX(created_at) FROM posts 
            WHERE peer_id = ? AND COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?
            """,
            (peer_id, item_type, owner_id, item_id),
        )
        (last_same_link_at,) = await cursor.fetchone()
        if last_same_link_at and (now - float(last_same_link_at)) < SAME_LINK_COOLDOWN:
            if cmid:
                try:
                    await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                except Exception:
                    pass
            wait_str = format_remaining_time(SAME_LINK_COOLDOWN - (now - float(last_same_link_at)))
            await reply_and_enqueue_delete(
                message,
                f"⏳ {mention}, эта публикация уже была в очереди недавно. Повторно отправить её можно через {wait_str}.",
                delay=DELETE_DELAY,
            )
            return

    # --- 4. ПРОВЕРКА ДОСТУПНОСТИ ПУБЛИКАЦИИ ПЕРЕД ДОБАВЛЕНИЕМ В ОЧЕРЕДЬ ---
    if not await is_item_publicly_accessible(item_type, owner_id, item_id):
        if cmid:
            try:
                await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
            except Exception:
                pass
        await reply_and_enqueue_delete(
            message,
            f"❌ {mention}, ваша публикация закрыта настройками приватности или недоступна для других участников! "
            f"Откройте доступ к записи для всех пользователей и отправьте ссылку заново.",
            delay=DELETE_DELAY,
        )
        return

    # --- 5. ПРОВЕРКА ПРИВАТНОСТИ ПРОФИЛЯ ОТПРАВИТЕЛЯ ---
    if await is_user_profile_closed(user_id):
        if cmid:
            try:
                await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
            except Exception:
                pass
        await reply_and_enqueue_delete(
            message,
            f"❌ {mention}, ваш профиль ВКонтакте закрыт! Чтобы бот мог проверять ваши лайки "
            f"на публикациях других участников, временно откройте страницу в настройках приватности.",
            delay=DELETE_DELAY,
        )
        return

    # --- 6. ПРОВЕРКА ЛАЙКОВ ЗА ОДИН ЗАПРОС EXECUTE ---
    cursor = await db_conn.execute(
        """
        SELECT COALESCE(item_type, 'post'), owner_id, item_id, MAX(url)
        FROM posts 
        WHERE peer_id = ? AND author_id != ? 
        GROUP BY COALESCE(item_type, 'post'), owner_id, item_id
        ORDER BY MAX(id) DESC 
        LIMIT ?
        """,
        (peer_id, user_id, REQUIRED_LIKES),
    )
    recent_items = await cursor.fetchall()

    try:
        missing_likes = await check_likes_via_execute(user_id, recent_items)
    except Exception as e:
        err_str = str(e).lower()
        if "private" in err_str:
            if cmid:
                try:
                    await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                except Exception:
                    pass
            await reply_and_enqueue_delete(
                message,
                f"❌ {mention}, ваш профиль ВКонтакте закрыт! Чтобы бот мог проверять ваши лайки "
                f"на публикациях других участников, временно откройте страницу в настройках приватности.",
                delay=DELETE_DELAY,
            )
        else:
            await reply_and_enqueue_delete(
                message,
                f"Ой, ВК немного притормаживает и не отдаёт данные ⏳ Подожди 10–15 секунд и отправь свою ссылку ещё раз, {mention}! ❤️ "
                f"При повторной ошибке, сделай небольшую паузу и сообщи админу (ссылка в закрепе). ⚠️ Ошибка API при проверке: {e}",
                delay=DELETE_DELAY,
            )
        return

    if missing_likes:
        if cmid:
            try:
                await bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
            except Exception as e:
                print(f"Не удалось удалить сообщение без лайков (cmid={cmid}): {e}")

        links_text = "\n".join(f"👉 {link}" for link in missing_likes)
        await reply_and_enqueue_delete(
            message,
            f"Почти готово, {mention}! 😉 Не хватает еще пары сердечек — проверь, пожалуйста, посты из списка ниже, "
            f"и сразу закидывай ссылку повторно! ❤️

{links_text}",
            delay=DELETE_DELAY,
        )
        return

    # --- СОХРАНЕНИЕ В БАЗУ, ПОСТАНОВКА НА ПЕРЕПРОВЕРКУ ЛАЙКОВ И АВТООЧИСТКА ---
    await db_conn.execute(
        """
        DELETE FROM posts 
        WHERE peer_id = ? AND COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?
        """,
        (peer_id, item_type, owner_id, item_id),
    )
    await db_conn.execute(
        "INSERT INTO posts (peer_id, item_type, owner_id, item_id, author_id, url, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        (peer_id, item_type, owner_id, item_id, user_id, post_url, now),
    )
    await db_conn.execute(
        """
        DELETE FROM posts 
        WHERE peer_id = ? AND id NOT IN (
            SELECT id FROM posts WHERE peer_id = ? ORDER BY id DESC LIMIT ?
        )
        """,
        (peer_id, peer_id, MAX_DB_POSTS),
    )

    if recent_items and not user_is_admin:
        items_serializable = [[r[0], r[1], r[2], r[3]] for r in recent_items]
        await db_conn.execute(
            "INSERT INTO unlike_checks (peer_id, user_id, items_json, check_after, checked) VALUES (?, ?, ?, ?, 0)",
            (peer_id, user_id, json.dumps(items_serializable, ensure_ascii=False), now + UNLIKE_CHECK_INTERVAL),
        )

    await db_conn.commit()

    await reply_and_enqueue_delete(
        message,
        f"Супер, все лайки на месте! ❤️ Твоя публикация принята в очередь — лови волну охватов и поддержки! 🚀",
        delay=DELETE_DELAY,
    )


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(startup_tasks())
    bot.run_forever()
