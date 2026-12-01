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
from vkbottle_types.events import GroupEventType


@classmethod
def _ignore_unknown_group_event(cls, value):
    obj = str.__new__(cls, value)
    obj._name_ = str(value).upper()
    obj._value_ = value
    return obj


GroupEventType._missing_ = _ignore_unknown_group_event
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
TARGET_PEER_ID = 2000000014
REQUIRED_LIKES = 10
MAX_DB_POSTS = 100

DELETE_DELAY = 120           # 2 минуты для обычных сообщений бота
PENALTY_DELETE_DELAY = 900   # 15 минут для уведомлений о нарушениях и блокировках
CLEANUP_INTERVAL = 10
USER_CACHE_TTL = 3600
ADMIN_CACHE_TTL = 600        # 10 минут кэш админов
USER_POST_COOLDOWN = 900     # 15 минут между публикациями одного автора
SAME_LINK_COOLDOWN = 18000   # 5 часов на повтор одной и той же ссылки
UNLIKE_CHECK_INTERVAL = 900  # 15 минут проверка снятых лайков
GHOST_CHECK_INTERVAL = 1800  # 30 минут проверка удаленных/скрытых постов
TOKEN_CHECK_INTERVAL = 86400 # 24 часа проверка валидности USER_TOKEN
BAN_DURATION = 86400         # 24 часа блокировка при повторном нарушении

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

PURE_LINK_REGEX = re.compile(
    r"^https?://(?:[a-zA-Z0-9-]+\.)?vk\.(?:com|ru)/(?:wall|clip|video|photo)-?\d+_\d+(?:[^\s]*)?$"
)

TYPE_MAP = {
    "wall": "post",
    "photo": "photo",
    "clip": "video",
    "video": "video",
}


async def api_call_with_retry(coro_factory, retries: int = 3):
    """Тихий режим при временных сбоях API ВК с экспоненциальной паузой 1-2-4 сек."""
    delay = 1.0
    last_exc = None
    for attempt in range(retries):
        try:
            return await coro_factory()
        except Exception as e:
            last_exc = e
            err_str = str(e).lower()
            if "private" in err_str or "access denied" in err_str:
                raise
            if attempt < retries - 1:
                await asyncio.sleep(delay)
                delay *= 2
    raise last_exc


async def startup_tasks():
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
    try:
        await db_conn.execute("ALTER TABLE posts ADD COLUMN item_type TEXT DEFAULT 'post'")
    except Exception:
        pass
    try:
        await db_conn.execute("ALTER TABLE posts ADD COLUMN created_at REAL DEFAULT 0")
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
            checked_at REAL
        )
    """)

    await db_conn.execute("""
        DELETE FROM posts
        WHERE id NOT IN (
            SELECT MAX(id)
            FROM posts
            GROUP BY peer_id, COALESCE(item_type, 'post'), owner_id, item_id
        )
    """)
    await db_conn.commit()

    await verify_user_token()

    asyncio.create_task(background_maintenance_loop())
    asyncio.create_task(background_unlike_checker())
    asyncio.create_task(background_ghost_checker())
    asyncio.create_task(background_token_checker())
    print("Бот-модератор v8 запущен.")


async def verify_user_token():
    try:
        res = await api_call_with_retry(lambda: user_api.request("users.get", {}))
        if not res or (isinstance(res, dict) and "error" in res):
            raise RuntimeError(str(res))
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


async def background_token_checker():
    while True:
        await asyncio.sleep(TOKEN_CHECK_INTERVAL)
        await verify_user_token()


async def background_maintenance_loop():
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
            rows = await cursor.fetchall()
            if rows:
                to_delete_by_peer: dict[int, list[int]] = {}
                row_ids = []
                for row_id, peer_id, cmid in rows:
                    row_ids.append(row_id)
                    to_delete_by_peer.setdefault(peer_id, []).append(cmid)

                placeholders = ",".join("?" for _ in row_ids)
                await db_conn.execute(f"DELETE FROM delete_queue WHERE id IN ({placeholders})", row_ids)
                await db_conn.commit()

                for peer_id, cmids in to_delete_by_peer.items():
                    try:
                        await api_call_with_retry(
                            lambda p=peer_id, c=cmids: bot.api.messages.delete(
                                peer_id=p, cmids=c, delete_for_all=True
                            )
                        )
                    except Exception as e:
                        print(f"Ошибка пакетного удаления в чате {peer_id}: {e}")
        except Exception as e:
            print(f"Ошибка в цикле очистки очереди: {e}")

        if user_mention_cache:
            expired_users = [uid for uid, (_, exp) in user_mention_cache.items() if now >= exp]
            for uid in expired_users:
                del user_mention_cache[uid]

        if processed_messages:
            expired_msgs = [key for key, exp in processed_messages.items() if now >= exp]
            for key in expired_msgs:
                del processed_messages[key]

        gc.collect()


async def get_user_mention(user_id: int) -> str:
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


async def enqueue_delete_db(peer_id: int, cmid: int, delay: int):
    if db_conn is None or not cmid:
        return
    await db_conn.execute(
        "INSERT INTO delete_queue (peer_id, cmid, delete_at) VALUES (?, ?, ?)",
        (peer_id, cmid, time.time() + delay),
    )
    await db_conn.commit()


async def send_and_enqueue_delete(message: Message, text: str, delay: int = DELETE_DELAY):
    try:
        sent_msg = await api_call_with_retry(lambda: message.answer(text))
        cmid = getattr(sent_msg, "conversation_message_id", None)
        if cmid:
            await enqueue_delete_db(message.peer_id, cmid, delay)
    except Exception as e:
        print(f"Ошибка отправки сообщения: {e}")


async def send_to_peer_and_enqueue(peer_id: int, text: str, delay: int = PENALTY_DELETE_DELAY):
    try:
        res = await api_call_with_retry(
            lambda: bot.api.messages.send(peer_id=peer_id, message=text, random_id=0)
        )
        if isinstance(res, int) and res > 0:
            await enqueue_delete_db(peer_id, res, delay)
    except Exception as e:
        print(f"Ошибка отправки сообщения в чат {peer_id}: {e}")


async def is_chat_admin(peer_id: int, user_id: int) -> bool:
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
        admins = set()
        for item in members.items:
            if getattr(item, "is_admin", False) or getattr(item, "is_owner", False):
                admins.add(item.member_id)
        admin_cache[peer_id] = (admins, now + ADMIN_CACHE_TTL)
        return user_id in admins
    except Exception as e:
        print(f"Ошибка проверки прав администратора: {e}")
    return False


async def is_user_profile_closed(user_id: int) -> bool:
    try:
        res = await api_call_with_retry(
            lambda: user_api.request("users.get", {"user_ids": user_id})
        )
        items = res.get("response", []) if isinstance(res, dict) else res
        if items and len(items) > 0:
            u = items[0]
            if u.get("is_closed") and not u.get("can_access_closed"):
                return True
    except Exception as e:
        print(f"Ошибка проверки приватности профиля {user_id}: {e}")
    return False


async def is_item_publicly_accessible(item_type: str, owner_id: int, item_id: int) -> bool:
    """Проверяет, открыта ли публикация и не удалена ли она."""
    obj_str = f"{owner_id}_{item_id}"
    try:
        if item_type == "post":
            res = await api_call_with_retry(
                lambda: user_api.request("wall.getById", {"posts": obj_str})
            )
            items = res.get("response", []) if isinstance(res, dict) else res
            if isinstance(items, dict):
                items = items.get("items", [])
            if not items:
                return False
            post = items[0]
            if post.get("is_deleted") or post.get("marked_as_ads") == -1:
                return False
            return True

        elif item_type == "video":
            res = await api_call_with_retry(
                lambda: user_api.request("video.get", {"videos": obj_str})
            )
            resp = res.get("response", {}) if isinstance(res, dict) else {}
            items = resp.get("items", []) if isinstance(resp, dict) else []
            if not items:
                return False
            vid = items[0]
            if vid.get("restriction") or vid.get("content_restricted"):
                return False
            return True

        elif item_type == "photo":
            res = await api_call_with_retry(
                lambda: user_api.request("photos.getById", {"photos": obj_str})
            )
            items = res.get("response", []) if isinstance(res, dict) else res
            if not items:
                return False
            return True

    except Exception as e:
        err_str = str(e).lower()
        if "private" in err_str or "access denied" in err_str or "not found" in err_str:
            return False
        print(f"Предупреждение при проверке доступности {item_type} {obj_str}: {e}")
        return True

    return True


async def check_likes_via_execute(peer_id: int, user_id: int, items: list[tuple]) -> list[str]:
    if not items:
        return []

    remaining_items = list(items)

    for _ in range(len(items) + 1):
        if not remaining_items:
            return []

        js_items = [
            {
                "type": p_type,
                "owner_id": int(p_owner),
                "item_id": int(p_item),
                "url": p_url,
            }
            for p_type, p_owner, p_item, p_url in remaining_items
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

        if isinstance(raw_res, dict) and "execute_errors" in raw_res and raw_res["execute_errors"]:
            err = raw_res["execute_errors"][0]
            err_msg = err.get("error_msg", "")
            err_code = err.get("error_code", 0)

            if err_code in (15, 30, 100) or "private" in err_msg.lower() or "access denied" in err_msg.lower():
                bad_type, bad_owner, bad_item, _ = remaining_items.pop(0)
                if db_conn is not None:
                    await db_conn.execute(
                        "DELETE FROM posts WHERE peer_id = ? AND COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?",
                        (peer_id, bad_type, bad_owner, bad_item),
                    )
                    await db_conn.commit()
                continue

            raise RuntimeError(err_msg or "Ошибка доступа к записи")

        result_list = raw_res.get("response", []) if isinstance(raw_res, dict) else (list(raw_res) if raw_res else [])

        seen = set()
        unique_missing = []
        for url in result_list:
            if url not in seen:
                seen.add(url)
                unique_missing.append(url)
        return unique_missing

    return []


async def get_penalty_row(peer_id: int, user_id: int) -> tuple[int, int, float]:
    cursor = await db_conn.execute(
        "SELECT unlike_strikes, ghost_strikes, ban_until FROM user_penalties WHERE peer_id = ? AND user_id = ?",
        (peer_id, user_id),
    )
    row = await cursor.fetchone()
    if not row:
        return 0, 0, 0.0
    return int(row[0]), int(row[1]), float(row[2])


async def update_penalty_row(peer_id: int, user_id: int, unlike_strikes: int, ghost_strikes: int, ban_until: float):
    await db_conn.execute(
        """
        INSERT INTO user_penalties (peer_id, user_id, unlike_strikes, ghost_strikes, ban_until)
        VALUES (?, ?, ?, ?, ?)
        ON CONFLICT(peer_id, user_id) DO UPDATE SET
            unlike_strikes = excluded.unlike_strikes,
            ghost_strikes = excluded.ghost_strikes,
            ban_until = excluded.ban_until
        """,
        (peer_id, user_id, unlike_strikes, ghost_strikes, ban_until),
    )
    await db_conn.commit()


async def background_unlike_checker():
    """Раз в 15 минут перепроверяет, не снял ли участник лайки после прохождения модерации."""
    while True:
        await asyncio.sleep(UNLIKE_CHECK_INTERVAL)
        if db_conn is None:
            continue
        now = time.time()
        try:
            cursor = await db_conn.execute(
                "SELECT id, peer_id, user_id, items_json FROM unlike_checks WHERE checked_at <= ? LIMIT 20",
                (now - 600,),
            )
            rows = await cursor.fetchall()
            for check_id, peer_id, user_id, items_json in rows:
                await db_conn.execute("DELETE FROM unlike_checks WHERE id = ?", (check_id,))
                await db_conn.commit()

                try:
                    items = json.loads(items_json)
                    if not items:
                        continue
                    missing = await check_likes_via_execute(peer_id, user_id, items)
                    if missing:
                        mention = await get_user_mention(user_id)
                        u_strikes, g_strikes, ban_until = await get_penalty_row(peer_id, user_id)
                        u_strikes += 1
                        if u_strikes == 1:
                            await update_penalty_row(peer_id, user_id, u_strikes, g_strikes, ban_until)
                            await send_to_peer_and_enqueue(
                                peer_id,
                                f"⚠️ {mention}, предупреждение (1/2)! Обнаружено, что вы убрали лайки с предыдущих публикаций после отправки своей ссылки. "
                                f"При повторном нарушении доступ к отправке ссылок будет заблокирован на 24 часа.",
                                delay=PENALTY_DELETE_DELAY,
                            )
                        else:
                            new_ban = time.time() + BAN_DURATION
                            await update_penalty_row(peer_id, user_id, u_strikes, g_strikes, new_ban)
                            await send_to_peer_and_enqueue(
                                peer_id,
                                f"⛔ {mention}, повторное снятие лайков! Вам закрыт доступ к отправке ссылок в чат на 24 часа.",
                                delay=PENALTY_DELETE_DELAY,
                            )
                except Exception as e:
                    print(f"Ошибка перепроверки снятых лайков для {user_id}: {e}")
        except Exception as e:
            print(f"Ошибка в background_unlike_checker: {e}")


async def background_ghost_checker():
    """Раз в 30 минут проверяет последние 20 постов на удаление/скрытие автором."""
    while True:
        await asyncio.sleep(GHOST_CHECK_INTERVAL)
        if db_conn is None:
            continue
        try:
            cursor = await db_conn.execute(
                "SELECT id, peer_id, COALESCE(item_type, 'post'), owner_id, item_id, author_id, url FROM posts ORDER BY id DESC LIMIT 20"
            )
            rows = await cursor.fetchall()
            for row_id, peer_id, item_type, owner_id, item_id, author_id, url in rows:
                accessible = await is_item_publicly_accessible(item_type, owner_id, item_id)
                if not accessible:
                    await db_conn.execute("DELETE FROM posts WHERE id = ?", (row_id,))
                    await db_conn.commit()

                    mention = await get_user_mention(author_id)
                    u_strikes, g_strikes, ban_until = await get_penalty_row(peer_id, author_id)
                    g_strikes += 1

                    if g_strikes == 1:
                        await update_penalty_row(peer_id, author_id, u_strikes, g_strikes, ban_until)
                        await send_to_peer_and_enqueue(
                            peer_id,
                            f"⚠️ {mention}, предупреждение (1/2)! Ваша публикация ({url}) была удалена или скрыта после добавления в очередь. "
                            f"При повторном нарушении доступ к отправке ссылок будет заблокирован на 24 часа.",
                            delay=PENALTY_DELETE_DELAY,
                        )
                    else:
                        new_ban = time.time() + BAN_DURATION
                        await update_penalty_row(peer_id, author_id, u_strikes, g_strikes, new_ban)
                        await send_to_peer_and_enqueue(
                            peer_id,
                            f"⛔ {mention}, повторное удаление или скрытие публикации после добавления в очередь! "
                            f"Вам закрыт доступ к отправке ссылок в чат на 24 часа.",
                            delay=PENALTY_DELETE_DELAY,
                        )
                await asyncio.sleep(0.3)
        except Exception as e:
            print(f"Ошибка в background_ghost_checker: {e}")


async def resolve_target_user(arg: str) -> int | None:
    arg = arg.strip()
    mention_match = re.search(r"\[id(\d+)\|", arg)
    if mention_match:
        return int(mention_match.group(1))
    if arg.isdigit():
        return int(arg)
    screen_name = re.sub(r"^https?://(?:m\.)?vk\.(?:com|ru)/", "", arg).split("?")[0].split("/")[0]
    if screen_name.startswith("id") and screen_name[2:].isdigit():
        return int(screen_name[2:])
    try:
        res = await bot.api.utils.resolve_screen_name(screen_name=screen_name)
        if res and res.type.value == "user":
            return res.object_id
    except Exception:
        pass
    return None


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
                await send_and_enqueue_delete(
                    message,
                    f"Привет, {new_mention}! ❤️ Кидай ссылку на свой пост ВК, пролайкай авторов, которых пришлет бот, и ещё раз кинь ссылку — погнали поднимать охваты! ✨",
                    delay=DELETE_DELAY,
                )
        return

    mention = await get_user_mention(user_id)

    # --- АДМИНСКИЕ КОМАНДЫ ---
    if lower_text.startswith("!сброс") or lower_text.startswith("!разбан") or lower_text.startswith("!штрафы"):
        if not await is_chat_admin(peer_id, user_id):
            return

        if lower_text == "!сброс":
            await db_conn.execute("DELETE FROM posts WHERE peer_id = ?", (peer_id,))
            await db_conn.commit()
            if cmid:
                await enqueue_delete_db(peer_id, cmid, DELETE_DELAY)
            await send_and_enqueue_delete(
                message,
                f"🧹 {mention} очистил(а) очередь! Список публикаций для проверки пуст.",
                delay=DELETE_DELAY,
            )
            return

        if lower_text.startswith("!разбан "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_target_user(arg)
            if target_id:
                await update_penalty_row(peer_id, target_id, 0, 0, 0.0)
                t_mention = await get_user_mention(target_id)
                if cmid:
                    await enqueue_delete_db(peer_id, cmid, DELETE_DELAY)
                await send_and_enqueue_delete(
                    message,
                    f"🔓 {mention} снял(а) ограничения и обнулил(а) предупреждения для {t_mention}.",
                    delay=DELETE_DELAY,
                )
            return

        if lower_text.startswith("!штрафы "):
            arg = text.split(maxsplit=1)[1]
            target_id = await resolve_target_user(arg)
            if target_id:
                u_s, g_s, b_until = await get_penalty_row(peer_id, target_id)
                t_mention = await get_user_mention(target_id)
                ban_str = "Нет"
                if b_until > time.time():
                    mins_left = int((b_until - time.time()) // 60)
                    ban_str = f"Активна (осталось ~{mins_left} мин.)"
                if cmid:
                    await enqueue_delete_db(peer_id, cmid, DELETE_DELAY)
                await send_and_enqueue_delete(
                    message,
                    f"📋 Статус {t_mention}:\n"
                    f"• Предупреждений за снятие лайков: {u_s}\n"
                    f"• Предупреждений за удаление/скрытие постов: {g_s}\n"
                    f"• Блокировка ссылок: {ban_str}",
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
        if await is_chat_admin(peer_id, user_id):
            return

        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception as e:
                print(f"Не удалось удалить постороннее сообщение (cmid={cmid}): {e}")

        await send_and_enqueue_delete(
            message,
            f"{mention}, в этом чате принимаются только ссылки на посты, фото или клипы ВК ❤️ Пришли просто ссылку, и погнали в игру! ✨",
            delay=DELETE_DELAY,
        )
        return
        
    # --- ПРОВЕРКА НА ЧИСТУЮ ССЫЛКУ (БЕЗ ЛИШНЕГО ТЕКСТА, СМАЙЛОВ И СИМВОЛОВ) ---
    if not await is_chat_admin(peer_id, user_id) and not PURE_LINK_REGEX.match(text):
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception as e:
                print(f"Не удалось удалить сообщение с лишним текстом (cmid={cmid}): {e}")

        await send_and_enqueue_delete(
            message,
            f"{mention}, в этом чате принимаются только чистые ссылки на посты, фото или клипы ВК ❤️ "
            f"Удали, пожалуйста, лишний текст, смайлы или символы и пришли просто одну ссылку! ✨",
            delay=DELETE_DELAY,
        )
        return
        
    # --- ПРОВЕРКА АКТИВНОЙ БЛОКИРОВКИ НА 24 ЧАСА ---
    _, _, ban_until = await get_penalty_row(peer_id, user_id)
    now = time.time()
    if ban_until > now:
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception:
                pass
        rem_sec = int(ban_until - now)
        hrs = rem_sec // 3600
        mins = (rem_sec % 3600) // 60
        left_str = f"{hrs} ч. {mins} мин." if hrs > 0 else f"{mins} мин."
        await send_and_enqueue_delete(
            message,
            f"⛔ {mention}, вам временно запрещено отправлять ссылки в чат (осталось {left_str}) за нарушение правил "
            f"(снятие лайков или удаление/скрытие постов после публикации).",
            delay=DELETE_DELAY,
        )
        return

    # --- ПРОВЕРКА КУЛДАУНА АВТОРА (15 МИНУТ) ---
    cursor = await db_conn.execute(
        "SELECT MAX(created_at) FROM posts WHERE peer_id = ? AND author_id = ?",
        (peer_id, user_id),
    )
    (last_user_post,) = await cursor.fetchone()
    if last_user_post and (now - float(last_user_post)) < USER_POST_COOLDOWN:
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception:
                pass
        wait_mins = int((USER_POST_COOLDOWN - (now - float(last_user_post))) // 60) + 1
        await send_and_enqueue_delete(
            message,
            f"Ого, какая активность! ⚡ Чтобы всем авторам хватило внимания, у нас действует небольшой перерыв между сериями постов. "
            f"Заглядывай с новой ссылкой через {wait_mins} мин. — будем ждать! ✨",
            delay=DELETE_DELAY,
        )
        return

    # --- ПРОВЕРКА ПОВТОРНОЙ ОТПРАВКИ ТОЙ ЖЕ ССЫЛКИ (5 ЧАСОВ) ---
    cursor = await db_conn.execute(
        """
        SELECT MAX(created_at) FROM posts 
        WHERE peer_id = ? AND COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?
        """,
        (peer_id, item_type, owner_id, item_id),
    )
    (last_same_link,) = await cursor.fetchone()
    if last_same_link and (now - float(last_same_link)) < SAME_LINK_COOLDOWN:
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception:
                pass
        rem_sec = int(SAME_LINK_COOLDOWN - (now - float(last_same_link)))
        hrs = rem_sec // 3600
        mins = (rem_sec % 3600) // 60 + 1
        wait_str = f"{hrs} ч. {mins} мин." if hrs > 0 else f"{mins} мин."
        await send_and_enqueue_delete(
            message,
            f"⏳ {mention}, эта публикация уже была в очереди недавно. Повторно отправить её можно через {wait_str}.",
            delay=DELETE_DELAY,
        )
        return

    # --- ПРОВЕРКА ПРИВАТНОСТИ ПРОФИЛЯ ОТПРАВИТЕЛЯ ---
    if await is_user_profile_closed(user_id):
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception:
                pass
        await send_and_enqueue_delete(
            message,
            f"❌ {mention}, ваш профиль ВКонтакте закрыт! Чтобы бот мог проверять ваши лайки на публикациях других участников, "
            f"временно откройте страницу в настройках приватности.",
            delay=DELETE_DELAY,
        )
        return

    # --- ПРОВЕРКА ДОСТУПНОСТИ САМОЙ ПУБЛИКАЦИИ ПЕРЕД ДОБАВЛЕНИЕМ ---
    if not await is_item_publicly_accessible(item_type, owner_id, item_id):
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception:
                pass
        await send_and_enqueue_delete(
            message,
            f"❌ {mention}, ваша публикация закрыта настройками приватности или недоступна для других участников! "
            f"Откройте доступ к записи для всех пользователей и отправьте ссылку заново.",
            delay=DELETE_DELAY,
        )
        return

    # --- ПРОВЕРКА ЛАЙКОВ ЗА ОДИН ЗАПРОС EXECUTE ---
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
        missing_likes = await check_likes_via_execute(peer_id, user_id, recent_items)
    except Exception as e:
        await send_and_enqueue_delete(
            message,
            f"Ой, ВК немного притормаживает и не отдаёт данные ⏳ Подожди 10–15 секунд и отправь свою ссылку ещё раз, {mention}! ❤️ "
            f"При повторной ошибке, сделай небольшую паузу и сообщи админу (ссылка в закрепе).\n⚠️ Ошибка API при проверке: {e}",
            delay=DELETE_DELAY,
        )
        return

    if missing_likes:
        if cmid:
            try:
                await api_call_with_retry(
                    lambda: bot.api.messages.delete(peer_id=peer_id, cmids=[cmid], delete_for_all=True)
                )
            except Exception as e:
                print(f"Не удалось удалить сообщение без лайков (cmid={cmid}): {e}")

        links_text = "\n".join(f"👉 {link}" for link in missing_likes)
        await send_and_enqueue_delete(
            message,
            f"Почти готово, {mention}! 😉 Не хватает еще пары сердечек — проверь, пожалуйста, посты из списка ниже, "
            f"и сразу закидывай ссылку повторно! ❤️\n\n{links_text}",
            delay=DELETE_DELAY,
        )
        return

    # --- СОХРАНЕНИЕ В БАЗУ И РЕГИСТРАЦИЯ НА ПЕРЕПРОВЕРКУ СНЯТЫХ ЛАЙКОВ ---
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

    if recent_items:
        items_dump = json.dumps([list(it) for it in recent_items], ensure_ascii=False)
        await db_conn.execute(
            "INSERT INTO unlike_checks (peer_id, user_id, items_json, checked_at) VALUES (?, ?, ?, ?)",
            (peer_id, user_id, items_dump, now),
        )

    await db_conn.commit()

    await send_and_enqueue_delete(
        message,
        f"Супер, все лайки на месте! ❤️ Твоя публикация принята в очередь — лови волну охватов и поддержки! 🚀",
        delay=DELETE_DELAY,
    )


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(startup_tasks())
    bot.run_forever()
