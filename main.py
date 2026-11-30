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

# --- ЖЕЛЕЗОБЕТОННЫЙ ПАТЧ ДЛЯ VKBOTTLE: ОЧИСТКА НЕИЗВЕСТНЫХ РАЗМЕРОВ ФОТО ДО ВАЛИДАЦИИ PYDANTIC ---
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

# --- НАСТРОЙКИ БОТА (МОЖНО МЕНЯТЬ ПОД СВОИ ЗАДАЧИ) ---
GROUP_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("GROUP_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")

TARGET_PEER_ID = 2000000014 # ID чата (0 = работает везде; укажите ID беседы для привязки)
REQUIRED_LIKES = 10         # Сколько последних уникальных постов нужно лайкнуть (макс. 25 для execute)
MAX_DB_POSTS = 100          # Лимит записей в базе данных на один чат
DELETE_DELAY = 300          # Через сколько секунд удалять ответы бота (300 сек = 5 мин)
WELCOME_DELETE_DELAY = 120  # Через сколько секунд удалять приветствие (120 сек = 2 мин)
CLEANUP_INTERVAL = 10       # Как часто (в сек) проверять очередь удаления и чистить RAM
USER_CACHE_TTL = 3600       # На сколько секунд кэшировать имена пользователей (3600 = 1 час)

# --- ОТКЛЮЧЕНИЕ DEBUG-ЛОГОВ (СНИЖАЕТ НАГРУЗКУ НА RAM И КОНСОЛЬ) ---
logging.basicConfig(level=logging.WARNING)
logging.getLogger("vkbottle").setLevel(logging.WARNING)
logging.getLogger("aiosqlite").setLevel(logging.WARNING)

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
DB_NAME = "likes_bot.db"

# Глобальное единое подключение к БД
db_conn: aiosqlite.Connection | None = None

# Единая лёгкая очередь автоудаления: (peer_id, cmid, delete_at_timestamp)
delete_queue: list[tuple[int, int, float]] = []

# Кэш имён пользователей: {user_id: (mention_str, expires_at)}
user_mention_cache: dict[int, tuple[str, float]] = {}

# Кэш недавно обработанных сообщений для защиты от дублей событий: {(peer_id, cmid): expires_at}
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


async def startup_tasks():
    """Инициализация единого подключения к БД, очистка старых дублей и запуск фонового сборщика."""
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
            url TEXT
        )
    """)
    try:
        await db_conn.execute("ALTER TABLE posts ADD COLUMN item_type TEXT DEFAULT 'post'")
    except Exception:
        pass

    # Удаляем уже накопившиеся в базе дубликаты постов, оставляя только самую свежую запись
    await db_conn.execute("""
        DELETE FROM posts
        WHERE id NOT IN (
            SELECT MAX(id)
            FROM posts
            GROUP BY peer_id, COALESCE(item_type, 'post'), owner_id, item_id
        )
    """)
    await db_conn.commit()

    asyncio.create_task(background_maintenance_loop())
    print("Бот запущен в оптимизированном режиме (защита от приватных профилей + очистка фото).")


async def background_maintenance_loop():
    """Раз в CLEANUP_INTERVAL секунд удаляет просроченные сообщения пачкой и чистит RAM."""
    while True:
        await asyncio.sleep(CLEANUP_INTERVAL)
        now = time.time()

        # 1. Пакетное удаление просроченных сообщений бота
        if delete_queue:
            to_delete_by_peer: dict[int, list[int]] = {}
            remaining_queue: list[tuple[int, int, float]] = []

            for peer_id, cmid, delete_at in delete_queue:
                if now >= delete_at:
                    to_delete_by_peer.setdefault(peer_id, []).append(cmid)
                else:
                    remaining_queue.append((peer_id, cmid, delete_at))

            delete_queue[:] = remaining_queue

            for peer_id, cmids in to_delete_by_peer.items():
                try:
                    await bot.api.messages.delete(
                        peer_id=peer_id,
                        cmids=cmids,
                        delete_for_all=True,
                    )
                except Exception as e:
                    print(f"Ошибка пакетного удаления в чате {peer_id}: {e}")

        # 2. Очистка устаревшего кэша имён
        if user_mention_cache:
            expired_users = [uid for uid, (_, exp) in user_mention_cache.items() if now >= exp]
            for uid in expired_users:
                del user_mention_cache[uid]

        # 3. Очистка кэша обработанных сообщений
        if processed_messages:
            expired_msgs = [key for key, exp in processed_messages.items() if now >= exp]
            for key in expired_msgs:
                del processed_messages[key]

        # 4. Принудительная сборка мусора Python
        gc.collect()


async def get_user_mention(user_id: int) -> str:
    """Возвращает кликабельное имя и фамилию с кэшированием в памяти."""
    now = time.time()
    cached = user_mention_cache.get(user_id)
    if cached and now < cached[1]:
        return cached[0]

    try:
        users = await bot.api.users.get(user_ids=[user_id])
        if users and len(users) > 0:
            mention = f"[id{user_id}|{users[0].first_name} {users[0].last_name}]"
            user_mention_cache[user_id] = (mention, now + USER_CACHE_TTL)
            return mention
    except Exception as e:
        print(f"Ошибка получения имени пользователя {user_id}: {e}")

    return f"[id{user_id}|Участник]"


async def is_user_profile_closed(user_id: int) -> bool:
    """Проверяет через user_api, закрыт ли профиль отправителя и есть ли к нему доступ."""
    try:
        res = await user_api.request("users.get", {"user_ids": user_id})
        users_list = res.get("response", res) if isinstance(res, dict) else res
        if users_list and isinstance(users_list, list):
            u = users_list[0]
            is_closed = bool(u.get("is_closed", False))
            can_access = bool(u.get("can_access_closed", True))
            return is_closed and not can_access
    except Exception as e:
        print(f"Ошибка проверки приватности профиля {user_id}: {e}")
    return False


async def send_and_enqueue_delete(message: Message, text: str, delay: int = DELETE_DELAY):
    """Отправляет ответ и добавляет его ID в общую лёгкую очередь на удаление."""
    try:
        sent_msg = await message.answer(text)
        cmid = getattr(sent_msg, "conversation_message_id", None)
        if cmid:
            delete_queue.append((message.peer_id, cmid, time.time() + delay))
    except Exception as e:
        print(f"Ошибка отправки сообщения: {e}")


async def is_chat_admin(peer_id: int, user_id: int) -> bool:
    """Проверяет, является ли пользователь админом или создателем беседы."""
    try:
        members = await bot.api.messages.get_conversation_members(peer_id=peer_id)
        for item in members.items:
            if item.member_id == user_id:
                return bool(getattr(item, "is_admin", False) or getattr(item, "is_owner", False))
    except Exception as e:
        print(f"Ошибка проверки прав администратора: {e}")
    return False


async def check_likes_via_execute(user_id: int, items: list[tuple]) -> tuple[list[str], list[tuple]]:
    """
    Проверяет посты/фото/клипы из списка за ОДИН запрос API VK (метод execute).
    Возвращает кортеж: (список URL без лайков, список недоступных/закрытых записей в очереди).
    """
    if not items:
        return [], []

    js_items = []
    for p_type, p_owner, p_item, p_url in items:
        js_items.append({
            "type": p_type,
            "owner_id": int(p_owner),
            "item_id": int(p_item),
            "url": p_url,
        })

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
        if (res) {{
            if (res.liked == 0) {{
                missing.push(it.url);
            }}
        }} else {{
            missing.push("__INACCESSIBLE__|" + it.type + "|" + it.owner_id + "|" + it.item_id);
        }}
        i = i + 1;
    }}
    return missing;
    """

    raw_res = await user_api.request("execute", {"code": vk_script})

    if isinstance(raw_res, dict):
        # Игнорируем локальные execute_errors от отдельных недоступных постов, если response вернулся
        if "response" not in raw_res and "execute_errors" in raw_res and raw_res["execute_errors"]:
            err = raw_res["execute_errors"][0]
            raise RuntimeError(f"{err.get('error_msg', 'Ошибка доступа к записи')}")
        result_list = raw_res.get("response") or []
    else:
        result_list = list(raw_res) if raw_res else []

    seen = set()
    unique_missing: list[str] = []
    inaccessible_items: list[tuple] = []

    for entry in result_list:
        if isinstance(entry, str) and entry.startswith("__INACCESSIBLE__|"):
            parts = entry.split("|")
            if len(parts) == 4:
                inaccessible_items.append((parts[1], int(parts[2]), int(parts[3])))
        elif entry not in seen:
            seen.add(entry)
            unique_missing.append(entry)

    return unique_missing, inaccessible_items


@bot.on.chat_message()
async def handle_chat_message(message: Message):
    if message.from_id < 0 or db_conn is None:
        return

    peer_id = message.peer_id
    cmid = message.conversation_message_id

    # Защита от повторной обработки одного и того же сообщения
    if cmid:
        msg_key = (peer_id, cmid)
        now = time.time()
        if msg_key in processed_messages and processed_messages[msg_key] > now:
            return
        processed_messages[msg_key] = now + 60

    text = (message.text or "").strip()
    user_id = message.from_id

    # --- КОМАНДА !айди ДЛЯ ОПРЕДЕЛЕНИЯ НОМЕРА ЧАТА ---
    if "!айди" in text.lower():
        await message.answer(f"🆔 ID этого чата (TARGET_PEER_ID): {peer_id}")
        return

    # --- ФИЛЬТР ПО КОНКРЕТНОМУ ЧАТУ ---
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
                    f"👋 Добро пожаловать в чат взаимного продвижения, {new_mention}!\n\n"
                    f"📌 Все подробные правила работы чата находятся в закреплённом сообщении сверху — обязательно ознакомьтесь с ними перед отправкой ссылки.",
                    delay=WELCOME_DELETE_DELAY,
                )
        return

    mention = await get_user_mention(user_id)

    # --- КОМАНДА !сброс ДЛЯ АДМИНОВ И СОЗДАТЕЛЕЙ ---
    if "!сброс" in text.lower():
        if await is_chat_admin(peer_id, user_id):
            await db_conn.execute("DELETE FROM posts WHERE peer_id = ?", (peer_id,))
            await db_conn.commit()

            if cmid:
                delete_queue.append((peer_id, cmid, time.time() + DELETE_DELAY))
            await send_and_enqueue_delete(
                message,
                f"🧹 {mention} очистил(а) очередь! Список публикаций для проверки пуст.",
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
                await bot.api.messages.delete(
                    peer_id=peer_id,
                    cmids=[cmid],
                    delete_for_all=True,
                )
            except Exception as e:
                print(f"Не удалось удалить постороннее сообщение (cmid={cmid}): {e}")

        await send_and_enqueue_delete(
            message,
            f"⚠️ {mention}, в этот чат принимаются только ссылки на посты, фото, видео или клипы ВКонтакте.",
        )
        return

    # --- ПРОВЕРКА, НЕ ЗАКРЫТ ЛИ ПРОФИЛЬ ОТПРАВИТЕЛЯ ---
    if await is_user_profile_closed(user_id):
        if cmid:
            try:
                await bot.api.messages.delete(
                    peer_id=peer_id,
                    cmids=[cmid],
                    delete_for_all=True,
                )
            except Exception as e:
                print(f"Не удалось удалить сообщение от закрытого профиля (cmid={cmid}): {e}")

        await send_and_enqueue_delete(
            message,
            f"🔒 {mention}, ваш профиль ВКонтакте закрыт!\n"
            f"Из-за настроек приватности бот не может проверить ваши лайки на публикациях других участников. "
            f"Пожалуйста, откройте страницу в настройках ВКонтакте и отправьте ссылку заново.",
        )
        return

    # --- ПРОВЕРКА ЛАЙКОВ ЗА ОДИН ЗАПРОС EXECUTE (ТОЛЬКО УНИКАЛЬНЫЕ ПОСТЫ) ---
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
        missing_likes, inaccessible_items = await check_likes_via_execute(user_id, recent_items)
    except Exception as e:
        await send_and_enqueue_delete(message, f"⚠️ Ошибка API при проверке: {e}")
        return

    # Если в очереди попались удалённые или закрытые записи — удаляем их из БД, чтобы они не мешали чату
    if inaccessible_items:
        for inc_type, inc_owner, inc_id in inaccessible_items:
            await db_conn.execute(
                "DELETE FROM posts WHERE peer_id = ? AND COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?",
                (peer_id, inc_type, inc_owner, inc_id),
            )
        await db_conn.commit()

    if missing_likes:
        if cmid:
            try:
                await bot.api.messages.delete(
                    peer_id=peer_id,
                    cmids=[cmid],
                    delete_for_all=True,
                )
            except Exception as e:
                print(f"Не удалось удалить сообщение без лайков (cmid={cmid}): {e}")

        links_text = "\n".join(f"👉 {link}" for link in missing_likes)
        await send_and_enqueue_delete(
            message,
            f"❌ {mention}, вы не поставили лайки на предыдущие публикации!\n"
            f"Чтобы отправить свою ссылку, сначала лайкните эти записи:\n\n{links_text}",
        )
        return

    # --- СОХРАНЕНИЕ В БАЗУ БЕЗ ДУБЛИРОВАНИЯ И АВТООЧИСТКА ---
    await db_conn.execute(
        """
        DELETE FROM posts 
        WHERE peer_id = ? AND COALESCE(item_type, 'post') = ? AND owner_id = ? AND item_id = ?
        """,
        (peer_id, item_type, owner_id, item_id),
    )
    await db_conn.execute(
        "INSERT INTO posts (peer_id, item_type, owner_id, item_id, author_id, url) VALUES (?, ?, ?, ?, ?, ?)",
        (peer_id, item_type, owner_id, item_id, user_id, post_url),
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
    await db_conn.commit()

    await send_and_enqueue_delete(
        message,
        f"✅ {mention}, ваша публикация принята в очередь!",
    )


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(startup_tasks())
    bot.run_forever()
