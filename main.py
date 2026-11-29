import asyncio
import os
import re
import aiosqlite
from vkbottle import API
from vkbottle.bot import Bot, Message

GROUP_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("GROUP_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")

# Укажите здесь ID нужного чата (например, 2000000001).
# Пока стоит 0, бот работает везде, чтобы вы могли узнать ID чата командой !айди
TARGET_PEER_ID = 2000000014

REQUIRED_LIKES = 10
DELETE_DELAY = 300          # 300 секунд = 5 минут для уведомлений
WELCOME_DELETE_DELAY = 120  # 120 секунд = 2 минуты для приветствия новичков

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
DB_NAME = "likes_bot.db"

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


async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("""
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
            await db.execute("ALTER TABLE posts ADD COLUMN item_type TEXT DEFAULT 'post'")
        except Exception:
            pass
        await db.commit()


async def get_user_mention(user_id: int) -> str:
    """Возвращает кликабельное имя и фамилию пользователя вида [id123|Имя Фамилия]."""
    try:
        users = await bot.api.users.get(user_ids=[user_id])
        if users and len(users) > 0:
            first_name = users[0].first_name
            last_name = users[0].last_name
            return f"[id{user_id}|{first_name} {last_name}]"
    except Exception as e:
        print(f"Ошибка получения имени пользователя {user_id}: {e}")
    return f"[id{user_id}|Участник]"


async def send_and_delete(message: Message, text: str, delay: int = DELETE_DELAY):
    """Отправляет ответ от имени бота и удаляет его через заданное время."""
    try:
        sent_msg = await message.answer(text)
        cmid = getattr(sent_msg, "conversation_message_id", None)
        if cmid:
            asyncio.create_task(_delete_later(message.peer_id, cmid, delay))
    except Exception as e:
        print(f"Ошибка отправки сообщения: {e}")


async def _delete_later(peer_id: int, cmid: int, delay: int):
    await asyncio.sleep(delay)
    try:
        await bot.api.messages.delete(
            peer_id=peer_id,
            cmids=[cmid],
            delete_for_all=True,
        )
    except Exception as e:
        print(f"Не удалось автоудалить сообщение: {e}")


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


@bot.on.chat_message()
async def handle_chat_message(message: Message):
    if message.from_id < 0:
        return

    text = (message.text or "").strip()
    peer_id = message.peer_id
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
                await send_and_delete(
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
            async with aiosqlite.connect(DB_NAME) as db:
                await db.execute("DELETE FROM posts WHERE peer_id = ?", (peer_id,))
                await db.commit()

            asyncio.create_task(
                _delete_later(peer_id, message.conversation_message_id, DELETE_DELAY)
            )
            await send_and_delete(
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
        post_url = f"https://vk.com{prefix}{owner_id}_{item_id}"
    elif message.attachments:
        for att in message.attachments:
            if att.wall:
                item_type = "post"
                owner_id = att.wall.owner_id
                item_id = att.wall.id
                post_url = f"https://vk.comwall{owner_id}_{item_id}"
                break
            elif att.photo:
                item_type = "photo"
                owner_id = att.photo.owner_id
                item_id = att.photo.id
                post_url = f"https://vk.comphoto{owner_id}_{item_id}"
                break
            elif att.video:
                item_type = "video"
                owner_id = att.video.owner_id
                item_id = att.video.id
                post_url = f"https://vk.comclip{owner_id}_{item_id}"
                break

    # --- ЕСЛИ В СООБЩЕНИИ НЕТ ССЫЛКИ НА ПОСТ/ФОТО/ВИДЕО/КЛИП ---
    if not item_type or not owner_id or not item_id:
        if await is_chat_admin(peer_id, user_id):
            return

        try:
            await bot.api.messages.delete(
                peer_id=peer_id,
                cmids=[message.conversation_message_id],
                delete_for_all=True,
            )
        except Exception as e:
            print(f"Не удалось удалить постороннее сообщение: {e}")

        await send_and_delete(
            message,
            f"⚠️ {mention}, в этот чат принимаются только ссылки на посты, фото, видео или клипы ВКонтакте.",
        )
        return

    # --- ПРОВЕРКА ЛАЙКОВ НА ПРЕДЫДУЩИХ ПУБЛИКАЦИЯХ ---
    async with aiosqlite.connect(DB_NAME) as db:
        cursor = await db.execute(
            """
            SELECT COALESCE(item_type, 'post'), owner_id, item_id, url FROM posts 
            WHERE peer_id = ? AND author_id != ? 
            ORDER BY id DESC LIMIT ?
            """,
            (peer_id, user_id, REQUIRED_LIKES),
        )
        recent_items = await cursor.fetchall()

        missing_likes = []

        for p_type, p_owner, p_item, p_url in recent_items:
            try:
                raw_res = await user_api.request(
                    "likes.isLiked",
                    {
                        "user_id": user_id,
                        "type": p_type,
                        "owner_id": p_owner,
                        "item_id": p_item,
                    },
                )
                if isinstance(raw_res, dict):
                    data = raw_res.get("response", raw_res)
                    liked = data.get("liked", 0) if isinstance(data, dict) else data
                else:
                    liked = getattr(raw_res, "liked", 0)

                if int(liked) == 0:
                    missing_likes.append(p_url)
            except Exception as e:
                await send_and_delete(message, f"⚠️ Ошибка API при проверке {p_url}: {e}")
                return

        if missing_likes:
            try:
                await bot.api.messages.delete(
                    peer_id=peer_id,
                    cmids=[message.conversation_message_id],
                    delete_for_all=True,
                )
            except Exception as e:
                await send_and_delete(
                    message, f"⚠️ Ошибка удаления (проверьте права админа): {e}"
                )

            links_text = "\n".join(f"👉 {link}" for link in missing_likes)
            await send_and_delete(
                message,
                f"❌ {mention}, вы не поставили лайки на предыдущие публикации!\n"
                f"Чтобы отправить свою ссылку, сначала лайкните эти записи:\n\n{links_text}",
            )
            return

        await db.execute(
            "INSERT INTO posts (peer_id, item_type, owner_id, item_id, author_id, url) VALUES (?, ?, ?, ?, ?, ?)",
            (peer_id, item_type, owner_id, item_id, user_id, post_url),
        )
        await db.commit()

    await send_and_delete(
        message,
        f"✅ {mention}, ваша публикация принята в очередь!",
    )


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(init_db())
    bot.run_forever()
