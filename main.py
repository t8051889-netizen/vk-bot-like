import os
import re
import aiosqlite
from vkbottle import API
from vkbottle.bot import Bot, Message

# --- НАСТРОЙКИ ---
GROUP_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("GROUP_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")
REQUIRED_LIKES = 3  # Сколько последних постов нужно лайкнуть перед отправкой своего

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
DB_NAME = "likes_bot.db"

# Регулярное выражение для поиска ссылок на посты (wall-123_456 или wall123_456)
POST_REGEX = re.compile(r"wall(-?\d+)_(\d+)")


async def init_db():
    async with aiosqlite.connect(DB_NAME) as db:
        await db.execute("""
            CREATE TABLE IF NOT EXISTS posts (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                peer_id INTEGER,
                owner_id INTEGER,
                item_id INTEGER,
                author_id INTEGER,
                url TEXT
            )
        """)
        await db.commit()


@bot.on.chat_message()
async def handle_chat_message(message: Message):
    # Игнорируем сообщения от самого бота и других групп
    if message.from_id < 0:
        return

    text = message.text or ""
    match = POST_REGEX.search(text)

    # Проверяем также пересланные посты (вложения)
    owner_id, item_id, post_url = None, None, None
    if match:
        owner_id = int(match.group(1))
        item_id = int(match.group(2))
        post_url = f"https://vk.com{owner_id}_{item_id}"
    elif message.attachments:
        for att in message.attachments:
            if att.wall:
                owner_id = att.wall.owner_id
                item_id = att.wall.id
                post_url = f"https://vk.com{owner_id}_{item_id}"
                break

    # Если в сообщении нет ссылки на пост — ничего не делаем
    if not owner_id or not item_id:
        return

    peer_id = message.peer_id
    user_id = message.from_id

    async with aiosqlite.connect(DB_NAME) as db:
        # Берем последние N постов в этом чате, сделанные ДРУГИМИ пользователями
        cursor = await db.execute(
            """
            SELECT owner_id, item_id, url FROM posts 
            WHERE peer_id = ? AND author_id != ? 
            ORDER BY id DESC LIMIT ?
            """,
            (peer_id, user_id, REQUIRED_LIKES),
        )
        recent_posts = await cursor.fetchall()

        missing_likes = []

        # Проверяем каждый пост через API ВК
        for p_owner, p_item, p_url in recent_posts:
            try:
                res = await user_api.likes.is_liked(
                    user_id=user_id, type="post", owner_id=p_owner, item_id=p_item
                )
                if res.liked == 0:
                    missing_likes.append(p_url)
            except Exception as e:
                print(f"Ошибка проверки поста {p_url}: {e}")

        # Если есть пропущенные лайки
        if missing_likes:
            try:
                # Удаляем сообщение пользователя из чата
                await bot.api.messages.delete(
                    peer_id=peer_id,
                    cmids=[message.conversation_message_id],
                    delete_for_all=True,
                )
            except Exception as e:
                print(f"Не удалось удалить сообщение (возможно, бот не админ): {e}")

            links_text = "\n".join(f"👉 {link}" for link in missing_likes)
            await message.answer(
                f"❌ [id{user_id}|Вы] не поставили лайки на предыдущие посты!\n"
                f"Чтобы отправить свой пост, сначала лайкните эти записи:\n\n{links_text}"
            )
            return

        # Если все лайки стоят — сохраняем новый пост в базу
        await db.execute(
            "INSERT INTO posts (peer_id, owner_id, item_id, author_id, url) VALUES (?, ?, ?, ?, ?)",
            (peer_id, owner_id, item_id, user_id, post_url),
        )
        await db.commit()

    await message.answer(
        f"✅ [id{user_id}|Пост] принят в очередь! Участники, не забудьте поддержать лайком."
    )


if __name__ == "__main__":
    bot.loop_wrapper.on_startup.append(init_db())
    bot.run_forever()
