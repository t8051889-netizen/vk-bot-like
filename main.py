import os
import re
import aiosqlite
from vkbottle import API
from vkbottle.bot import Bot, Message

GROUP_TOKEN = os.getenv("BOT_TOKEN") or os.getenv("GROUP_TOKEN")
USER_TOKEN = os.getenv("USER_TOKEN")
REQUIRED_LIKES = 3

bot = Bot(token=GROUP_TOKEN)
user_api = API(token=USER_TOKEN)
DB_NAME = "likes_bot.db"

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
    if message.from_id < 0:
        return

    text = message.text or ""
    match = POST_REGEX.search(text)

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

    if not owner_id or not item_id:
        return

    peer_id = message.peer_id
    user_id = message.from_id

    async with aiosqlite.connect(DB_NAME) as db:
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

        for p_owner, p_item, p_url in recent_posts:
            try:
                raw_res = await user_api.request(
                    "likes.isLiked",
                    {
                        "user_id": user_id,
                        "type": "post",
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
                    # Формируем гарантированно рабочую ссылку заново из ID
                    clean_url = f"https://vk.com{p_owner}_{p_item}"
                    missing_likes.append(clean_url)
            except Exception as e:
                await message.answer(f"⚠️ Ошибка API при проверке: {e}")
                return

        if missing_likes:
            try:
                await bot.api.messages.delete(
                    peer_id=peer_id,
                    cmids=[message.conversation_message_id],
                    delete_for_all=True,
                )
            except Exception as e:
                await message.answer(f"⚠️ Ошибка удаления (проверьте права админа): {e}")

            links_text = "\n".join(f"👉 {link}" for link in missing_likes)
            await message.answer(
                f"❌ [id{user_id}|Вы] не поставили лайки на предыдущие посты!\n"
                f"Чтобы отправить свой пост, сначала лайкните эти записи:\n\n{links_text}"
            )
            return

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
