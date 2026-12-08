import asyncio
import html
import logging
import os
from dataclasses import dataclass
from pathlib import Path
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import aiosqlite
from aiogram import Bot, Dispatcher, Router
from aiogram.enums import ParseMode
from aiogram.exceptions import (
    TelegramAPIError,
    TelegramBadRequest,
    TelegramForbiddenError,
    TelegramRetryAfter,
)
from aiogram.types import ChatMemberUpdated, Message
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from dotenv import load_dotenv

LOGGER = logging.getLogger(__name__)
SUPPORTED_GROUP_TYPES = {"channel", "supergroup"}
WEEKDAYS = {"mon", "tue", "wed", "thu", "fri", "sat", "sun"}


@dataclass(frozen=True)
class Settings:
    bot_token: str
    payment_url: str
    payment_message: str
    timezone: ZoneInfo
    broadcast_days: tuple[str, ...]
    broadcast_hour: int
    broadcast_minute: int
    send_delay_seconds: float

    @classmethod
    def from_env(cls) -> "Settings":
        load_dotenv()

        bot_token = os.getenv("BOT_TOKEN", "").strip()
        payment_url = os.getenv("PAYMENT_URL", "").strip()
        payment_message = os.getenv("PAYMENT_MESSAGE", "")
        timezone_name = os.getenv("TIMEZONE", "Asia/Almaty").strip()
        broadcast_days = tuple(
            dict.fromkeys(
                day.strip().lower()
                for day in os.getenv("BROADCAST_DAYS", "mon,tue").split(",")
                if day.strip()
            )
        )

        if not bot_token:
            raise ValueError("Укажите BOT_TOKEN в файле .env.")
        if not payment_url:
            raise ValueError("Укажите PAYMENT_URL в файле .env.")
        if not payment_message.strip():
            raise ValueError("Укажите PAYMENT_MESSAGE в файле .env.")
        if not broadcast_days:
            raise ValueError("Укажите хотя бы один день в BROADCAST_DAYS.")
        invalid_days = set(broadcast_days) - WEEKDAYS
        if invalid_days:
            raise ValueError(
                "BROADCAST_DAYS принимает только mon,tue,wed,thu,fri,sat,sun; "
                f"неизвестные значения: {', '.join(sorted(invalid_days))}."
            )

        try:
            broadcast_hour = int(os.getenv("BROADCAST_HOUR", "9"))
            broadcast_minute = int(os.getenv("BROADCAST_MINUTE", "0"))
            send_delay_seconds = float(os.getenv("SEND_DELAY_SECONDS", "0.05"))
        except ValueError as error:
            raise ValueError(
                "BROADCAST_HOUR, BROADCAST_MINUTE и SEND_DELAY_SECONDS "
                "должны быть числами."
            ) from error

        if not 0 <= broadcast_hour <= 23:
            raise ValueError("BROADCAST_HOUR должен быть в диапазоне от 0 до 23.")
        if not 0 <= broadcast_minute <= 59:
            raise ValueError("BROADCAST_MINUTE должен быть в диапазоне от 0 до 59.")
        if send_delay_seconds < 0:
            raise ValueError("SEND_DELAY_SECONDS не может быть отрицательным.")

        try:
            timezone = ZoneInfo(timezone_name)
        except ZoneInfoNotFoundError as error:
            raise ValueError(f"Неизвестная таймзона TIMEZONE: {timezone_name}") from error

        return cls(
            bot_token=bot_token,
            payment_url=payment_url,
            payment_message=payment_message,
            timezone=timezone,
            broadcast_days=broadcast_days,
            broadcast_hour=broadcast_hour,
            broadcast_minute=broadcast_minute,
            send_delay_seconds=send_delay_seconds,
        )

    def render_payment_message(self) -> str:
        message = self.payment_message.replace("\\n", "\n")
        return message.replace(
            "{payment_url}", html.escape(self.payment_url, quote=True)
        )


class Database:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.connection: aiosqlite.Connection | None = None

    async def open(self) -> None:
        self.connection = await aiosqlite.connect(self.path)
        await self.connection.execute("PRAGMA journal_mode=WAL")
        await self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS recipients (
                chat_id INTEGER PRIMARY KEY,
                chat_type TEXT NOT NULL,
                is_active INTEGER NOT NULL DEFAULT 1,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        await self.connection.execute(
            """
            CREATE TABLE IF NOT EXISTS sent_messages (
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                sent_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (chat_id, message_id)
            )
            """
        )
        await self.connection.commit()

    async def close(self) -> None:
        if self.connection is not None:
            await self.connection.close()
            self.connection = None

    def _connection(self) -> aiosqlite.Connection:
        if self.connection is None:
            raise RuntimeError("База данных не открыта.")
        return self.connection

    async def activate_recipient(self, chat_id: int, chat_type: str) -> None:
        connection = self._connection()
        await connection.execute(
            """
            INSERT INTO recipients (chat_id, chat_type, is_active, updated_at)
            VALUES (?, ?, 1, CURRENT_TIMESTAMP)
            ON CONFLICT(chat_id) DO UPDATE SET
                chat_type = excluded.chat_type,
                is_active = 1,
                updated_at = CURRENT_TIMESTAMP
            """,
            (chat_id, chat_type),
        )
        await connection.commit()

    async def deactivate_recipient(self, chat_id: int) -> None:
        connection = self._connection()
        await connection.execute(
            """
            UPDATE recipients
            SET is_active = 0, updated_at = CURRENT_TIMESTAMP
            WHERE chat_id = ?
            """,
            (chat_id,),
        )
        await connection.commit()

    async def get_active_recipients(self) -> list[tuple[int, str]]:
        cursor = await self._connection().execute(
            "SELECT chat_id, chat_type FROM recipients WHERE is_active = 1"
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [(int(row[0]), str(row[1])) for row in rows]

    async def save_sent_message(self, chat_id: int, message_id: int) -> None:
        connection = self._connection()
        await connection.execute(
            """
            INSERT OR IGNORE INTO sent_messages (chat_id, message_id)
            VALUES (?, ?)
            """,
            (chat_id, message_id),
        )
        await connection.commit()

    async def get_sent_messages(self) -> list[tuple[int, int]]:
        cursor = await self._connection().execute(
            "SELECT chat_id, message_id FROM sent_messages"
        )
        rows = await cursor.fetchall()
        await cursor.close()
        return [(int(row[0]), int(row[1])) for row in rows]

    async def remove_sent_message(self, chat_id: int, message_id: int) -> None:
        connection = self._connection()
        await connection.execute(
            "DELETE FROM sent_messages WHERE chat_id = ? AND message_id = ?",
            (chat_id, message_id),
        )
        await connection.commit()


def recipient_is_unavailable(error: TelegramBadRequest) -> bool:
    text = str(error).casefold()
    return any(
        phrase in text
        for phrase in (
            "chat not found",
            "bot was kicked",
            "bot is not a member",
            "not enough rights",
            "have no rights",
        )
    )


async def send_weekly_broadcast(
    bot: Bot, database: Database, settings: Settings
) -> None:
    recipients = await database.get_active_recipients()
    text = settings.render_payment_message()
    LOGGER.info("Начинаю рассылку для %d получателей.", len(recipients))

    for chat_id, chat_type in recipients:
        while True:
            try:
                sent = await bot.send_message(
                    chat_id=chat_id,
                    text=text,
                    parse_mode=ParseMode.HTML,
                )
                await database.save_sent_message(chat_id, sent.message_id)
                break
            except TelegramRetryAfter as error:
                LOGGER.warning(
                    "Telegram ограничил отправку в чат %s; повтор через %s сек.",
                    chat_id,
                    error.retry_after,
                )
                await asyncio.sleep(error.retry_after)
            except TelegramForbiddenError as error:
                LOGGER.warning("Нет доступа к чату %s: %s", chat_id, error)
                await database.deactivate_recipient(chat_id)
                break
            except TelegramBadRequest as error:
                LOGGER.warning("Не удалось отправить сообщение в чат %s: %s", chat_id, error)
                if recipient_is_unavailable(error):
                    await database.deactivate_recipient(chat_id)
                break
            except TelegramAPIError as error:
                LOGGER.error("Ошибка Telegram при отправке в чат %s: %s", chat_id, error)
                break

        LOGGER.debug("Обработан получатель %s (%s).", chat_id, chat_type)
        if settings.send_delay_seconds:
            await asyncio.sleep(settings.send_delay_seconds)

    LOGGER.info("Рассылка завершена.")


async def delete_weekly_messages(bot: Bot, database: Database, settings: Settings) -> None:
    sent_messages = await database.get_sent_messages()
    LOGGER.info("Начинаю удаление %d сообщений.", len(sent_messages))

    for chat_id, message_id in sent_messages:
        while True:
            try:
                await bot.delete_message(chat_id=chat_id, message_id=message_id)
                await database.remove_sent_message(chat_id, message_id)
                break
            except TelegramRetryAfter as error:
                LOGGER.warning(
                    "Telegram ограничил удаление сообщения %s в чате %s; "
                    "повтор через %s сек.",
                    message_id,
                    chat_id,
                    error.retry_after,
                )
                await asyncio.sleep(error.retry_after)
            except (TelegramBadRequest, TelegramForbiddenError) as error:
                LOGGER.warning(
                    "Сообщение %s в чате %s удалить не удалось: %s",
                    message_id,
                    chat_id,
                    error,
                )
                await database.remove_sent_message(chat_id, message_id)
                break
            except TelegramAPIError as error:
                LOGGER.error(
                    "Временная ошибка при удалении сообщения %s в чате %s: %s",
                    message_id,
                    chat_id,
                    error,
                )
                break

        if settings.send_delay_seconds:
            await asyncio.sleep(settings.send_delay_seconds)

    LOGGER.info("Удаление обработанных сообщений завершено.")


router = Router()


@router.message()
async def track_private_messages(message: Message, database: Database) -> None:
    if message.chat.type == "private":
        await database.activate_recipient(message.chat.id, "private")


@router.my_chat_member()
async def track_bot_membership(
    update: ChatMemberUpdated, database: Database
) -> None:
    chat_id = update.chat.id
    status = update.new_chat_member.status

    if update.chat.type == "private":
        if status == "kicked":
            await database.deactivate_recipient(chat_id)
        return

    if update.chat.type in SUPPORTED_GROUP_TYPES:
        if status == "administrator":
            await database.activate_recipient(chat_id, update.chat.type)
        else:
            await database.deactivate_recipient(chat_id)


async def main() -> None:
    logging.basicConfig(
        level=os.getenv("LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    settings = Settings.from_env()
    database = Database(Path(__file__).resolve().with_name("bot_storage.sqlite3"))
    await database.open()

    bot = Bot(token=settings.bot_token)
    dispatcher = Dispatcher()
    dispatcher["database"] = database
    dispatcher.include_router(router)

    scheduler = AsyncIOScheduler(timezone=settings.timezone)
    scheduler.add_job(
        send_weekly_broadcast,
        CronTrigger(
            day_of_week=",".join(settings.broadcast_days),
            hour=settings.broadcast_hour,
            minute=settings.broadcast_minute,
            timezone=settings.timezone,
        ),
        args=(bot, database, settings),
        id="weekly_broadcast",
        replace_existing=True,
    )
    scheduler.add_job(
        delete_weekly_messages,
        CronTrigger(
            day_of_week="wed",
            hour=settings.broadcast_hour,
            minute=settings.broadcast_minute,
            timezone=settings.timezone,
        ),
        args=(bot, database, settings),
        id="weekly_message_cleanup",
        replace_existing=True,
    )

    try:
        scheduler.start()
        LOGGER.info(
            "Бот запущен. Таймзона: %s; рассылка: %s %02d:%02d, "
            "удаление: ср %02d:%02d.",
            settings.timezone,
            ",".join(settings.broadcast_days),
            settings.broadcast_hour,
            settings.broadcast_minute,
            settings.broadcast_hour,
            settings.broadcast_minute,
        )
        await dispatcher.start_polling(
            bot,
            allowed_updates=["message", "my_chat_member"],
        )
    finally:
        scheduler.shutdown(wait=False)
        await bot.session.close()
        await database.close()


if __name__ == "__main__":
    asyncio.run(main())
