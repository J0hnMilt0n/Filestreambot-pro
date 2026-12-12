
# (c) adarsh-goel

import hashlib
import logging

from dataclasses import dataclass
from typing import Any, Optional

from telethon import TelegramClient, utils
from telethon.tl.types import Document, Photo, DocumentAttributeFilename
from telethon.errors import AuthKeyUnregisteredError

from Adarsh.server.exceptions import FIleNotFound

logger = logging.getLogger(__name__)


@dataclass
class FileProperties:
    message: Any
    media: Any
    file_size: int
    mime_type: str
    file_name: str
    unique_id: str

    @property
    def dc_id(self):
        return getattr(self.media, "dc_id", None)

    @property
    def media_id(self):
        return getattr(self.media, "id", None)


def get_media_from_message(message):
    if not message:
        return None

    # Check all media types in order of preference
    for attr in ("document", "video", "audio", "animation", "voice", "video_note", "sticker", "photo"):
        media = getattr(message, attr, None)
        if media:
            logger.info("get_media_from_message: found media attr=%s, type=%s", attr, type(media).__name__)
            return media

    # Debug: log all message attributes to find media
    attrs = [a for a in dir(message) if not a.startswith('_')]
    logger.warning("get_media_from_message: NO MEDIA FOUND. Message attrs: %s", attrs)
    return None


def _get_file_info(message):
    """Return Pyrogram's convenience File object when the message has one."""
    try:
        return getattr(message, "file", None)
    except (AttributeError, TypeError):
        return None


def _get_media_file_name(message, media=None):
    file_info = _get_file_info(message)
    name = getattr(file_info, "name", None)
    if name:
        return name

    media = media or get_media_from_message(message)
    for attribute in getattr(media, "attributes", ()) or ():
        if isinstance(attribute, DocumentAttributeFilename):
            return attribute.file_name
    return None


def _get_media_file_size(message, media=None):
    file_info = _get_file_info(message)
    size = getattr(file_info, "size", None)
    if size:
        return int(size)

    media = media or get_media_from_message(message)
    return int(getattr(media, "size", 0) or 0)


def _get_media_mime_type(message, media=None):
    file_info = _get_file_info(message)
    mime_type = getattr(file_info, "mime_type", None)
    if mime_type:
        return mime_type

    media = media or get_media_from_message(message)
    return getattr(media, "mime_type", None) or ""


def generate_unique_id(message, media=None):
    media = media or get_media_from_message(message)

    if not media:
        return ""

    # Telethon's raw Message exposes peer_id, not Pyrogram's chat_id.
    # Keep compatibility with either message shape.
    chat_id = getattr(message, "chat_id", None)
    if chat_id is None:
        peer = getattr(message, "peer_id", None) or getattr(message, "to_id", None)
        if peer is not None:
            try:
                chat_id = utils.get_peer_id(peer)
            except (TypeError, ValueError):
                chat_id = str(peer)
    if chat_id is None:
        chat_id = getattr(message, "sender_id", None) or "unknown-chat"

    message_id = getattr(message, "id", None) or "unknown-message"
    media_id = getattr(media, "id", None) or "unknown-media"
    identity = (
        f"{chat_id}:"
        f"{message_id}:"
        f"{type(media).__name__}:"
        f"{media_id}"
    )

    return hashlib.sha256(
        identity.encode("utf-8")
    ).hexdigest()


async def parse_file_id(message):
    return get_media_from_message(message)


async def parse_file_unique_id(message):
    return generate_unique_id(message)


async def get_file_ids(
    client: TelegramClient,
    chat_id: int,
    id: int
) -> Optional[FileProperties]:

    try:
        logger.info("get_file_ids: fetching message id=%s from chat_id=%s", id, chat_id)
        message = await client.get_messages(
            chat_id,
            ids=id
        )

        if not message:
            logger.warning("get_file_ids: message NOT FOUND id=%s in chat_id=%s", id, chat_id)
            raise FIleNotFound

        logger.info("get_file_ids: message FOUND id=%s, chat_id=%s, type=%s", message.id, getattr(message, 'chat_id', 'unknown'), type(message).__name__)
        media = get_media_from_message(message)

        if not media:
            logger.warning("get_file_ids: NO MEDIA in message id=%s", message.id)
            raise FIleNotFound

        file_size = _get_media_file_size(message, media)
        mime_type = _get_media_mime_type(message, media)
        file_name = _get_media_file_name(message, media) or ""

        unique_id = generate_unique_id(
            message,
            media
        )

        if not file_size:
            logging.warning(
                "File size unavailable for message %s",
                id
            )

        return FileProperties(
            message=message,
            media=media,
            file_size=int(file_size),
            mime_type=mime_type,
            file_name=file_name,
            unique_id=unique_id
        )

    except AuthKeyUnregisteredError:
        logging.error("AuthKeyUnregisteredError in get_file_ids - session expired")
        raise
    except FIleNotFound:
        raise
    except Exception as e:
        if "AuthKeyUnregistered" in str(e) or "key is not registered" in str(e).lower():
            logging.error("AuthKeyUnregisteredError detected in get_file_ids: %s", e)
            raise AuthKeyUnregisteredError("Session expired") from e
        logging.exception(
            "Unable to retrieve file properties for message %s",
            id
        )
        # Preserve the original Telegram exception so the route can distinguish
        # FloodWait from a missing message and apply the correct failover.
        raise


def get_hash(media_msg) -> str:
    return generate_unique_id(media_msg)[:6]


def get_name(media_msg) -> str:
    if not get_media_from_message(media_msg):
        return "Unknown"

    return _get_media_file_name(media_msg) or "Unknown"


def get_media_file_size(message) -> int:
    if not get_media_from_message(message):
        return 0

    return _get_media_file_size(message)
