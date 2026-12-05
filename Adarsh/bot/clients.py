# (c) adarsh-goel

import asyncio
import logging
import os
import sys

from telethon import TelegramClient
from telethon.sessions import MemorySession, StringSession
from telethon.errors import RpcCallFailError, AuthKeyUnregisteredError, FloodWaitError

from Adarsh.vars import Var
from Adarsh.utils.config_parser import TokenParser
from Adarsh.bot import multi_clients, work_loads, StreamBot

logger = logging.getLogger(__name__)


def create_client(session, use_proxy=False):
    """Create a Telegram client using a direct connection (proxy disabled)."""
    logger.info("Creating client with DIRECT connection (proxy disabled)")
    return TelegramClient(
        session, Var.API_ID, Var.API_HASH,
        request_retries=2, connection_retries=5, retry_delay=5,
        flood_sleep_threshold=Var.SLEEP_THRESHOLD, receive_updates=False
    )


def is_telegram_internal_error(error):
    message = str(error).lower()
    return isinstance(error, RpcCallFailError) or any(
        marker in message for marker in (
            "telegram is having internal issues", "try again later",
            "rpc call fail", "internal issues"
        )
    )


def is_auth_key_error(error):
    message = str(error).lower()
    return isinstance(error, AuthKeyUnregisteredError) or (
        "authkeyunregistered" in message or "key is not registered" in message
    )


def is_flood_wait_error(error):
    if isinstance(error, FloodWaitError):
        return int(error.seconds)
    import re
    match = re.search(r"wait of (\d+) seconds?", str(error).lower())
    return int(match.group(1)) if match else None


async def _disconnect_quietly(client):
    if client is not None:
        try:
            await client.disconnect()
        except Exception:
            pass


async def _start_bot_token(token, label, session_env, max_attempts=2):
    """Start one bot-token client, reusing its persisted MTProto authorization."""
    session_string = os.getenv(session_env, "").strip()
    if session_string:
        logger.info("Using persistent Telethon session for %s (%s)", label, session_env)
    else:
        logger.warning(
            "%s has no persistent session (%s). A restart must reauthorize this bot "
            "and can trigger Telegram FLOOD_WAIT; generate and configure the session.",
            label, session_env
        )

    for attempt in range(1, max_attempts + 1):
        # Build a fresh session object for every retry; a failed connection
        # attempt must not reuse a partially initialized session instance.
        session = StringSession(session_string) if session_string else MemorySession()
        client = create_client(session)
        try:
            logger.info("Starting %s (attempt %s/%s)", label, attempt, max_attempts)
            await client.start(bot_token=token)
            me = await client.get_me()
            logger.info("%s connected as @%s", label, getattr(me, "username", None))
            return client
        except Exception as error:
            wait_seconds = is_flood_wait_error(error)
            if wait_seconds:
                logger.warning(
                    "%s is FloodWait-limited for %ss; skipping it and continuing "
                    "with other bot clients", label, wait_seconds
                )
                await _disconnect_quietly(client)
                return None

            logger.warning("%s failed on attempt %s/%s: %s",
                           label, attempt, max_attempts, error)
            await _disconnect_quietly(client)
            if attempt < max_attempts:
                await asyncio.sleep(3 if is_telegram_internal_error(error) else 2)
    return None


async def initialize_clients():
    """Initialize each configured bot independently; a primary FloodWait is non-fatal."""
    global StreamBot

    # Keep healthy clients when the session monitor invokes this again.
    for client_id, client in list(multi_clients.items()):
        if not isinstance(client_id, int):
            continue
        try:
            connected = client.is_connected()
        except Exception:
            connected = False
        if not connected:
            multi_clients.pop(client_id, None)
            work_loads.pop(client_id, None)

    primary = multi_clients.get(0)
    if primary is None or not primary.is_connected():
        primary = await _start_bot_token(Var.BOT_TOKEN, "Primary bot", "TELETHON_SESSION")
        if primary is not None:
            StreamBot = primary
            multi_clients[0] = primary
            work_loads[0] = work_loads.get(0, 0)
            sys.modules["Adarsh.bot"].StreamBot = primary
        else:
            multi_clients.pop(0, None)
            work_loads.pop(0, None)
            logger.warning(
                "Primary bot unavailable; attempting MULTI_TOKEN clients for streaming"
            )
    else:
        StreamBot = primary
        sys.modules["Adarsh.bot"].StreamBot = primary

    # Crucially, this loop runs even if the primary token failed or is FloodWait-limited.
    all_tokens = TokenParser().parse_from_env()
    logger.info("Configured additional bot tokens: %s", len(all_tokens))
    if not all_tokens:
        logger.warning(
            "No MULTI_TOKEN1, MULTI_TOKEN2, ... environment variables found; "
            "only the primary bot can be used"
        )
    for client_id, token in all_tokens.items():
        existing = multi_clients.get(client_id)
        if existing is not None and existing.is_connected():
            continue
        client = await _start_bot_token(
            token,
            "Additional bot client %s" % client_id,
            "TELETHON_SESSION_%s" % client_id
        )
        if client is None:
            continue
        multi_clients[client_id] = client
        work_loads[client_id] = work_loads.get(client_id, 0)

    connected_ids = [
        client_id for client_id, client in multi_clients.items()
        if isinstance(client_id, int) and client.is_connected()
    ]
    Var.MULTI_CLIENT = len(connected_ids) > 1

    # If the primary token is unavailable, expose a connected additional bot
    # through the legacy StreamBot import as well.
    if 0 not in connected_ids and connected_ids:
        StreamBot = multi_clients[min(connected_ids)]
        sys.modules["Adarsh.bot"].StreamBot = StreamBot

    logger.info(
        "Telegram streaming pool ready: connected clients=%s; primary_available=%s",
        connected_ids, bool(primary and primary.is_connected())
    )
    if not connected_ids:
        logger.error(
            "No Telethon streaming clients are connected. HTTP remains available; "
            "Telegram media requests will return 503 until a client connects."
        )

    # Pyrogram handles bot commands and updates; Telethon handles media bytes.
    # If the primary token is temporarily FloodWait-limited, use a connected
    # secondary token for the command client instead of disabling bot commands.
    try:
        from pyrogram import Client as PyrogramClient
        if multi_clients.get("pyro") is None:
            pyro_token = Var.BOT_TOKEN
            if 0 not in connected_ids and connected_ids:
                fallback_tokens = TokenParser().parse_from_env()
                fallback_id = min(connected_ids)
                pyro_token = fallback_tokens.get(fallback_id, Var.BOT_TOKEN)
                logger.warning(
                    "Primary bot is unavailable; using connected secondary bot %s "
                    "for Pyrogram command updates",
                    fallback_id
                )

            multi_clients["pyro"] = PyrogramClient(
                "pyro_bot", api_id=Var.API_ID, api_hash=Var.API_HASH,
                bot_token=pyro_token, workers=Var.WORKERS,
                sleep_threshold=Var.SLEEP_THRESHOLD, no_updates=False
            )
            logger.info("Pyrogram command client created with updates enabled")
    except Exception:
        logger.warning("Failed to create Pyrogram command client", exc_info=True)

    return bool(connected_ids)
