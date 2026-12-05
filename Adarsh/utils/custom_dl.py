
# (c) adarsh-goel

import asyncio
import logging

from typing import Dict

from telethon import TelegramClient
from telethon.errors import FloodWaitError, RPCError

from Adarsh.bot import work_loads
from Adarsh.server.exceptions import FIleNotFound
from Adarsh.vars import Var
from Adarsh.server.telegram_cooldown import mark_client_cooldown

logger = logging.getLogger(__name__)

from .file_properties import (
    FileProperties,
    get_file_ids
)


class ByteStreamer:

    def __init__(self, client: TelegramClient):

        self.clean_timer = 30 * 60

        self.client = client

        self.cached_file_ids: Dict[int, FileProperties] = {}

        self._cache_lock = asyncio.Lock()

        self._clean_task = asyncio.create_task(self.clean_cache())

    async def get_file_properties(
        self,
        id: int
    ) -> FileProperties:

        if id not in self.cached_file_ids:

            async with self._cache_lock:

                if id not in self.cached_file_ids:

                    await self.generate_file_properties(id)

        return self.cached_file_ids[id]

    async def generate_file_properties(
        self,
        id: int
    ) -> FileProperties:

        logger.info("ByteStreamer.generate_file_properties: id=%s, BIN_CHANNEL=%s", id, Var.BIN_CHANNEL)
        file_properties = await get_file_ids(
            self.client,
            Var.BIN_CHANNEL,
            id
        )

        if not file_properties:

            logging.error(
                "File not found. Message ID: %s",
                id
            )

            raise FIleNotFound

        self.cached_file_ids[id] = file_properties

        logging.debug(
            "Cached file properties for message ID %s",
            id
        )

        return file_properties

    async def yield_file(
        self,
        file_id: FileProperties,
        index: int,
        offset: int,
        first_part_cut: int,
        last_part_cut: int,
        part_count: int,
        chunk_size: int
    ):
        """
        Stream one HTTP byte range using a persistent Telethon iterator.

        The iterator is kept open while sequential chunks are consumed. If
        Telegram fails between chunks, resume from the next not-yet-yielded
        chunk rather than reopening the iterator for every chunk.
        """
        # A client may be removed from the workload map during reconnect.
        work_loads[index] = work_loads.get(index, 0) + 1
        current_part = 0
        retries = 5

        try:
            while current_part < part_count:
                chunk_offset = offset + current_part * chunk_size
                remaining_parts = part_count - current_part
                remaining_bytes = min(
                    remaining_parts * chunk_size,
                    file_id.file_size - chunk_offset
                )

                if remaining_bytes <= 0:
                    break

                stream = None
                try:
                    stream = self.client.iter_download(
                        file_id.message,
                        offset=chunk_offset,
                        limit=remaining_bytes,
                        chunk_size=chunk_size,
                        request_size=chunk_size,
                        file_size=file_id.file_size
                    )

                    part_count_before = current_part
                    async for raw_chunk in stream:
                        if not raw_chunk:
                            break

                        chunk = bytes(raw_chunk)
                        part_index = current_part
                        current_part += 1
                        retries = 5

                        if part_index == 0:
                            chunk = chunk[first_part_cut:]

                        if current_part == part_count:
                            chunk = chunk[:last_part_cut]

                        if chunk:
                            yield chunk

                        if current_part >= part_count:
                            break

                    # A short iterator can occur at EOF or after an upstream
                    # interruption. The next loop resumes at the next chunk.
                    if current_part >= part_count:
                        break

                    logger.warning(
                        "Telegram iterator ended early for file %s at part %s/%s; resuming",
                        getattr(file_id.message, "id", "unknown"),
                        current_part,
                        part_count
                    )
                    if current_part == part_count_before:
                        retries -= 1
                        if retries <= 0:
                            raise asyncio.TimeoutError(
                                "Telegram returned no chunks for the requested range"
                            )
                        await asyncio.sleep(min(2 ** (5 - retries), 15))

                except asyncio.CancelledError:
                    raise
                except FloodWaitError as e:
                    if retries <= 1:
                        raise
                    delay = max(int(getattr(e, "seconds", 5)), 1)
                    retries -= 1
                    logger.warning("Telegram FloodWait: %s seconds; client cooling down for new streams", delay)
                    mark_client_cooldown(self.client, delay)
                    # Keep this already-started stream alive; only new streams
                    # are routed away from this Telegram client.
                    await asyncio.sleep(delay)
                except RPCError as e:
                    if retries <= 1:
                        raise
                    delay = min(2 ** (5 - retries), 15)
                    retries -= 1
                    logger.warning(
                        "Telegram RPC error while streaming; resuming at byte %s in %s seconds: %s",
                        offset + current_part * chunk_size,
                        delay,
                        e
                    )
                    await asyncio.sleep(delay)
                except Exception:
                    if retries <= 1:
                        raise
                    delay = min(2 ** (5 - retries), 15)
                    retries -= 1
                    logger.exception(
                        "Telegram download interrupted; resuming at byte %s in %s seconds",
                        offset + current_part * chunk_size,
                        delay
                    )
                    await asyncio.sleep(delay)
                finally:
                    if stream is not None:
                        try:
                            await stream.close()
                        except Exception:
                            pass

        except asyncio.CancelledError:
            logger.info("File streaming cancelled")
            raise
        except Exception:
            logger.exception("File streaming failed")
            raise
        finally:
            logger.debug("Finished streaming after %s parts", current_part)
            work_loads[index] = max(0, work_loads.get(index, 0) - 1)

    async def close(self):
        """Stop the cache-maintenance task when this streamer is retired."""
        task = self._clean_task
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def clean_cache(self):

        while True:

            await asyncio.sleep(self.clean_timer)

            async with self._cache_lock:

                self.cached_file_ids.clear()

            logging.debug(
                "Cleaned file properties cache"
            )
