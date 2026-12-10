
# (c) adarsh-goel

import sys
import asyncio
import logging
import importlib.util

# Monkey-patch TelethonFakeTLS to add missing wait_closed method
# This must be done before importing any telethon modules
try:
    from TelethonFakeTLS.FakeTLS.TLSInOut import FakeTLSStreamWriter
    if not hasattr(FakeTLSStreamWriter, 'wait_closed'):
        async def _wait_closed(self):
            if hasattr(self.upstream, 'wait_closed'):
                await self.upstream.wait_closed()
        FakeTLSStreamWriter.wait_closed = _wait_closed
        logging.getLogger(__name__).info("Patched FakeTLSStreamWriter with wait_closed method")
except ImportError:
    pass  # TelethonFakeTLS not installed yet, will be patched on next import

from pathlib import Path
from aiohttp import web

from .bot import StreamBot, multi_clients, work_loads
from .bot.clients import initialize_clients
from .vars import Var
from .server import web_server
from .utils.keepalive import ping_server
from .utils.youtube_proxy_pool import start_youtube_proxy_pool, stop_youtube_proxy_pool

# Log masked token for verification (first 10 chars + last 4)
if Var.BOT_TOKEN:
    masked = Var.BOT_TOKEN[:10] + "..." + Var.BOT_TOKEN[-4:] if len(Var.BOT_TOKEN) > 14 else "***"
    logging.info("BOT_TOKEN loaded: %s", masked)
else:
    logging.error("BOT_TOKEN not set!")


logger = logging.getLogger(__name__)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

logging.getLogger("aiohttp").setLevel(logging.ERROR)
logging.getLogger("aiohttp.web").setLevel(logging.ERROR)
logging.getLogger("telethon").setLevel(logging.INFO)

logging.info("Starting DL Upload Host...")

PLUGIN_DIR = Path(__file__).resolve().parent / "bot" / "plugins"


async def load_plugins():
    """Load all bot plugins."""

    print("\n")
    print("--------------------------- Importing Plugins ---------------------------")

    if not PLUGIN_DIR.exists():
        logging.warning("Plugin directory does not exist")
        return

    files = sorted(PLUGIN_DIR.glob("*.py"))

    for plugin_file in files:

        if plugin_file.name.startswith("_"):
            continue

        plugin_name = plugin_file.stem
        module_name = f"Adarsh.bot.plugins.{plugin_name}"

        try:
            spec = importlib.util.spec_from_file_location(
                module_name,
                plugin_file
            )

            if spec is None or spec.loader is None:
                raise ImportError(
                    f"Cannot load plugin: {plugin_name}"
                )

            module = importlib.util.module_from_spec(spec)

            sys.modules[module_name] = module

            spec.loader.exec_module(module)

            print(f"Imported => {plugin_name}")

        except Exception:
            logging.warning(
                "Plugin loading failed (non-fatal): %s",
                plugin_name,
                exc_info=True
            )

    print("------------------------------ DONE ------------------------------")


async def monitor_bot_sessions():
    """Reconnect missing bot clients without disrupting healthy streaming clients."""
    from .bot.clients import initialize_clients

    while True:
        await asyncio.sleep(60)
        try:
            active = {
                idx: client for idx, client in multi_clients.items()
                if isinstance(idx, int) and client.is_connected()
            }
            configured = [
                idx for idx, client in multi_clients.items()
                if isinstance(idx, int)
            ]
            if not active or len(active) != len(configured):
                logger.warning(
                    "Telegram client pool changed: connected=%s configured=%s; "
                    "attempting to restore only missing clients",
                    sorted(active), sorted(configured)
                )
                await initialize_clients()
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Session monitor error")
            await asyncio.sleep(30)


async def start_services():

    app_runner = None
    ping_task = None
    bot_init_task = None

    try:

        # Start web server FIRST (so health checks pass immediately)
        print("-------------------- Initializing Web Server --------------------")

        app = await web_server()

        app_runner = web.AppRunner(app)

        await app_runner.setup()

        bind_address = (
            "0.0.0.0"
            if Var.ON_HEROKU
            else Var.BIND_ADRESS
        )

        site = web.TCPSite(
            app_runner,
            bind_address,
            Var.PORT
        )

        await site.start()

        # Maintain a fresh YouTube proxy pool independently of playback.
        # Telegram streaming continues if MongoDB or the proxy source is unavailable.
        try:
            await start_youtube_proxy_pool(Var.DATABASE_URL, Var.name)
        except Exception:
            logger.exception("Dynamic YouTube proxy pool could not start; configured proxy fallback remains available")

        print("----------------------------- DONE -----------------------------")
        print()

        print("------------------------------------------------------------------")
        print("Follow: https://github.com/adarsh-goel")
        print("------------------------------------------------------------------")
        print()

        print("----------------------- Service Started -------------------------")

        print(f"Server IP  =>> {bind_address}:{Var.PORT}")

        if Var.ON_HEROKU:
            print(f"App URL    =>> {Var.FQDN}")

        print("------------------------------------------------------------------")

        print(
            "Give a star: "
            "https://github.com/adarsh-goel/filestreambot-pro"
        )

        print("------------------------------------------------------------------")

        # Initialize Telegram clients in BACKGROUND with retries
        print("\n")
        print("------------------- Initializing Telegram Bot -------------------")

        async def init_bot_with_retry():
            attempt = 0
            while True:
                attempt += 1
                try:
                    logging.info("Initializing Telegram client pool (attempt %s)", attempt)
                    await initialize_clients()

                    active_clients = {
                        idx: client for idx, client in multi_clients.items()
                        if isinstance(idx, int) and client.is_connected()
                    }
                    if not active_clients:
                        raise RuntimeError(
                            "No Telethon bot clients connected; waiting before retry"
                        )

                    # Prefer the primary bot, but accept any connected MULTI_TOKEN
                    # bot as the active identity when the primary is FloodWait-limited.
                    active_index = 0 if 0 in active_clients else min(active_clients)
                    active_bot = active_clients[active_index]
                    bot_info = await active_bot.get_me()
                    if active_index != 0:
                        logger.warning(
                            "Primary bot unavailable; using additional bot client %s "
                            "(@%s) for Telegram streaming",
                            active_index, getattr(bot_info, "username", None)
                        )
                        # Keep legacy imports of StreamBot pointed at a live client.
                        import Adarsh.bot as bot_module
                        bot_module.StreamBot = active_bot
                    else:
                        logger.info(
                            "Primary bot health check passed: @%s",
                            getattr(bot_info, "username", None)
                        )

                    # Start the auxiliary Pyrogram client independently. Its failure
                    # must not disable the connected Telethon streaming pool.
                    try:
                        pyro = multi_clients.get("pyro")
                        if pyro and not pyro.is_connected:
                            await pyro.start()
                            logger.info("Pyrogram auxiliary client started")
                    except Exception as error:
                        logger.warning(
                            "Pyrogram auxiliary client could not start; "
                            "Telethon streaming remains available: %s", error
                        )

                    try:
                        await load_plugins()
                    except Exception:
                        logger.exception("Plugin loading failed (non-fatal)")

                    print("------------------------------ DONE ------------------------------")
                    print()
                    print(f"Bot        =>> {bot_info.first_name}")
                    print(f"Owner      =>> {Var.OWNER_USERNAME}")
                    print(
                        "Streaming clients =>> "
                        + ", ".join(str(idx) for idx in sorted(active_clients))
                    )
                    print("------------------------------------------------------------------")

                    asyncio.create_task(monitor_bot_sessions())
                    return

                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    delay = min(30 * (2 ** min(attempt - 1, 2)), 120)
                    logger.warning(
                        "Telegram client initialization attempt %s failed: %s; "
                        "retrying in %ss",
                        attempt, error, delay
                    )
                    await asyncio.sleep(delay)


        # Start bot initialization in background
        bot_init_task = asyncio.create_task(init_bot_with_retry())

        # Keep Alive
        if Var.ON_HEROKU:

            print("------------------ Starting Keep Alive Service ------------------")

            ping_task = asyncio.create_task(ping_server())

        # Keep the application alive
        await asyncio.Event().wait()

    except asyncio.CancelledError:

        logging.info("Service cancellation received")
        raise

    except Exception:

        logging.exception("Application startup/runtime failed")
        raise

    finally:

        logging.info("Shutting down services...")

        try:
            await stop_youtube_proxy_pool()
        except Exception:
            logging.exception("YouTube proxy pool shutdown failed")


        if bot_init_task and not bot_init_task.done():
            bot_init_task.cancel()
            try:
                await bot_init_task
            except asyncio.CancelledError:
                pass
            except Exception:
                logging.exception("Bot init shutdown error")

        if ping_task:
            ping_task.cancel()

            try:
                await ping_task
            except asyncio.CancelledError:
                pass
            except Exception:
                logging.exception("Keepalive shutdown error")

        if app_runner:
            await app_runner.cleanup()

        # Disconnect all Telethon clients
        for client_id, client in list(multi_clients.items()):

            try:
                if client.is_connected():
                    await client.disconnect()

                logging.info(
                    "Telegram client %s disconnected",
                    client_id
                )

            except Exception:
                logging.exception(
                    "Failed to disconnect client %s",
                    client_id
                )

        multi_clients.clear()
        work_loads.clear()

        logging.info("Shutdown completed")


if __name__ == "__main__":

    try:
        asyncio.run(start_services())

    except KeyboardInterrupt:
        logging.info("Service stopped by user")

    except Exception:
        logging.exception("Application exited with an error")
