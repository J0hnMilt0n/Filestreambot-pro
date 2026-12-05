"""Generate persistent Telethon StringSession values for the bot tokens.

Run this locally after setting API_ID, API_HASH, BOT_TOKEN and any MULTI_TOKEN*
variables (for example in a local .env file). Copy the printed session values
into Koyeb secrets. Never commit or share the generated values.
"""
import asyncio
import os

from dotenv import load_dotenv
from telethon import TelegramClient
from telethon.sessions import StringSession


load_dotenv()


def configured_tokens():
    tokens = []
    primary = os.getenv("BOT_TOKEN", "").strip()
    if primary:
        tokens.append(("TELETHON_SESSION", "primary bot", primary))

    additional = sorted(
        (
            (name, value.strip())
            for name, value in os.environ.items()
            if name.startswith("MULTI_TOKEN") and value.strip()
        ),
        key=lambda item: item[0],
    )
    for index, (_, token) in enumerate(additional, start=1):
        tokens.append((f"TELETHON_SESSION_{index}", f"additional bot {index}", token))
    return tokens


async def main():
    api_id = int(os.getenv("API_ID", "0"))
    api_hash = os.getenv("API_HASH", "").strip()
    if not api_id or not api_hash:
        raise SystemExit("Set API_ID and API_HASH before running this script.")

    tokens = configured_tokens()
    if not tokens:
        raise SystemExit("Set BOT_TOKEN and/or MULTI_TOKEN* before running this script.")

    for env_name, label, token in tokens:
        if os.getenv(env_name, "").strip():
            print(f"Skipping {label}: {env_name} is already configured.")
            continue

        client = TelegramClient(
            StringSession(),
            api_id,
            api_hash,
            request_retries=2,
            connection_retries=3,
            retry_delay=3,
            receive_updates=False,
        )
        try:
            print(f"Authorizing {label}...")
            await client.start(bot_token=token)
            print(f"{env_name}={client.session.save()}")
        except Exception as error:
            print(f"Could not generate {env_name}: {type(error).__name__}: {error}")
        finally:
            if client.is_connected():
                await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())
