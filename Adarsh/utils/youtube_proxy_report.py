"""Print a ranked report of the MongoDB-backed YouTube proxy pool.

Run from the repository root:
    python -m Adarsh.utils.youtube_proxy_report

Environment:
    DATABASE_URL - MongoDB connection string (required)
    name          - MongoDB database name (defaults to file2linkbot)
"""
import asyncio
import os
from datetime import datetime

import motor.motor_asyncio


def _format_time(value):
    if not value:
        return "-"
    if isinstance(value, datetime):
        return value.astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    return str(value)


async def main():
    mongo_uri = os.getenv("DATABASE_URL")
    if not mongo_uri:
        raise SystemExit("DATABASE_URL is required")

    database_name = os.getenv("name", "file2linkbot")
    client = motor.motor_asyncio.AsyncIOMotorClient(
        mongo_uri, serverSelectionTimeoutMS=8000, tz_aware=True
    )
    try:
        collection = client[database_name].youtube_proxies
        records = await collection.find(
            {},
            {
                "_id": 0,
                "proxy_url": 1,
                "country": 1,
                "country_code": 1,
                "status": 1,
                "latency_ms": 1,
                "success_count": 1,
                "failure_count": 1,
                "last_checked": 1,
                "last_ytdlp_success": 1,
                "cooldown_until": 1,
            },
        ).to_list(length=1000)

        for item in records:
            successes = int(item.get("success_count") or 0)
            failures = int(item.get("failure_count") or 0)
            attempts = successes + failures
            item["runtime_success_rate"] = successes / attempts * 100 if attempts else None

        records.sort(key=lambda item: (
            item.get("status") != "yt_dlp_ok",
            item.get("latency_ms") is None,
            item.get("latency_ms") if item.get("latency_ms") is not None else float("inf"),
            -(item.get("runtime_success_rate") if item.get("runtime_success_rate") is not None else -1),
        ))

        if not records:
            print("No proxy records found. Wait for the background yt-dlp scan to populate the pool.")
            return

        headers = ("#", "Proxy", "Country", "Status", "yt-dlp ms", "Runtime OK", "Last checked")
        rows = []
        for index, item in enumerate(records, 1):
            attempts = (item.get("success_count") or 0) + (item.get("failure_count") or 0)
            rate = item.get("runtime_success_rate")
            runtime = f"{item.get('success_count', 0)}/{attempts} ({rate:.1f}%)" if rate is not None else "no runtime samples"
            country = item.get("country_code") or item.get("country") or "-"
            rows.append((
                str(index),
                item.get("proxy_url", "-"),
                str(country),
                str(item.get("status", "-")),
                str(item.get("latency_ms", "-")),
                runtime,
                _format_time(item.get("last_checked")),
            ))

        widths = [max(len(headers[i]), *(len(row[i]) for row in rows)) for i in range(len(headers))]
        print(" | ".join(headers[i].ljust(widths[i]) for i in range(len(headers))))
        print("-+-".join("-" * width for width in widths))
        for row in rows:
            print(" | ".join(row[i].ljust(widths[i]) for i in range(len(headers))))

        healthy = [item for item in records if item.get("status") == "yt_dlp_ok"]
        print()
        print(f"Total records: {len(records)} | yt-dlp healthy: {len(healthy)}")
        print("Ranking: healthy first, lower yt-dlp extraction latency first, runtime success rate as tie-breaker.")
        print("Note: this measures metadata extraction, not sustained media download throughput.")
    finally:
        client.close()


if __name__ == "__main__":
    asyncio.run(main())
