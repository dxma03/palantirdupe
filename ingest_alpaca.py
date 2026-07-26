from __future__ import annotations

import argparse
import asyncio
import json
import os
import random
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import aiofiles
import websockets
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("APCA_API_KEY_ID")
API_SECRET = os.getenv("APCA_API_SECRET_KEY")
STOCK_FEED = os.getenv("ALPACA_STOCK_FEED", "iex").lower()

COMPANY_UNIVERSE = [
    "AAPL", "MSFT", "NVDA", "AMD", "AMZN", "META", "GOOGL", "TSLA",
    "JPM", "BAC", "GS", "XOM", "CVX", "LLY", "UNH", "WMT", "COST",
    "NFLX", "AVGO", "ORCL", "CRM", "INTC", "QCOM", "MU",
]

BENCHMARKS = ["SPY", "QQQ", "XLK", "XLF", "XLE", "XLV", "XLY"]
PRICE_SYMBOLS = sorted(set(COMPANY_UNIVERSE + BENCHMARKS))

STOCK_URL = f"wss://stream.data.alpaca.markets/v2/{STOCK_FEED}"
NEWS_URL = "wss://stream.data.alpaca.markets/v1beta1/news"
TEST_URL = "wss://stream.data.alpaca.markets/v2/test"

RAW_DIRECTORY = Path("data/raw")
RAW_DIRECTORY.mkdir(parents=True, exist_ok=True)


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds").replace(
        "+00:00", "Z"
    )


def parse_messages(raw_frame: str | bytes) -> list[dict[str, Any]]:
    if isinstance(raw_frame, bytes):
        raw_frame = raw_frame.decode("utf-8")
    parsed = json.loads(raw_frame)
    if not isinstance(parsed, list):
        raise ValueError(f"Expected a JSON array, received {type(parsed)}")
    return parsed


def contains_status(messages: list[dict[str, Any]], expected: str) -> bool:
    return any(
        message.get("T") == "success" and message.get("msg") == expected
        for message in messages
    )


def contains_error(messages: list[dict[str, Any]]) -> bool:
    return any(message.get("T") == "error" for message in messages)


async def raw_jsonl_writer(
    queue: asyncio.Queue[dict[str, Any]], output_path: Path
) -> None:
    writes_since_flush = 0
    async with aiofiles.open(output_path, "a", encoding="utf-8") as file:
        try:
            while True:
                record = await queue.get()
                try:
                    await file.write(
                        json.dumps(record, ensure_ascii=False, separators=(",", ":"))
                        + "\n"
                    )
                    writes_since_flush += 1
                    if writes_since_flush >= 100:
                        await file.flush()
                        writes_since_flush = 0
                finally:
                    queue.task_done()
        finally:
            await file.flush()


async def receive_and_record(
    websocket: Any,
    stream_name: str,
    write_queue: asyncio.Queue[dict[str, Any]],
    timeout_seconds: float | None = None,
) -> tuple[str, list[dict[str, Any]]]:
    receive = websocket.recv()
    raw_frame = (
        await receive
        if timeout_seconds is None
        else await asyncio.wait_for(receive, timeout=timeout_seconds)
    )

    raw_text = raw_frame.decode("utf-8") if isinstance(raw_frame, bytes) else raw_frame
    await write_queue.put(
        {
            "stream": stream_name,
            "received_at_utc": utc_now(),
            "received_at_ns": time.time_ns(),
            "received_monotonic_ns": time.perf_counter_ns(),
            "raw_frame": raw_text,
        }
    )
    return raw_text, parse_messages(raw_text)


async def authenticate_and_subscribe(
    websocket: Any,
    stream_name: str,
    subscription: dict[str, Any],
    write_queue: asyncio.Queue[dict[str, Any]],
) -> None:
    raw, messages = await receive_and_record(
        websocket, stream_name, write_queue, timeout_seconds=10
    )
    print(f"\n[{stream_name}] SERVER:\n{raw}")
    if not contains_status(messages, "connected"):
        raise RuntimeError(f"{stream_name}: missing connected confirmation")

    await websocket.send(
        json.dumps({"action": "auth", "key": API_KEY, "secret": API_SECRET})
    )
    raw, messages = await receive_and_record(
        websocket, stream_name, write_queue, timeout_seconds=10
    )
    print(f"\n[{stream_name}] AUTH:\n{raw}")
    if contains_error(messages) or not contains_status(messages, "authenticated"):
        raise RuntimeError(f"{stream_name}: authentication failed: {raw}")

    await websocket.send(json.dumps(subscription))
    raw, messages = await receive_and_record(
        websocket, stream_name, write_queue, timeout_seconds=10
    )
    print(f"\n[{stream_name}] SUBSCRIPTION:\n{raw}")
    if contains_error(messages):
        raise RuntimeError(f"{stream_name}: subscription failed: {raw}")


async def stream_endpoint(
    stream_name: str,
    url: str,
    subscription: dict[str, Any],
    write_queue: asyncio.Queue[dict[str, Any]],
) -> None:
    reconnect_delay = 1.0
    frame_count = 0

    while True:
        try:
            print(f"[{stream_name}] Connecting to {url}")
            async with websockets.connect(
                url,
                open_timeout=10,
                close_timeout=5,
                ping_interval=20,
                ping_timeout=20,
                max_size=10_000_000,
            ) as websocket:
                await authenticate_and_subscribe(
                    websocket, stream_name, subscription, write_queue
                )
                reconnect_delay = 1.0
                print(f"[{stream_name}] Streaming successfully.")

                while True:
                    raw, messages = await receive_and_record(
                        websocket, stream_name, write_queue
                    )
                    frame_count += 1
                    has_news = any(message.get("T") == "n" for message in messages)
                    if frame_count <= 20 or has_news:
                        print(f"\n[{stream_name}] DATA:\n{raw}")
                    elif frame_count % 1_000 == 0:
                        print(f"[{stream_name}] Received {frame_count:,} frames.")

        except asyncio.CancelledError:
            raise
        except Exception as error:
            sleep_for = reconnect_delay + random.uniform(0, 0.5)
            print(
                f"[{stream_name}] Connection error: {error!r}. "
                f"Reconnecting in {sleep_for:.1f}s."
            )
            await asyncio.sleep(sleep_for)
            reconnect_delay = min(reconnect_delay * 2, 30.0)


async def run(test_mode: bool) -> None:
    if not API_KEY or not API_SECRET:
        raise RuntimeError(
            "Missing APCA_API_KEY_ID or APCA_API_SECRET_KEY in .env"
        )

    date_string = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    output_path = RAW_DIRECTORY / f"alpaca_frames_{date_string}.jsonl"
    write_queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100_000)
    writer_task = asyncio.create_task(raw_jsonl_writer(write_queue, output_path))

    if test_mode:
        stream_tasks = [
            asyncio.create_task(
                stream_endpoint(
                    "stock-test",
                    TEST_URL,
                    {"action": "subscribe", "trades": ["FAKEPACA"]},
                    write_queue,
                )
            )
        ]
    else:
        stream_tasks = [
            asyncio.create_task(
                stream_endpoint(
                    f"stocks-{STOCK_FEED}",
                    STOCK_URL,
                    {
                        "action": "subscribe",
                        "quotes": PRICE_SYMBOLS,
                        "trades": PRICE_SYMBOLS,
                    },
                    write_queue,
                )
            ),
            asyncio.create_task(
                stream_endpoint(
                    "news",
                    NEWS_URL,
                    {"action": "subscribe", "news": COMPANY_UNIVERSE},
                    write_queue,
                )
            ),
        ]

    print(f"Writing raw frames to: {output_path.resolve()}")
    try:
        await asyncio.gather(*stream_tasks)
    finally:
        for task in stream_tasks:
            task.cancel()
        await asyncio.gather(*stream_tasks, return_exceptions=True)
        await write_queue.join()
        writer_task.cancel()
        await asyncio.gather(writer_task, return_exceptions=True)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--test",
        action="store_true",
        help="Use Alpaca's always-on FAKEPACA stream.",
    )
    arguments = parser.parse_args()
    asyncio.run(run(test_mode=arguments.test))


if __name__ == "__main__":
    main()
