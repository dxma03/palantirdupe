# palantirdupe

Experimental real-time news-to-market forecasting system.

## Layer 1: Alpaca ingestion

The first layer opens independent Alpaca WebSocket connections for:

- real-time stock quotes and trades for a focused US equity universe plus sector benchmarks;
- real-time news for the company universe;
- Alpaca's always-on `FAKEPACA` test stream.

Every incoming WebSocket frame is preserved unchanged inside a JSONL ingestion envelope containing local wall-clock and monotonic receipt timestamps. The process reconnects with exponential backoff and records authentication and subscription frames as well as market data.

## Setup

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
```

Add your Alpaca credentials to `.env`:

```text
APCA_API_KEY_ID=...
APCA_API_SECRET_KEY=...
ALPACA_STOCK_FEED=iex
```

Use `sip` instead of `iex` only when the account has real-time SIP access.

## Smoke test

```bash
python ingest_alpaca.py --test
```

This subscribes to Alpaca's synthetic `FAKEPACA` stream, which runs outside market hours.

## Run live ingestion

```bash
python ingest_alpaca.py
```

Raw frames are written to:

```text
data/raw/alpaca_frames_YYYY-MM-DD.jsonl
```

Each line contains:

```json
{
  "stream": "stocks-iex",
  "received_at_utc": "2026-07-26T20:00:01.123456Z",
  "received_at_ns": 1785096001123456000,
  "received_monotonic_ns": 4928436123456,
  "raw_frame": "[{\"T\":\"q\",\"S\":\"NVDA\",...}]"
}
```

`raw_frame` is the exact text received from Alpaca. Parsing and normalization belong in the next layer.
