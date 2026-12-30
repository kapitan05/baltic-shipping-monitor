"""Coverage test of the aisstream.io websocket for the Gulf of Gdansk.

Reads AISSTREAM_API_KEY from the environment or from a .env file; the key is never printed.
Usage: uv run --no-project --with websockets python scripts/test_aisstream.py [seconds]
"""

import asyncio
import collections
import json
import os
import pathlib
import sys
import time

import websockets

URL = "wss://stream.aisstream.io/v0/stream"
GDANSK = (54.2, 55.0, 18.3, 19.8)  # lat_min, lat_max, lon_min, lon_max
SOUTH_BALTIC = (53.8, 56.0, 13.5, 21.0)


def load_key() -> str:
    key = os.environ.get("AISSTREAM_API_KEY")
    if not key:
        for env in (pathlib.Path(".env"), pathlib.Path.home() / "bigdata/.env"):
            if env.exists():
                for line in env.read_text().splitlines():
                    if line.startswith("AISSTREAM_API_KEY="):
                        key = line.split("=", 1)[1].strip().strip("'\"")
    if not key or key == "PASTE_KEY_HERE":
        sys.exit("AISSTREAM_API_KEY not set")
    return key


def in_box(box: tuple[float, float, float, float], lat: float, lon: float) -> bool:
    return box[0] <= lat <= box[1] and box[2] <= lon <= box[3]


async def run(duration: int) -> None:
    key = load_key()
    types: collections.Counter[str] = collections.Counter()
    seen_all: set[int] = set()
    seen_gdansk: set[int] = set()
    moving: set[int] = set()
    slow: set[int] = set()
    disconnects = 0
    t0 = time.time()
    while time.time() - t0 < duration:
        try:
            async with websockets.connect(URL, open_timeout=10) as ws:
                sub = {
                    "APIKey": key,
                    "BoundingBoxes": [
                        [[SOUTH_BALTIC[0], SOUTH_BALTIC[2]], [SOUTH_BALTIC[1], SOUTH_BALTIC[3]]]
                    ],
                }
                await ws.send(json.dumps(sub))  # must be sent within 3 s
                while time.time() - t0 < duration:
                    msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=60))
                    types[msg.get("MessageType", "error")] += 1
                    meta = msg.get("MetaData", {})
                    lat, lon, mmsi = meta.get("latitude"), meta.get("longitude"), meta.get("MMSI")
                    if lat is None:
                        continue
                    seen_all.add(mmsi)
                    if in_box(GDANSK, lat, lon):
                        seen_gdansk.add(mmsi)
                        pos = msg.get("Message", {}).get("PositionReport")
                        if pos:
                            (moving if (pos.get("Sog") or 0) > 0.5 else slow).add(mmsi)
        except Exception as exc:  # reconnect on any network error
            disconnects += 1
            print(f"reconnect after {type(exc).__name__}")
            await asyncio.sleep(3)
    elapsed = time.time() - t0
    total = sum(types.values())
    print(f"duration {elapsed:.0f}s, messages {total} ({total / elapsed * 60:.0f}/min)")
    print("message types:", dict(types.most_common()))
    print(f"southern Baltic MMSI: {len(seen_all)}")
    print(f"Gulf of Gdansk MMSI: {len(seen_gdansk)} (moving {len(moving)}, slow/anchored {len(slow)})")
    print("disconnects:", disconnects)


if __name__ == "__main__":
    asyncio.run(run(int(sys.argv[1]) if len(sys.argv) > 1 else 300))
