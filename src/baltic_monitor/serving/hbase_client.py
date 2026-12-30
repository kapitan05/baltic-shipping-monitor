"""HBase serving-layer client (HappyBase Thrift + in-memory backend for local tests)."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from typing import Any, Protocol

from baltic_monitor.contracts import (
    event_key,
    is_storm_condition,
    port_delay_key,
    reverse_mmsi,
    vessel_track_key,
)


def _b(val: Any) -> bytes:
    if val is None:
        return b""
    if isinstance(val, bytes):
        return val
    if isinstance(val, bool):
        return b"true" if val else b"false"
    return str(val).encode("utf-8")


def _s(val: bytes | None) -> str | None:
    if val is None or val == b"":
        return None
    return val.decode("utf-8")


def _f(val: bytes | None) -> float | None:
    txt = _s(val)
    return float(txt) if txt is not None else None


class RawHBaseBackend(Protocol):
    """Minimal subset of HappyBase table operations needed by HBaseStore."""

    def put_batch(self, table: str, items: Iterable[tuple[bytes, dict[bytes, bytes]]]) -> None: ...

    def get_row(self, table: str, row_key: bytes) -> dict[bytes, bytes]: ...

    def scan(
        self,
        table: str,
        *,
        row_prefix: bytes | None = None,
        row_start: bytes | None = None,
        row_stop: bytes | None = None,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, dict[bytes, bytes]]]: ...

    def close(self) -> None: ...


class InMemoryHBaseBackend:
    """Lexicographically sorted in-memory HBase backend for deterministic unit tests."""

    def __init__(self) -> None:
        self._tables: dict[str, dict[bytes, dict[bytes, bytes]]] = {}

    def put_batch(self, table: str, items: Iterable[tuple[bytes, dict[bytes, bytes]]]) -> None:
        tbl = self._tables.setdefault(table, {})
        for key, cols in items:
            row = tbl.setdefault(key, {})
            row.update(cols)

    def get_row(self, table: str, row_key: bytes) -> dict[bytes, bytes]:
        return dict(self._tables.get(table, {}).get(row_key, {}))

    def scan(
        self,
        table: str,
        *,
        row_prefix: bytes | None = None,
        row_start: bytes | None = None,
        row_stop: bytes | None = None,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, dict[bytes, bytes]]]:
        tbl = self._tables.get(table, {})
        emitted = 0
        for key in sorted(tbl.keys()):
            if row_prefix is not None and not key.startswith(row_prefix):
                continue
            if row_start is not None and key < row_start:
                continue
            if row_stop is not None and key >= row_stop:
                break
            yield key, dict(tbl[key])
            emitted += 1
            if limit is not None and emitted >= limit:
                break

    def close(self) -> None:
        return None


class HappyBaseBackend:
    """Live HBase Thrift (:9090) backend powered by happybase."""

    def __init__(self, host: str = "localhost", port: int = 9090) -> None:
        import happybase  # lazy import so local dev works without C thrift build

        self._conn = happybase.Connection(host=host, port=port)

    def put_batch(self, table: str, items: Iterable[tuple[bytes, dict[bytes, bytes]]]) -> None:
        tbl = self._conn.table(table)
        with tbl.batch(batch_size=200) as batch:
            for key, cols in items:
                batch.put(key, cols)

    def get_row(self, table: str, row_key: bytes) -> dict[bytes, bytes]:
        return dict(self._conn.table(table).row(row_key))

    def scan(
        self,
        table: str,
        *,
        row_prefix: bytes | None = None,
        row_start: bytes | None = None,
        row_stop: bytes | None = None,
        limit: int | None = None,
    ) -> Iterator[tuple[bytes, dict[bytes, bytes]]]:
        tbl = self._conn.table(table)
        yield from tbl.scan(
            row_prefix=row_prefix,
            row_start=row_start,
            row_stop=row_stop,
            limit=limit,
        )

    def close(self) -> None:
        self._conn.close()


class HBaseStore:
    """Typed domain API over the 5 HBase serving tables."""

    def __init__(self, backend: RawHBaseBackend) -> None:
        self.backend = backend

    @classmethod
    def connect(cls, host: str = "localhost", port: int = 9090) -> HBaseStore:
        return cls(HappyBaseBackend(host=host, port=port))

    @classmethod
    def in_memory(cls) -> HBaseStore:
        return cls(InMemoryHBaseBackend())

    def close(self) -> None:
        self.backend.close()

    # -- Speed layer writes -------------------------------------------------

    def upsert_vessel_states(self, rows: Iterable[dict[str, Any]]) -> int:
        state_items: list[tuple[bytes, dict[bytes, bytes]]] = []
        track_items: list[tuple[bytes, dict[bytes, bytes]]] = []
        for r in rows:
            mmsi = int(r["mmsi"])
            ts_ms = int(r["ts_external_ms"])
            rev_key = _b(reverse_mmsi(mmsi))
            state_cols = {
                b"s:mmsi": _b(mmsi),
                b"s:lat": _b(r["lat"]),
                b"s:lon": _b(r["lon"]),
                b"s:sog": _b(r.get("sog")),
                b"s:cog": _b(r.get("cog")),
                b"s:heading": _b(r.get("heading")),
                b"s:nav_stat": _b(r.get("nav_stat")),
                b"s:ts_external_ms": _b(ts_ms),
                b"s:point_id": _b(r.get("point_id")),
                b"w:wind_speed_10m": _b(r.get("wind_speed_10m")),
                b"w:wind_gusts_10m": _b(r.get("wind_gusts_10m")),
                b"w:wave_height": _b(r.get("wave_height")),
                b"w:is_storm": _b(bool(r.get("is_storm", False))),
            }
            state_items.append((rev_key, state_cols))

            trk_key = _b(vessel_track_key(mmsi, ts_ms))
            trk_cols = {
                b"p:lat": _b(r["lat"]),
                b"p:lon": _b(r["lon"]),
                b"p:sog": _b(r.get("sog")),
                b"p:cog": _b(r.get("cog")),
                b"p:nav_stat": _b(r.get("nav_stat")),
                b"p:ts_external_ms": _b(ts_ms),
            }
            track_items.append((trk_key, trk_cols))

        if state_items:
            self.backend.put_batch("vessel_state", state_items)
            self.backend.put_batch("vessel_track", track_items)
        return len(state_items)

    def upsert_weather_now(self, rows: Iterable[dict[str, Any]]) -> int:
        items: list[tuple[bytes, dict[bytes, bytes]]] = []
        for r in rows:
            gust = r.get("wind_gusts_10m")
            wave = r.get("wave_height")
            storm = is_storm_condition(
                float(gust) if gust is not None else None,
                float(wave) if wave is not None else None,
            )
            items.append(
                (
                    _b(r["point_id"]),
                    {
                        b"w:point_id": _b(r["point_id"]),
                        b"w:time_utc": _b(r.get("time_utc")),
                        b"w:lat": _b(r.get("lat")),
                        b"w:lon": _b(r.get("lon")),
                        b"w:wind_speed_10m": _b(r.get("wind_speed_10m")),
                        b"w:wind_gusts_10m": _b(gust),
                        b"w:precipitation": _b(r.get("precipitation")),
                        b"w:visibility": _b(r.get("visibility")),
                        b"w:wave_height": _b(wave),
                        b"w:is_storm": _b(storm),
                    },
                )
            )
        if items:
            self.backend.put_batch("weather_now", items)
        return len(items)

    # -- Batch serving writes -----------------------------------------------

    def upsert_port_delays(self, rows: Iterable[dict[str, Any]]) -> int:
        items: list[tuple[bytes, dict[bytes, bytes]]] = []
        for r in rows:
            key = _b(port_delay_key(r["port_to_visit"], r["dt"]))
            items.append(
                (
                    key,
                    {
                        b"d:port_to_visit": _b(r["port_to_visit"]),
                        b"d:dt": _b(r["dt"]),
                        b"d:arrivals_cnt": _b(r.get("arrivals_cnt")),
                        b"d:avg_delay_min": _b(r.get("avg_delay_min")),
                        b"d:median_delay_min": _b(r.get("median_delay_min")),
                        b"d:avg_wind_ms": _b(r.get("avg_wind_ms")),
                        b"d:avg_gust_ms": _b(r.get("avg_gust_ms")),
                        b"d:avg_wave_m": _b(r.get("avg_wave_m")),
                    },
                )
            )
        if items:
            self.backend.put_batch("port_delay_daily", items)
        return len(items)

    def upsert_events(self, rows: Iterable[dict[str, Any]], event_type: str = "D1_DARK") -> int:
        items: list[tuple[bytes, dict[bytes, bytes]]] = []
        for r in rows:
            key = _b(event_key(event_type, r["dt"], r["mmsi"]))
            items.append(
                (
                    key,
                    {
                        b"e:event_type": _b(event_type),
                        b"e:mmsi": _b(r["mmsi"]),
                        b"e:imo": _b(r.get("imo")),
                        b"e:vessel_name": _b(r.get("vessel_name")),
                        b"e:ship_category": _b(r.get("ship_category")),
                        b"e:gap_minutes": _b(r.get("gap_minutes")),
                        b"e:last_lat": _b(r.get("last_lat")),
                        b"e:last_lon": _b(r.get("last_lon")),
                        b"e:is_sanctioned": _b(bool(r.get("is_sanctioned", False))),
                        b"e:sanction_risk": _b(r.get("sanction_risk")),
                        b"e:dt": _b(r["dt"]),
                    },
                )
            )
        if items:
            self.backend.put_batch("events", items)
        return len(items)

    # -- Reads for speed-layer cache & dashboard ----------------------------

    def get_weather_now_map(self) -> dict[str, dict[str, Any]]:
        result: dict[str, dict[str, Any]] = {}
        for key, cols in self.backend.scan("weather_now"):
            pid = key.decode("utf-8")
            result[pid] = {
                "point_id": pid,
                "time_utc": _s(cols.get(b"w:time_utc")),
                "lat": _f(cols.get(b"w:lat")),
                "lon": _f(cols.get(b"w:lon")),
                "wind_speed_10m": _f(cols.get(b"w:wind_speed_10m")),
                "wind_gusts_10m": _f(cols.get(b"w:wind_gusts_10m")),
                "precipitation": _f(cols.get(b"w:precipitation")),
                "visibility": _f(cols.get(b"w:visibility")),
                "wave_height": _f(cols.get(b"w:wave_height")),
                "is_storm": _s(cols.get(b"w:is_storm")) == "true",
            }
        return result

    def get_vessel_state(self, mmsi: int | str) -> dict[str, Any] | None:
        cols = self.backend.get_row("vessel_state", _b(reverse_mmsi(mmsi)))
        if not cols:
            return None
        return _decode_vessel_state(cols)

    def scan_vessel_states(self, limit: int | None = None) -> list[dict[str, Any]]:
        return [
            _decode_vessel_state(cols)
            for _, cols in self.backend.scan("vessel_state", limit=limit)
        ]

    def scan_vessel_track(self, mmsi: int | str, limit: int = 50) -> list[dict[str, Any]]:
        prefix = _b(f"{reverse_mmsi(mmsi)}#")
        out: list[dict[str, Any]] = []
        for _, cols in self.backend.scan("vessel_track", row_prefix=prefix, limit=limit):
            out.append(
                {
                    "lat": _f(cols.get(b"p:lat")),
                    "lon": _f(cols.get(b"p:lon")),
                    "sog": _f(cols.get(b"p:sog")),
                    "cog": _f(cols.get(b"p:cog")),
                    "nav_stat": _s(cols.get(b"p:nav_stat")),
                    "ts_external_ms": int(_s(cols.get(b"p:ts_external_ms")) or 0),
                }
            )
        return out

    def scan_port_delays(self, locode: str | None = None) -> list[dict[str, Any]]:
        prefix = _b(f"{locode.strip().upper()}#") if locode else None
        out: list[dict[str, Any]] = []
        for _, cols in self.backend.scan("port_delay_daily", row_prefix=prefix):
            out.append(
                {
                    "port_to_visit": _s(cols.get(b"d:port_to_visit")),
                    "dt": _s(cols.get(b"d:dt")),
                    "arrivals_cnt": int(_s(cols.get(b"d:arrivals_cnt")) or 0),
                    "avg_delay_min": _f(cols.get(b"d:avg_delay_min")),
                    "median_delay_min": _f(cols.get(b"d:median_delay_min")),
                    "avg_wind_ms": _f(cols.get(b"d:avg_wind_ms")),
                    "avg_gust_ms": _f(cols.get(b"d:avg_gust_ms")),
                    "avg_wave_m": _f(cols.get(b"d:avg_wave_m")),
                }
            )
        return out

    def scan_events(self, event_type: str | None = None) -> list[dict[str, Any]]:
        prefix = _b(f"{event_type.strip().upper()}#") if event_type else None
        out: list[dict[str, Any]] = []
        for _, cols in self.backend.scan("events", row_prefix=prefix):
            out.append(
                {
                    "event_type": _s(cols.get(b"e:event_type")),
                    "mmsi": int(_s(cols.get(b"e:mmsi")) or 0),
                    "imo": _s(cols.get(b"e:imo")),
                    "vessel_name": _s(cols.get(b"e:vessel_name")),
                    "ship_category": _s(cols.get(b"e:ship_category")),
                    "gap_minutes": _f(cols.get(b"e:gap_minutes")),
                    "last_lat": _f(cols.get(b"e:last_lat")),
                    "last_lon": _f(cols.get(b"e:last_lon")),
                    "is_sanctioned": _s(cols.get(b"e:is_sanctioned")) == "true",
                    "sanction_risk": _s(cols.get(b"e:sanction_risk")),
                    "dt": _s(cols.get(b"e:dt")),
                }
            )
        return out


def _decode_vessel_state(cols: dict[bytes, bytes]) -> dict[str, Any]:
    return {
        "mmsi": int(_s(cols.get(b"s:mmsi")) or 0),
        "lat": _f(cols.get(b"s:lat")),
        "lon": _f(cols.get(b"s:lon")),
        "sog": _f(cols.get(b"s:sog")),
        "cog": _f(cols.get(b"s:cog")),
        "heading": _s(cols.get(b"s:heading")),
        "nav_stat": _s(cols.get(b"s:nav_stat")),
        "ts_external_ms": int(_s(cols.get(b"s:ts_external_ms")) or 0),
        "point_id": _s(cols.get(b"s:point_id")),
        "wind_speed_10m": _f(cols.get(b"w:wind_speed_10m")),
        "wind_gusts_10m": _f(cols.get(b"w:wind_gusts_10m")),
        "wave_height": _f(cols.get(b"w:wave_height")),
        "is_storm": _s(cols.get(b"w:is_storm")) == "true",
    }
