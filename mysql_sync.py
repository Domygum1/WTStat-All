"""Optional, retryable mirror of the local sampler database to MySQL.

SQLite remains the source of truth.  A per-database outbox records changed
sessions in the same transaction as the sampler's existing writes.
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path

from battle_ratings import session_up_tiers


REPLAY_COLUMNS = ("sid", "start_utc", "map", "mode", "group_name", "last_part",
                  "status", "error", "player_count", "match_br", "processed_at",
                  "team_br_json", "br_ceiling_tick")
LEGACY_MATCH_COLUMNS = ("sid", "start_utc", "map", "mode", "player_count", "last_part",
                        "processed_at", "match_br_min", "match_br_max", "team1_br_min",
                        "team1_br_max", "team1_average_squad_br", "team2_br_min",
                        "team2_br_max", "team2_average_squad_br")
MATCH_AVERAGE_COLUMNS = ("match_average_player_br", "team1_average_player_br",
                         "team2_average_player_br")
MATCH_COLUMNS = (*LEGACY_MATCH_COLUMNS, *MATCH_AVERAGE_COLUMNS)
SAMPLE_COLUMNS = ("sid", "uid", "player_name", "country", "country_code",
                  "country_name", "squad_br", "match_br", "mode", "squad_countries",
                  "squad_country_codes", "squad_country_names", "party_key",
                  "configured_vehicles", "stats_json", "team")
MYSQL_SAMPLE_COLUMNS = (*SAMPLE_COLUMNS, "up_tier")
SAMPLE_SQD_COLUMNS = ("sid", "first_uid", "uid", "player_name", "country", "squad_br", "match_br",
                      "mode", "party_key", "vehicles", "stat", "extra", "grouped", "up_tier")
SQUAD_EXTRA_COLUMNS = tuple(name for name in SAMPLE_COLUMNS if name not in SAMPLE_SQD_COLUMNS
                            and name not in ("configured_vehicles", "stats_json"))
SAMPLE_JSON_COLUMNS = ("squad_countries", "squad_country_codes", "squad_country_names",
                       "configured_vehicles", "stats_json")

CONFIG_NAME = "mysql_sync.local.json"
_state_lock = threading.Lock()
_state = {"enabled": False, "connected": False, "pending": 0, "uploaded": 0,
          "last_error": None}
_stop = threading.Event()
_worker: threading.Thread | None = None


def status() -> dict:
    with _state_lock:
        return dict(_state)


def _set_state(**values) -> None:
    with _state_lock:
        _state.update(values)


def load_config(root: Path) -> dict | None:
    path = root / CONFIG_NAME
    if not path.exists():
        return None
    data = json.loads(path.read_text(encoding="utf-8-sig"))
    if not isinstance(data, dict):
        raise ValueError(f"{CONFIG_NAME} 必须是 JSON 对象。")
    host = str(data.get("host") or "").strip()
    if not host:
        return None
    user = str(data.get("user") or "").strip()
    password = data.get("password")
    database = str(data.get("database") or "wtstat_all").strip()
    port = data.get("port", 3306)
    if not user or not isinstance(password, str) or not password:
        raise ValueError(f"{CONFIG_NAME} 已填写 host，还需要 user 和 password。")
    if database != "wtstat_all":
        raise ValueError("目前同步目标数据库只能是 wtstat_all。")
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= 65535:
        raise ValueError(f"{CONFIG_NAME} 的 port 必须是 1–65535 的整数。")
    return {"host": host, "port": port, "database": database,
            "user": user, "password": password}


@contextmanager
def _local_connection(main_db: Path, battle_db: Path):
    connection = sqlite3.connect(main_db, timeout=30)
    try:
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=30000")
        connection.execute("ATTACH DATABASE ? AS battle", (str(battle_db),))
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def _trigger(connection: sqlite3.Connection, schema: str, table: str, event: str,
             name: str) -> None:
    reference = "OLD" if event == "DELETE" else "NEW"
    connection.execute(
        f"CREATE TRIGGER IF NOT EXISTS {schema}.{name} AFTER {event} ON {table} "
        "BEGIN INSERT INTO mysql_sync_outbox(sid,generation) "
        f"VALUES({reference}.sid,1) ON CONFLICT(sid) DO UPDATE "
        "SET generation=generation+1; END")


def clear_mirrored_tables(connection: sqlite3.Connection) -> None:
    """Queue each affected session without firing a trigger for every deleted row."""
    for schema, table in (("main", "samples"), ("main", "replays"), ("battle", "matches")):
        trigger = f"mysql_sync_{table}_delete"
        has_trigger = connection.execute(
            f"SELECT 1 FROM {schema}.sqlite_schema WHERE type='trigger' AND name=?",
            (trigger,)).fetchone()
        if has_trigger:
            connection.execute(
                f"INSERT INTO {schema}.mysql_sync_outbox(sid,generation) "
                f"SELECT sid,1 FROM {schema}.{table} GROUP BY sid "
                "ON CONFLICT(sid) DO UPDATE SET generation=generation+1")
            connection.execute(f"DROP TRIGGER {schema}.{trigger}")
        connection.execute(f"DELETE FROM {schema}.{table}")
        if has_trigger:
            _trigger(connection, schema, table, "DELETE", trigger)


def install_outbox(main_db: Path, battle_db: Path, config: dict) -> None:
    """Capture future changes and queue historical rows once per target."""
    target = f"{config['host']}:{config['port']}/{config['database']}:{config['user']}"
    target_key = hashlib.sha256(target.encode("utf-8")).hexdigest()
    with _local_connection(main_db, battle_db) as connection:
        for schema in ("main", "battle"):
            connection.execute(f"CREATE TABLE IF NOT EXISTS {schema}.mysql_sync_outbox ("
                               "sid TEXT PRIMARY KEY, generation INTEGER NOT NULL DEFAULT 1)")
        for table in ("replays", "samples"):
            for event in ("INSERT", "UPDATE", "DELETE"):
                _trigger(connection, "main", table, event,
                         f"mysql_sync_{table}_{event.lower()}")
        for event in ("INSERT", "UPDATE", "DELETE"):
            _trigger(connection, "battle", "matches", event,
                     f"mysql_sync_matches_{event.lower()}")
        previous = connection.execute(
            "SELECT value FROM settings WHERE key='mysql_sync_target_v1'").fetchone()
        if not previous or previous["value"] != target_key:
            connection.execute("INSERT OR IGNORE INTO mysql_sync_outbox(sid) "
                               "SELECT sid FROM replays UNION SELECT sid FROM samples")
            connection.execute("INSERT OR IGNORE INTO battle.mysql_sync_outbox(sid) "
                               "SELECT sid FROM battle.matches")
            connection.execute("INSERT INTO settings(key,value) VALUES('mysql_sync_target_v1',?) "
                               "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (target_key,))


def _pending(connection: sqlite3.Connection, limit: int = 40) -> list[tuple[str, int | None, int | None]]:
    main = connection.execute(
        "SELECT sid,generation FROM mysql_sync_outbox ORDER BY rowid LIMIT ?", (limit,))
    batch = {row["sid"]: [row["generation"], None] for row in main}
    battle = connection.execute(
        "SELECT sid,generation FROM battle.mysql_sync_outbox ORDER BY rowid LIMIT ?", (limit,))
    for row in battle:
        batch.setdefault(row["sid"], [None, None])[1] = row["generation"]
    return [(sid, values[0], values[1]) for sid, values in batch.items()]


def _row(connection: sqlite3.Connection, table: str, columns: tuple[str, ...], sid: str):
    return connection.execute(
        f"SELECT {','.join(columns)} FROM {table} WHERE sid=?", (sid,)).fetchone()


def _sample_rows(connection: sqlite3.Connection, sid: str, replay: sqlite3.Row | None,
                 include_up_tier: bool) -> list[tuple]:
    rows = connection.execute(
        f"SELECT {','.join(SAMPLE_COLUMNS)} FROM samples WHERE sid=?", (sid,)).fetchall()
    if not include_up_tier:
        return [tuple(row) for row in rows]
    tiers = session_up_tiers(
        ((row["mode"], row["squad_br"], row["match_br"]) for row in rows),
        replay["match_br"] if replay else None, replay["br_ceiling_tick"] if replay else None)
    return [(*row, tier) for row, tier in zip(rows, tiers)]


def _decode_sample_json(raw: str | None):
    if raw is None:
        return None
    try:
        value = json.loads(raw)
        json.dumps(value, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        # Keep malformed or nonstandard legacy JSON as text.
        return raw
    return value


def _squad_rows(samples: list[tuple], replay: sqlite3.Row | None) -> list[tuple]:
    """Pack the rated rows of one session, keeping member fields aligned by uid."""
    squads = {}
    for sample in samples:
        player = dict(zip(MYSQL_SAMPLE_COLUMNS, sample))
        uid = player["uid"]
        key = player["party_key"]
        for name in SAMPLE_JSON_COLUMNS:
            player[name] = _decode_sample_json(player[name])
        squads.setdefault((key, None) if key else (None, uid), []).append(player)

    rows = []
    for (key, _), members in squads.items():
        members.sort(key=lambda member: member["uid"])
        first = members[0]
        squad_br = max((m["squad_br"] for m in members if m["squad_br"] is not None), default=None)
        match_br = replay["match_br"] if replay else None
        if match_br is None:
            match_br = max((m["match_br"] for m in members if m["match_br"] is not None), default=None)
        tiers = {m["up_tier"] for m in members if m["up_tier"] is not None}
        member_arrays = [json.dumps([m[name] for m in members], ensure_ascii=False)
                         for name in ("uid", "player_name", "country", "configured_vehicles", "stats_json")]
        extra = [{name: m[name] for name in SQUAD_EXTRA_COLUMNS} for m in members]
        grouped = (len(members) > 1 or (key or "").startswith("squad:") or
                   any(isinstance(m["squad_countries"], list) and m["squad_countries"] for m in members))
        uid, names, countries, vehicles, stats = member_arrays
        rows.append((first["sid"], first["uid"], uid, names, countries, squad_br, match_br,
                     first["mode"], key, vehicles, stats, json.dumps(extra, ensure_ascii=False), int(grouped),
                     next(iter(tiers)) if len(tiers) == 1 else None))
    return rows


def _replace_remote_batch(cursor, table: str, columns: tuple[str, ...],
                          sids: list[str], rows: list[tuple]) -> None:
    sid_placeholders = ",".join(["%s"] * len(sids))
    cursor.execute(f"DELETE FROM `{table}` WHERE sid IN ({sid_placeholders})", tuple(sids))
    if rows:
        fields = ",".join(f"`{column}`" for column in columns)
        placeholders = ",".join(["%s"] * len(columns))
        cursor.executemany(f"INSERT INTO `{table}` ({fields}) VALUES ({placeholders})", rows)


def sync_batch(main_db: Path, battle_db: Path, remote, limit: int = 40, *,
               match_columns: tuple[str, ...] = MATCH_COLUMNS,
               sample_columns: tuple[str, ...] = MYSQL_SAMPLE_COLUMNS,
               include_squads: bool = False) -> int:
    """Send many sessions per transaction, then acknowledge unchanged generations."""
    with _local_connection(main_db, battle_db) as local:
        local.execute("BEGIN")
        batch = _pending(local, limit)
        if not batch:
            return 0
        sids = [sid for sid, _, _ in batch]
        replays = []
        matches = []
        samples = []
        squads = []
        rate_samples = "up_tier" in sample_columns
        for sid in sids:
            replay = _row(local, "replays", REPLAY_COLUMNS, sid)
            match = _row(local, "battle.matches", match_columns, sid)
            if replay:
                replays.append(tuple(replay))
            if match:
                matches.append(tuple(match))
            sample_rows = _sample_rows(local, sid, replay, rate_samples or include_squads)
            if include_squads:
                squads.extend(_squad_rows(sample_rows, replay))
            if include_squads and not rate_samples:
                samples.extend(row[:-1] for row in sample_rows)
            else:
                samples.extend(sample_rows)
    cursor = remote.cursor()
    try:
        _replace_remote_batch(cursor, "samples", sample_columns, sids, samples)
        if include_squads:
            _replace_remote_batch(cursor, "sample_sqd", SAMPLE_SQD_COLUMNS, sids, squads)
        _replace_remote_batch(cursor, "matches", match_columns, sids, matches)
        _replace_remote_batch(cursor, "replays", REPLAY_COLUMNS, sids, replays)
        remote.commit()
    except Exception:
        remote.rollback()
        raise
    finally:
        cursor.close()
    with _local_connection(main_db, battle_db) as local:
        local.executemany("DELETE FROM mysql_sync_outbox WHERE sid=? AND generation=?",
                          ((sid, generation) for sid, generation, _ in batch
                           if generation is not None))
        local.executemany("DELETE FROM battle.mysql_sync_outbox WHERE sid=? AND generation=?",
                          ((sid, generation) for sid, _, generation in batch
                           if generation is not None))
    return len(batch)


def _pending_count(main_db: Path, battle_db: Path) -> int:
    with _local_connection(main_db, battle_db) as local:
        return sum(local.execute(f"SELECT COUNT(*) FROM {schema}.mysql_sync_outbox").fetchone()[0]
                   for schema in ("main", "battle"))


def _remote_columns(remote, table: str) -> set[str]:
    cursor = remote.cursor()
    try:
        cursor.execute(f"SHOW COLUMNS FROM `{table}`")
        return {row[0] for row in cursor.fetchall()}
    finally:
        cursor.close()


def remote_match_columns(remote) -> tuple[str, ...]:
    available = _remote_columns(remote, "matches")
    return (*LEGACY_MATCH_COLUMNS, *(name for name in MATCH_AVERAGE_COLUMNS if name in available))


def remote_sample_columns(remote) -> tuple[str, ...]:
    return MYSQL_SAMPLE_COLUMNS if "up_tier" in _remote_columns(remote, "samples") else SAMPLE_COLUMNS


def remote_has_sample_sqd(remote) -> bool:
    cursor = remote.cursor()
    try:
        cursor.execute("SELECT 1 FROM information_schema.TABLES "
                       "WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME='sample_sqd'")
        return cursor.fetchone() is not None
    finally:
        cursor.close()


def _queue_backfill(main_db: Path, battle_db: Path, setting: str, sessions_sql: str) -> None:
    """Enqueue existing sessions once per target and outlive interrupted uploads."""
    with _local_connection(main_db, battle_db) as local:
        target = local.execute("SELECT value FROM settings WHERE key='mysql_sync_target_v1'").fetchone()
        previous = local.execute("SELECT value FROM settings WHERE key=?", (setting,)).fetchone()
        if target is None or (previous is not None and previous["value"] == target["value"]):
            return
        local.execute("INSERT OR IGNORE INTO mysql_sync_outbox(sid) " + sessions_sql)
        local.execute("INSERT INTO settings(key,value) VALUES(?,?) "
                      "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (setting, target["value"]))


def queue_up_tier_backfill(main_db: Path, battle_db: Path) -> None:
    _queue_backfill(main_db, battle_db, "mysql_sync_up_tier_v1",
                    "SELECT s.sid FROM samples s WHERE s.squad_br IS NOT NULL AND "
                    "(s.match_br IS NOT NULL OR EXISTS (SELECT 1 FROM replays r "
                    "WHERE r.sid=s.sid AND r.match_br IS NOT NULL)) GROUP BY s.sid")


def queue_sample_sqd_backfill(main_db: Path, battle_db: Path) -> None:
    _queue_backfill(main_db, battle_db, "mysql_sync_sample_sqd_v1",
                    "SELECT DISTINCT sid FROM samples")


def _run(main_db: Path, battle_db: Path, config: dict) -> None:
    try:
        import mysql.connector
    except ImportError:
        _set_state(last_error="缺少 MySQL Python 驱动；请重新运行 start.bat 安装可选依赖。")
        return
    while not _stop.is_set():
        remote = None
        try:
            remote = mysql.connector.connect(**config, connection_timeout=6,
                                             autocommit=False)
            match_columns = remote_match_columns(remote)
            sample_columns = remote_sample_columns(remote)
            include_squads = remote_has_sample_sqd(remote)
            if "up_tier" in sample_columns:
                queue_up_tier_backfill(main_db, battle_db)
            if include_squads:
                queue_sample_sqd_backfill(main_db, battle_db)
            _set_state(connected=True, last_error=None)
            while not _stop.is_set():
                count = sync_batch(main_db, battle_db, remote, match_columns=match_columns,
                                   sample_columns=sample_columns, include_squads=include_squads)
                _set_state(uploaded=status()["uploaded"] + count,
                           pending=_pending_count(main_db, battle_db))
                if not count:
                    _stop.wait(5)
        except Exception as error:
            _set_state(connected=False, last_error=f"{type(error).__name__}: {error}")
            _stop.wait(15)
        finally:
            if remote is not None:
                try:
                    remote.close()
                except Exception:
                    pass


def start(root: Path, main_db: Path, battle_db: Path) -> None:
    global _worker
    try:
        config = load_config(root)
        if config is None:
            _set_state(enabled=False, connected=False, pending=0, last_error=None)
            return
        install_outbox(main_db, battle_db, config)
        _set_state(enabled=True, connected=False,
                   pending=_pending_count(main_db, battle_db), last_error=None)
        _stop.clear()
        _worker = threading.Thread(target=_run, args=(main_db, battle_db, config),
                                   name="mysql-sync", daemon=True)
        _worker.start()
    except Exception as error:
        _set_state(enabled=True, connected=False, last_error=f"{type(error).__name__}: {error}")


def stop() -> None:
    _stop.set()
    if _worker is not None:
        _worker.join(timeout=8)
