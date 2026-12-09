"""Smoke test the sampler from a folder with no sibling WTStat checkout."""
from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
RESOURCES = (
    "server.py",
    "battle_ratings.py",
    "replay_core.py",
    "gaijin_login.py",
    "country_codes.py",
    "mysql_sync.py",
    "static/index.html",
    "static/fonts/symbols_skyquake.bfc9728c6a6bc73f209a.ttf",
    "data/wiki_vehicles.csv",
    "bin/wtstat_results.exe",
)


class StandaloneTest(unittest.TestCase):
    def test_clear_resumes_after_process_exits_during_delete(self):
        work = ROOT / "work"
        work.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="wtstat-all-clear-", dir=work) as temporary:
            isolated = Path(temporary)
            for relative in RESOURCES:
                target = isolated / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(ROOT / relative, target)

            interrupted = subprocess.run([sys.executable, "-c", """
import os
from unittest.mock import patch
import server

with server.db() as connection:
    connection.execute("INSERT INTO replays(sid,status,processed_at) VALUES('abc','done',1)")
    connection.execute("INSERT INTO samples(sid,uid,mode) VALUES('abc','123','air')")
    connection.execute("INSERT INTO battle.matches(sid,mode) VALUES('abc','air')")
server.save_setting('page', 37)
server.save_setting('keep_files', 250)
replay = server.CACHE / 'abc' / '0001.wrpl'
replay.parent.mkdir()
replay.write_bytes(b'test replay')

def interrupt(connection):
    connection.execute('DELETE FROM samples')
    assert server.status()['clear_data']['state'] == 'running'
    os._exit(23)

with patch.object(server.mysql_sync, 'clear_mirrored_tables', interrupt):
    server.clear_data()
"""], cwd=isolated, text=True, capture_output=True, timeout=15)
            self.assertEqual(interrupted.returncode, 23, interrupted.stderr)

            restarted = subprocess.run([sys.executable, "-c", """
import server

status = server.status()
assert (status['samples'], status['processed'], status['saved_files'], status['page']) == (0, 0, 0, 1)
assert status['keep_files'] == 250
assert status['clear_data'] == {'state': 'completed', 'deleted_replays': 1,
                               'deleted_samples': 1, 'deleted_files': 1}
with server.db() as connection:
    for table in ('samples', 'replays', 'battle.matches'):
        assert connection.execute(f'SELECT COUNT(*) FROM {table}').fetchone()[0] == 0
    assert not connection.execute('SELECT 1 FROM settings WHERE key=?',
                                  (server.CLEAR_DATA_PENDING,)).fetchone()
"""], cwd=isolated, text=True, capture_output=True, timeout=15)
            self.assertEqual(restarted.returncode, 0, restarted.stderr)

    def test_isolated_import_and_endpoints(self):
        work = ROOT / "work"
        work.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(prefix="wtstat-all-test-", dir=work) as temporary:
            isolated = Path(temporary) / "All"
            for relative in RESOURCES:
                target = isolated / relative
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(ROOT / relative, target)
            self.assertFalse((isolated.parent / "WTStat").exists())
            script = """
import replay_core
import gaijin_login
import server
import csv
import json
import sqlite3
import zipfile
from pathlib import Path
from unittest.mock import Mock, patch

assert replay_core.wiki_catalog()
f15ex = replay_core.craft_vehicle({"name": "f_15ex", "mrank": 42})
assert f15ex["name"] == "F-15EX"
assert server.country_pair(server.player_country({"configured": [f15ex]})) == ("US", "United States")
assert [replay_core.mrank_to_br(rank) for rank in (36, 38, 39)] == [13.0, 13.7, 14.0]
assert replay_core.mrank_to_br(None) is None
assert server.saved_lineup_br('[{"code":"f_2a_adtw","mrank":39}]', "air") == 14.0
assert server.saved_lineup_br('[{"code":"f_2a_adtw"}]', "air") is None
assert server.BR_CEILINGS == {"air": 150, "ground": 140}
assert server.rating_tick(15.0, "air") == 150
assert server.rating_tick(14.0, "ground") == 140
assert server.rating_tick(15.3, "air") is None
assert server.rating_tick(14.3, "ground") is None
assert server.possible_ticks("air")[-1] == 150
assert server.possible_ticks("ground")[-1] == 140
assert replay_core.replay_vehicle_br({"code": "su_30sm2", "mrank": 43}, "air") == 15.0
assert replay_core.replay_vehicle_br({"code": "su_30sm2", "mrank": 43}, "ground") == 14.0
assert replay_core.replay_vehicle_br({"code": "a-20g", "mrank": 43}, "ground") == 2.3
assert replay_core.replay_vehicle_br({"code": "unknown_craft", "mrank": 42}, "air") == 15.0
assert replay_core.replay_vehicle_br({"code": "unknown_craft", "mrank": 43}, "air") is None
assert server.rate_bucket("air", 140, 150, 130) == "big_underdog"
assert server.bounded_match_min("air", 14.0, [12.0, 13.3, 14.0]) == 13.3
assert server.bounded_match_min("air", 14.0, [12.0, 13.0, 14.0]) == 13.0
assert server.bounded_match_min("air", 14.3, [13.0, 13.7, 14.3]) == 13.7
assert server.bounded_match_min("air", 14.0, []) == 13.0
assert server.bounded_match_min("air", None, [13.0]) is None
assert server.rate_bucket("air", 143, 150, 140) == "small_underdog"
assert server.rate_bucket("ground", 133, 140, 130) == "small_underdog"
assert server.rate_bucket("air", 140, 147, 137, 147) == "small_underdog"
assert server.rate_bucket("air", 140, 150, 137, 150) == "big_underdog"
assert replay_core.cookie() is None
player = {"uid": "1", "name": "test", "team": 1, "squad_id": None,
          "auto_squad": True, "configured": [{**replay_core.vehicle("a-20g"), "mrank": 5}]}
data = {"game_mode": "realistic", "battle_group": "aircraft", "players": [player]}
replay_core.add_battle_ratings(data)
assert data["match_br"] == player["squad_br"] == 2.7
excessive = {**player, "configured": [{"code": "a-20g", "mrank": 43}]}
_, corrected_br = server.rated_real_players({**data, "battle_group": "tank", "players": [excessive]})
assert corrected_br == excessive["squad_br"] == 2.3
unjoined = {"uid": "2", "name": "unjoined", "team": 2, "squad_id": None,
            "auto_squad": True, "configured": [], "score": 0}
participants, match_br = server.rated_real_players(
    {"game_mode": "realistic", "battle_group": "aircraft",
     "players": [player, unjoined]})
assert [member["uid"] for member in participants] == ["1"]
assert match_br == 2.7
assert server.index().path.is_file()
assert server.wt_symbols_font().path.is_file()
assert server.status()["cookie_configured"] is False
assert server.status()["interval_rule"] == "bounded-1.0-v1"
page = server.index().path.read_text(encoding="utf-8")
assert "后端仍在运行旧版" in page
assert "不预设区间宽度为 1.0" not in page
assert server.status()["auto_login_configured"] is False
with patch.object(gaijin_login, "configured", return_value=True), \
     patch.object(server.threading, "Thread") as worker:
    assert server.control(server.Control(running=True))["running"] is True
    worker.return_value.start.assert_called_once_with()
server.worker_thread = None
server.runtime["running"] = False
server.runtime["phase"] = None
server.stop_event.clear()
server.update_settings(server.Settings(concurrency=2, keep_files=100,
                                       capture_mode="air"))
server.update_settings(server.Settings(concurrency=2, keep_files=100,
                                       capture_mode="all"))
class EmptyListing:
    status_code = 200
    headers = {"Content-Type": "application/json"}
    def json(self): return {"items": [], "total_count": 0}
    def close(self): pass
with patch.object(server.wt, "request", return_value=EmptyListing()):
    try:
        server.fetch_page(1)
    except server.HTTPException as error:
        assert error.status_code == 401
        assert "config.local.json" in error.detail
    else:
        raise AssertionError("An expired login must not count as zero battles")
class ForbiddenListing(EmptyListing):
    status_code = 403
with patch.object(server.wt, "request", return_value=ForbiddenListing()):
    try:
        server.fetch_page(1)
    except server.HTTPException as error:
        assert error.status_code == 403 and "HTTP 403" in error.detail
    else:
        raise AssertionError("An HTTP 403 listing must retain its status for the scan retry")
class ValidListing(EmptyListing):
    def json(self): return {"items": [{}], "total_count": 1}
for status_code in (423, 429, 503):
    limited_listing = Mock(status_code=status_code, headers={"Retry-After": "90"})
    clock = [1000.0]
    def advance(seconds):
        clock[0] += seconds
        return False
    with patch.object(replay_core.requests, "request", side_effect=[limited_listing, ValidListing()]) as official, \
         patch.object(replay_core, "cookie", return_value="test-cookie"), \
         patch.object(replay_core, "LAST_REQUEST", 0), \
         patch.object(server.time, "monotonic", side_effect=lambda: clock[0]), \
         patch.object(server.stop_event, "wait", side_effect=advance) as pause, \
         patch.object(server.wt, "refresh_site_login") as login:
        assert server.fetch_scan_page(7)["total_count"] == 1
        assert [call.kwargs["json"]["page"] for call in official.call_args_list] == [7, 7]
        assert [call.args[0] for call in pause.call_args_list] == [30, 60]
        assert not server.stop_event.is_set()
        assert server.status()["rate_limit_http_status"] == status_code
        assert server.download_limits(8) == (4, 210)
        clock[0] = 1300.0
        assert server.download_limits(8) == (8, 0)
        login.assert_not_called()
    limited_listing.close.assert_called_once()
    server.rate_limit_cooldown_until = server.rate_limit_pause_until = 0
assert replay_core.retry_after_seconds("1") == 1
assert replay_core.retry_after_seconds("Wed, 01 Jan 2020 00:00:00 GMT") == 0
assert replay_core.retry_after_seconds("invalid") is None
assert not replay_core.is_rate_limited(401, {"Retry-After": "60"})
assert not replay_core.is_rate_limited(503, {"Retry-After": "invalid"})
with patch.object(gaijin_login, "configured", return_value=True), \
     patch.object(gaijin_login, "refresh_cookie", return_value="new") as login, \
     patch.object(replay_core.requests, "request", return_value=ValidListing()) as official:
    replay_core.request("https://warthunder.com/en/api/replay", auth=True)
    login.assert_called_once_with(force=False)
    assert official.call_args.kwargs["cookies"] == {"identity_sid": "new"}
with patch.object(gaijin_login, "configured", return_value=True), \
     patch.object(server.wt, "request", side_effect=[ForbiddenListing(), ForbiddenListing(), ValidListing()]) as official, \
     patch.object(server.stop_event, "wait", return_value=False) as pause, \
     patch.object(server.wt, "refresh_site_login", side_effect=server.HTTPException(401, "Cookie refresh failed")) as login:
    assert server.fetch_scan_page(7)["total_count"] == 1
    assert [call.kwargs["payload"]["page"] for call in official.call_args_list] == [7, 7, 7]
    assert [call.args[0] for call in pause.call_args_list] == [30, 60]
    login.assert_called_once_with(force=True)
    assert not server.stop_event.is_set()
    assert server.download_limits(6)[0] == 3
with patch.object(server, "fetch_page", side_effect=server.HTTPException(403, "forbidden")) as fetch, \
     patch.object(server.stop_event, "wait", return_value=True):
    assert server.fetch_scan_page(8) is None
    fetch.assert_called_once_with(8)
server.rate_limit_cooldown_until = 0
import builtins
real_import = builtins.__import__
def missing_playwright(name, *args, **kwargs):
    if name == "playwright.sync_api":
        raise ImportError("test")
    return real_import(name, *args, **kwargs)
with patch.object(gaijin_login, "_credentials", return_value=("test", "test")), \
     patch.object(gaijin_login.time, "monotonic", return_value=1000), \
     patch("builtins.__import__", side_effect=missing_playwright):
    for force in (False, True):
        try:
            gaijin_login.refresh_cookie(force=force)
        except gaijin_login.LoginError as error:
            assert "Playwright" in str(error)
    try:
        gaijin_login.refresh_cookie(force=True)
    except gaijin_login.LoginError as error:
        assert "10 分钟" in str(error)
    else:
        raise AssertionError("Repeated forced login must be throttled")
with patch.object(server, "retry_pending") as retry, \
     patch.object(server, "repair_old_missing_lineups"), \
     patch.object(server, "fetch_page", side_effect=server.HTTPException(401, "Cookie expired")):
    server.runtime["running"] = True
    server.scan_loop()
    retry.assert_not_called()
assert server.status()["cookie_expired"] and "Cookie expired" in server.status()["last_error"]
assert server.status()["stop_reason"] == "cookie"
assert not server.status()["running"]
assert server.status()["phase"] is None
server.runtime["cookie_expired"] = False
server.runtime["last_error"] = None
server.runtime["stop_reason"] = None

def finish_page_after_rate_limit(_items):
    assert server.runtime["running"]
    assert not server.runtime["cookie_expired"]
    assert server.status()["effective_concurrency"] == 1
    server.stop_event.set()

for status_code in (403, 423, 429):
    with patch.object(server, "fetch_page", side_effect=[server.HTTPException(status_code, "limited"),
                                                        {"items": [{}]}]) as fetch, \
         patch.object(gaijin_login, "configured", return_value=False), \
         patch.object(server, "retry_pending"), patch.object(server, "repair_old_missing_lineups"), \
         patch.object(server, "process_page", side_effect=finish_page_after_rate_limit) as process, \
         patch.object(server.stop_event, "wait", return_value=False) as pause:
        server.runtime["running"] = True
        server.scan_loop()
        assert [call.args[0] for call in fetch.call_args_list] == [1, 1]
        pause.assert_called_once_with(30)
        process.assert_called_once()
    server.rate_limit_cooldown_until = 0
    server.stop_event.clear()
    server.runtime["stop_reason"] = None

with patch.object(server, "fetch_page", return_value={"items": [{}]}) as fetch, \
     patch.object(server, "retry_pending"), \
     patch.object(server, "repair_old_missing_lineups"), \
     patch.object(server, "process_page", side_effect=lambda _items: server.stop_event.set()):
    server.runtime["running"] = True
    server.scan_loop()
    fetch.assert_called_once_with(1)
server.stop_event.clear()
server.runtime["stop_reason"] = None
locked_calls = []
def locked_then_stop():
    locked_calls.append(1)
    if len(locked_calls) == 1:
        raise sqlite3.OperationalError("database is locked")
    server.stop_event.set()
with patch.object(server, "scan_pages", side_effect=locked_then_stop) as pages, \
     patch.object(server.stop_event, "wait", return_value=False) as pause:
    server.runtime["running"] = True
    server.scan_loop()
    assert pages.call_count == 2
    pause.assert_called_once_with(5)
    assert server.runtime["running"] is False
server.stop_event.clear()
server.runtime["stop_reason"] = None
network_calls = []
def network_then_stop():
    network_calls.append(1)
    if len(network_calls) == 1:
        raise server.HTTPException(504, "请求超时或网络错误：ReadTimeout")
    server.stop_event.set()
with patch.object(server, "scan_pages", side_effect=network_then_stop) as pages, \
     patch.object(server.stop_event, "wait", return_value=False) as pause:
    server.runtime["running"] = True
    server.scan_loop()
    assert pages.call_count == 2
    pause.assert_called_once_with(30)
    assert server.runtime["running"] is False
    assert server.runtime["stop_reason"] == "unknown_stop"
server.control(server.Control(running=False))
assert server.runtime["stop_reason"] == "stop_request"
server.stop_event.clear()
server.runtime["stop_reason"] = None
unexpected_calls = []
def return_then_stop():
    unexpected_calls.append(1)
    if len(unexpected_calls) == 2:
        server.stop_event.set()
with patch.object(server, "scan_pages", side_effect=return_then_stop) as pages, \
     patch.object(server.stop_event, "wait", return_value=False) as pause:
    server.runtime["running"] = True
    server.scan_loop()
    assert pages.call_count == 2
    pause.assert_called_once_with(5)
server.runtime["last_error"] = None
server.runtime["phase"] = None
server.stop_event.clear()
server.save_setting("page", 1)
server.next_maintenance_at = 0.0
scanned_pages = []
def stop_after_two_pages(_items):
    scanned_pages.append(1)
    if len(scanned_pages) == 2:
        server.stop_event.set()
with patch.object(server, "fetch_page", return_value={"items": [{}]}), \
     patch.object(server, "retry_pending") as retry, \
     patch.object(server, "repair_old_missing_lineups") as repair, \
     patch.object(server, "process_page", side_effect=stop_after_two_pages):
    server.scan_pages()
    assert len(scanned_pages) == 2
    assert retry.call_count == repair.call_count == 1
server.stop_event.clear()
server.save_setting("page", 1)
with patch.object(server, "process_replay", side_effect=[
        sqlite3.OperationalError("database is locked"), None]) as process, \
     patch.object(server.stop_event, "wait", return_value=False):
    server.process_page([{"statisticGroup": "aircraft", "gameMode": "realistic"}])
    assert process.call_count == 2

# A 423 received mid-page drains active slots, then restores capacity on the same page.
queued = []
sizes = []
now = 1000.0

class TestPool:
    def __init__(self, max_workers):
        assert max_workers == 4
    def __enter__(self): return self
    def __exit__(self, *exc): pass
    def submit(self, func, item):
        queued.append(item["id"])
        return Mock()

def finish_download(futures, *, timeout, return_when):
    global now
    sizes.append(len(futures))
    if len(sizes) == 1:
        server.slow_downloads(server.HTTPException(423, "结算段 HTTP 423"))
    if len(sizes) == 4:
        assert timeout == server.RATE_LIMIT_COOLDOWN_SECONDS
        now += timeout
        return set(), set(futures)
    return {next(iter(futures))}, set()

server.save_setting("concurrency", 4)
with patch.object(server.time, "monotonic", side_effect=lambda: now), \
     patch.object(server, "ThreadPoolExecutor", TestPool), patch.object(server, "wait", side_effect=finish_download):
    server.process_page([{"id": i, "statisticGroup": "aircraft", "gameMode": "realistic"}
                         for i in range(8)])
    assert server.download_limits(4) == (4, 0)
assert queued == list(range(8))
assert sizes[:5] == [4, 3, 2, 2, 4]
server.save_setting("concurrency", 2)
server.rate_limit_cooldown_until = 0
server.runtime["phase"] = None
assert server.is_real_player("123", "notrobot_1")
assert not server.is_real_player("-12", "player")
assert not server.is_real_player("0", "player")
assert not server.is_real_player("123", "COOP/bot512")
bot = {"uid": "-1", "name": "coop/Bot512", "team": 1,
       "squad_id": 5, "auto_squad": False, "configured": []}
human = {**player, "squad_id": 5, "auto_squad": False}
real, match_br = server.rated_real_players({
    "game_mode": "realistic", "battle_group": "aircraft",
    "players": [human, bot]})
assert len(real) == 1 and match_br == 2.7 and real[0]["squad_br"] == 2.7
unspawned = {"uid": "2", "name": "unspawned", "team": 2, "auto_squad": True,
             "configured": [], "score": 0}
phantom = {"uid": "3", "name": "not joined", "team": 0, "auto_squad": False,
           "configured": [], "score": 0}
real, match_br = server.rated_real_players({
    "game_mode": "realistic", "battle_group": "aircraft",
    "players": [human, unspawned, phantom]})
assert [item["uid"] for item in real] == ["1"]
assert match_br == 2.7 and "squad_br" not in unspawned
one_human_team = server.team_br_summary(real, "air", match_br)
assert one_human_team["1"]["min"] == 2.7
assert one_human_team["2"] == {"min": 2.7, "max": 2.7,
                                "average_squad_br": 2.7}
red_only = server.team_br_summary([{**real[0], "team": 2}], "air", match_br)
assert red_only["1"] == {"min": 2.7, "max": 2.7,
                          "average_squad_br": 2.7}
assert server.battle_values("f", None, None, "air", 2, 0, 0, match_br,
                            json.dumps(one_human_team))[7:15] == (
                                2.7, 2.7, 2.7, 2.7, 2.7, 2.7, 2.7, 2.7)
assert server.battle_values("f", None, None, "air", 2, 0, 0, None,
                            json.dumps(server.team_br_summary(real, "air")))[7:9] == (None, None)
assert server.team_br_summary([], "air", 2.7) == {"1": None, "2": None}
assert server.player_br_averages([(1, 2.7), (1, None), (2, 2.3)], "air") == (None, None, 2.3)
assert server.player_br_averages([(1, 2.7), (None, 2.3)], "air") == (2.5, None, None)
assert server.player_br_averages([(1, 2.7)], "air") == (2.7, 2.7, None)
other_human = {**human, "uid": "4", "team": 2, "squad_id": None,
               "auto_squad": True}
both, both_br = server.rated_real_players({
    "game_mode": "realistic", "battle_group": "aircraft",
    "players": [human, other_human]})
assert server.team_br_summary(both, "air", both_br)["2"]["min"] == 2.7
missing_player = {**human, "configured": [], "score": 717}
resolved_player = {**missing_player, "configured": [replay_core.vehicle("ki_109")]}
def snapshot(_sid, files, **_kwargs):
    names = {path.name for path in files}
    return {"players": [resolved_player if "0001.wrpl" in names else missing_player]}
with patch.object(server, "download_last_part", side_effect=lambda _sid, n: Path(f"{n:04d}.wrpl")) as dl, \
     patch.object(server.wt, "parse_replay", side_effect=snapshot):
    found = server.parse_with_lineup_fallback("aaaaaaaaaaaaaaaa", 3, Path("0003.wrpl"))
    assert found["players"][0]["configured"][0]["code"] == "ki_109"
    assert [call.args[1] for call in dl.call_args_list] == [1]
def late_snapshot(_sid, files, **_kwargs):
    names = {path.name for path in files}
    return {"players": [resolved_player if "0002.wrpl" in names else missing_player]}
with patch.object(server, "download_last_part", side_effect=lambda _sid, n: Path(f"{n:04d}.wrpl")) as dl, \
     patch.object(server.wt, "parse_replay", side_effect=late_snapshot):
    found = server.parse_with_lineup_fallback("aaaaaaaaaaaaaaaa", 3, Path("0003.wrpl"))
    assert found["players"][0]["configured"][0]["code"] == "ki_109"
    assert [call.args[1] for call in dl.call_args_list] == [1, 0, 1, 2]
bot_only_sid = "eeeeeeeeeeeeeeee"
bot_only_item = {"sessionIdHex": bot_only_sid, "partsCount": 1,
                 "gameMode": "realistic", "statisticGroup": "aircraft",
                 "missionName": "Bot-only battle"}
processed_before = server.runtime["processed"]
forbidden_sid = "eeeeeeeeeeeeeeea"
with patch.object(server, "download_last_part", side_effect=server.HTTPException(403, "结算段 HTTP 403")):
    server.process_replay({**bot_only_item, "sessionIdHex": forbidden_sid})
assert not server.stop_event.is_set()
assert server.status()["effective_concurrency"] == 1
assert server.status()["rate_limit_cooldown_seconds"] > 0
with server.db() as connection:
    assert tuple(connection.execute("SELECT status,error FROM replays WHERE sid=?",
                                    (forbidden_sid,)).fetchone()) == ("pending", "结算段 HTTP 403")
    connection.execute("UPDATE replays SET status='error' WHERE sid=?", (forbidden_sid,))
server.init_db()
with server.db() as connection:
    assert connection.execute("SELECT status FROM replays WHERE sid=?",
                              (forbidden_sid,)).fetchone()[0] == "pending"
server.rate_limit_cooldown_until = 0
with patch.object(server, "download_last_part", return_value=Path("ignored.wrpl")) as download, \
     patch.object(server.wt, "parse_replay", return_value={"players": [bot]}):
    server.process_replay(bot_only_item)
    server.process_replay(bot_only_item)
    assert download.call_count == 1
with server.db() as connection:
    assert connection.execute("SELECT status FROM replays WHERE sid=?",
                              (bot_only_sid,)).fetchone()[0] == "skipped"
    assert connection.execute("SELECT COUNT(*) FROM battle.matches WHERE sid=?",
                              (bot_only_sid,)).fetchone()[0] == 0
    assert connection.execute("SELECT COUNT(*) FROM samples WHERE sid=?",
                              (bot_only_sid,)).fetchone()[0] == 0
assert server.runtime["processed"] == processed_before
timeout_sid = "eeeeeeeeeeeeeeed"
with patch.object(server, "download_last_part",
                  side_effect=server.requests.exceptions.ReadTimeout("slow replay stream")):
    server.process_replay({**bot_only_item, "sessionIdHex": timeout_sid})
with server.db() as connection:
    row = connection.execute("SELECT status,error FROM replays WHERE sid=?",
                             (timeout_sid,)).fetchone()
    assert row["status"] == "pending" and "ReadTimeout" in row["error"]
    connection.execute("UPDATE replays SET processed_at=0 WHERE sid=?", (timeout_sid,))
assert "ReadTimeout" in server.runtime["last_notice"]
http_timeout_sid = "eeeeeeeeeeeeeeeb"
with patch.object(server, "download_last_part",
                  side_effect=server.HTTPException(504, "请求超时或网络错误：ReadTimeout")):
    server.process_replay({**bot_only_item, "sessionIdHex": http_timeout_sid})
with server.db() as connection:
    assert connection.execute("SELECT status FROM replays WHERE sid=?",
                              (http_timeout_sid,)).fetchone()[0] == "pending"
with patch.object(server, "process_page") as retry:
    server.retry_pending()
    assert any(item["sessionIdHex"] == timeout_sid for item in retry.call_args.args[0])
legacy_timeout_sid = "eeeeeeeeeeeeeeec"
with server.db() as connection:
    connection.execute("INSERT INTO replays(sid,group_name,last_part,status,error,processed_at) "
                       "VALUES(?,'air',1,'error','ReadTimeout: old failure',0)",
                       (legacy_timeout_sid,))
server.init_db()
with server.db() as connection:
    assert connection.execute("SELECT status FROM replays WHERE sid=?",
                              (legacy_timeout_sid,)).fetchone()[0] == "pending"
unplayed_sid = "abababababababab"
with patch.object(server, "download_last_part", return_value=Path("ignored.wrpl")), \
     patch.object(server.wt, "parse_replay", return_value={"players": [unspawned]}):
    server.process_replay({**bot_only_item, "sessionIdHex": unplayed_sid})
with server.db() as connection:
    assert connection.execute("SELECT status FROM replays WHERE sid=?",
                              (unplayed_sid,)).fetchone()[0] == "skipped"
    assert connection.execute("SELECT COUNT(*) FROM battle.matches WHERE sid=?",
                              (unplayed_sid,)).fetchone()[0] == 0
with sqlite3.connect(":memory:") as connection:
    connection.execute("CREATE TABLE samples (sid TEXT,uid TEXT,player_name TEXT,"
                       "country TEXT,country_code TEXT,country_name TEXT,squad_br REAL,"
                       "mode TEXT,match_br REAL,"
                       "squad_countries TEXT,squad_country_codes TEXT,"
                       "squad_country_names TEXT,party_key TEXT,"
                       "configured_vehicles TEXT,stats_json TEXT,team INTEGER)")
    connection.execute("CREATE TABLE replays (sid TEXT PRIMARY KEY, br_ceiling_tick INTEGER,match_br REAL)")
    connection.execute("INSERT INTO replays VALUES('a',147,NULL)")
    connection.executemany("INSERT INTO samples(sid,uid,player_name) VALUES(?,?,?)", [
        ("a", "123", "real_player"),
        ("a", "124", "notrobot_1"),
        ("a", "125", None),
        ("a", "126", "coop/Bot344"),
        ("a", "127", "COOP/bot512"),
        ("a", "0", "unnamed"),
        ("a", "-1", "unnamed"),
    ])
    rows = list(server.player_csv_rows(connection))
    assert [row[1] for row in rows[1:]] == ["123", "124", "125"]
    assert all(row[rows[0].index("br_ceiling_tick")] == 147 for row in rows[1:])
with server.db() as connection:
    connection.executemany(
        "INSERT INTO samples(sid,uid,player_name,mode,squad_br,match_br) VALUES(?,?,?,?,?,?)",
        [("a", "123", "notrobot_1", "air", 2.7, 2.7),
         ("a", "-12", "player", "air", 2.7, 2.7),
         ("a", "124", "coop/Bot56", "air", 2.7, 2.7)])
server.runtime["samples"] = 3
assert server.remove_saved_bots() == 2
assert server.runtime["samples"] == 1
with server.db() as connection:
    assert [row[0] for row in connection.execute("SELECT uid FROM samples")] == ["123"]
    assert connection.execute("SELECT SUM(count) FROM histogram").fetchone()[0] == 1

fields = ("session_id", "uid", "player_name", "research_country", "squad_br",
          "teammate_research_countries_json", "party_key", "configured_vehicles_json",
          "stats_json", "team", "mode")
path = Path("players.csv")
with path.open("w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=fields)
    writer.writeheader()
    for uid, name in [("-13", "player"), ("0", "player"),
                      ("125", "coop/Bot57"), ("126", "real_player")]:
        writer.writerow({"session_id": "abcdef0123456789", "uid": uid,
                         "player_name": name, "mode": "air",
                         "research_country": "中国" if uid == "126" else "",
                         "teammate_research_countries_json": '["美国", "苏联"]'
                         if uid == "126" else ""})
    writer.writerow({"session_id": "abcdef0123456789", "uid": "127",
                     "player_name": "unjoined", "mode": "air", "team": 2,
                     "stats_json": '{"score":0,"kills":0}'})
result = server.import_csv_file(path)
assert result["imported_samples"] == 1
assert result["skipped_samples"] == 4
with server.db() as connection:
    assert connection.execute("SELECT br_ceiling_tick FROM replays WHERE sid='abcdef0123456789'").fetchone()[0] == 147
    imported = connection.execute(
        "SELECT country_code,country_name,squad_country_codes,squad_country_names "
        "FROM samples WHERE sid='abcdef0123456789' AND uid='126'").fetchone()
    assert tuple(imported) == ("CN", "China", '["US", "SU"]',
                               '["United States", "Soviet Union"]')
with server.db() as connection:
    assert [row[0] for row in connection.execute(
        "SELECT uid FROM samples ORDER BY uid")] == ["123", "126"]
    connection.executemany(
        "INSERT INTO replays(sid,mode,status,processed_at,player_count) "
        "VALUES(?,'air','done',0,2)",
        [("bbbbbbbbbbbbbbbb",), ("cccccccccccccccc",)])
    connection.executemany(
        "INSERT INTO samples(sid,uid,mode,squad_br,match_br,squad_countries,party_key) "
        "VALUES(?,?,?,?,?,'[]',?)",
        [("bbbbbbbbbbbbbbbb", "201", "air", 2.7, 2.7, "solo:201"),
         ("cccccccccccccccc", "202", "air", 2.7, 2.7, "solo:202"),
         ("cccccccccccccccc", "203", "air", None, 2.7, "solo:203")])
_, _, ranges, _ceilings, _ = server.party_distribution("air", None, None)
assert ranges[27][(27, 27)] == 2  # An unknown BR does not erase a known lower bound.

bounded_sid = "9999999999999999"
with server.db() as connection:
    connection.execute("INSERT INTO battle.matches(sid,mode,match_br_min,match_br_max) "
                       "VALUES(?,'air',12.0,14.0)", (bounded_sid,))
    connection.execute("INSERT INTO replays(sid,mode,status,processed_at,match_br) "
                       "VALUES(?,'air','done',0,14.0)", (bounded_sid,))
    connection.executemany(
        "INSERT INTO samples(sid,uid,mode,squad_br,match_br,squad_countries,party_key) "
        "VALUES(?,?,'air',?,14.0,'[]',?)",
        [(bounded_sid, uid, br, 'solo:'+uid)
         for uid,br in [('901','12.0'),('902','13.3'),('903','14.0')]])
server.refresh_saved_match_intervals()
with server.db() as connection:
    assert connection.execute("SELECT match_br_min FROM battle.matches WHERE sid=?",
                              (bounded_sid,)).fetchone()[0] == 13.3
_, _, ranges, _, _ = server.party_distribution("air", None, None)
assert ranges[133][(133, 140)] == 1
assert ranges[120][(133, 140)] == 0  # Out-of-band player is ignored in analytics.
with server.db() as connection:
    connection.execute("INSERT INTO samples(sid,uid,mode,squad_br,match_br,squad_countries,party_key) "
                       "VALUES(?,'904','air',13.0,14.0,'[]','solo:904')", (bounded_sid,))
server.refresh_saved_match_intervals()
with server.db() as connection:
    assert connection.execute("SELECT match_br_min FROM battle.matches WHERE sid=?",
                              (bounded_sid,)).fetchone()[0] == 13.0
assert server.battle_values(bounded_sid, None, None, 'air', 4, 0, 0, 14.0, None,
                            [12.0, 13.0, 13.3, 14.0])[7:9] == (13.0, 14.0)

mixed_match_sid = "8989898989898989"
with server.db() as connection:
    connection.execute("INSERT INTO replays(sid,mode,status,processed_at) "
                       "VALUES(?,'ground','done',0)", (mixed_match_sid,))
    connection.executemany(
        "INSERT INTO samples(sid,uid,mode,squad_br,match_br,squad_countries,party_key) "
        "VALUES(?,?,'ground',?,?, '[]',?)",
        [(mixed_match_sid, '911', 14.0, 14.0, 'solo:911'),
         (mixed_match_sid, '912', 14.0, 14.3, 'solo:912')])
_, _, ground_ranges, _, _ = server.party_distribution('ground', None, None)
assert ground_ranges[140][(140, 140)] == 1
assert not any(low is None for ranges in ground_ranges.values() for low, _ in ranges)

with server.db() as connection:
    connection.execute("INSERT INTO battle.matches(sid,mode) VALUES('dddddddddddddddd','air')")
    connection.execute("INSERT INTO replays(sid,mode,group_name,status,processed_at) "
                       "VALUES('dddddddddddddddd','realistic','air','done',0)")
    connection.executemany(
        "INSERT INTO samples(sid,uid,mode,team,party_key,configured_vehicles) "
        "VALUES('dddddddddddddddd',?,'air',?,?,?)",
        [("301", 1, "solo:301", '[{"code":"a-20g","mrank":5}]'),
         ("302", 2, "solo:302", '[{"code":"a-20g","mrank":5}]')])
result = server.repair_missing_battle_ratings()
assert result["repaired"] == 1
with server.db() as connection:
    battle = connection.execute("SELECT match_br_min,match_br_max,team1_br_min,"
                                "team2_br_max FROM battle.matches "
                                "WHERE sid='dddddddddddddddd'").fetchone()
    assert tuple(battle) == (2.7, 2.7, 2.7, 2.7)
    assert connection.execute("SELECT COUNT(*) FROM samples WHERE sid='dddddddddddddddd' "
                              "AND squad_br=2.7 AND match_br=2.7").fetchone()[0] == 2
legacy_bot_sid = "5656565656565656"
legacy_unjoined_sid = "6767676767676767"
legacy_human_sid = "7878787878787878"
with server.db() as connection:
    for sid in (legacy_bot_sid, legacy_unjoined_sid, legacy_human_sid):
        connection.execute(
            "INSERT INTO battle.matches(sid,mode,match_br_min,match_br_max,"
            "team2_br_min,team2_br_max,team2_average_squad_br) "
            "VALUES(?,'air',2.7,2.7,2.7,2.7,2.7)", (sid,))
        connection.execute(
            "INSERT INTO samples(sid,uid,player_name,mode,team,stats_json) "
            "VALUES(?,?,'human','air',2,?)",
            (sid, sid[:8], json.dumps({"score": 100})))
    connection.execute(
        "INSERT INTO samples(sid,uid,player_name,mode,team,stats_json) "
        "VALUES(?,'987654321','human','air',1,?)",
        (legacy_unjoined_sid, json.dumps({"score": 0, "kills": 0})))
    connection.execute(
        "INSERT INTO samples(sid,uid,player_name,mode,team,stats_json) "
        "VALUES(?,'987654322','human','air',1,?)",
        (legacy_human_sid, json.dumps({"score": 100})))
    connection.execute(
        "INSERT INTO replays(sid,mode,status,processed_at,team_br_json) "
        "VALUES(?,'realistic','done',0,?)",
        (legacy_unjoined_sid, json.dumps({"1": None, "2": {"min": 2.7,
            "max": 2.7, "average_squad_br": 2.7}})))
assert server.fill_saved_bot_team_brs() == 2
with server.db() as connection:
    assert tuple(connection.execute(
        "SELECT team1_br_min,team1_br_max,team1_average_squad_br "
        "FROM battle.matches WHERE sid=?", (legacy_bot_sid,)).fetchone()) == (2.7, 2.7, 2.7)
    assert connection.execute(
        "SELECT team1_br_min FROM battle.matches WHERE sid=?",
        (legacy_human_sid,)).fetchone()[0] is None
    assert connection.execute(
        "SELECT team1_br_min FROM battle.matches WHERE sid=?",
        (legacy_unjoined_sid,)).fetchone()[0] == 2.7
    assert json.loads(connection.execute(
        "SELECT team_br_json FROM replays WHERE sid=?",
        (legacy_unjoined_sid,)).fetchone()[0])["1"]["min"] == 2.7
    rows = list(server.battle_csv_rows(connection))
    assert rows[0] == server.BATTLE_COLUMNS
    assert not any(column.endswith("_br_range") for column in rows[0])
    assert len(rows[0]) == len(rows[-1])
    assert next(row[8] for row in rows[1:] if row[0] == legacy_bot_sid) == 2.7
with server.db() as connection:
    connection.execute("INSERT INTO battle.matches(sid,mode) VALUES('ffffffffffffffff','air')")
    connection.execute("INSERT INTO replays(sid,mode,group_name,status,processed_at) "
                       "VALUES('ffffffffffffffff','realistic','air','done',0)")
    connection.executemany(
        "INSERT INTO samples(sid,uid,mode,team,party_key,configured_vehicles,stats_json) "
        "VALUES('ffffffffffffffff',?,'air',?,?,?,?)",
        [("401", 1, "solo:401", '[{"code":"a-20g","mrank":5}]', '{"score":300}'),
         ("402", 2, "solo:402", None, '{"score":0}'),
         ("403", 0, None, None, '{"score":0}')])
assert server.remove_unjoined_samples() == 3
assert server.repair_missing_battle_ratings()["repaired"] == 1
with server.db() as connection:
    assert [row[0] for row in connection.execute(
        "SELECT uid FROM samples WHERE sid='ffffffffffffffff' ORDER BY uid")] == ["401"]
    assert tuple(connection.execute(
        "SELECT match_br_min,match_br_max FROM battle.matches "
        "WHERE sid='ffffffffffffffff'").fetchone()) == (2.7, 2.7)
    assert connection.execute("SELECT 1 FROM samples WHERE uid='987654321'").fetchone() is None
assert server.repair_missing_battle_ratings()["repaired"] == 0
legacy_sid = "1212121212121212"
with server.db() as connection:
    connection.execute("INSERT INTO battle.matches(sid,mode) VALUES(?,'air')", (legacy_sid,))
    connection.execute("INSERT INTO replays(sid,mode,group_name,last_part,status,processed_at) "
                       "VALUES(?,'realistic','air',3,'done',0)", (legacy_sid,))
    connection.execute("INSERT INTO samples(sid,uid,player_name,mode,team,party_key,stats_json) "
                       "VALUES(?,'4014227','RXDimA','air',1,'solo:4014227',?)",
                       (legacy_sid, json.dumps({"score": 717})))
with patch.object(server, "download_last_part",
                  side_effect=server.HTTPException(429, "结算段 HTTP 429")):
    server.repair_old_missing_lineups()
assert not server.stop_event.is_set()
assert server.status()["rate_limit_http_status"] == 429
with server.db() as connection:
    assert connection.execute("SELECT retryable FROM lineup_repair_attempts WHERE sid=?",
                              (legacy_sid,)).fetchone()[0] == 1
    connection.execute("UPDATE lineup_repair_attempts SET checked_at=0 WHERE sid=?", (legacy_sid,))
server.rate_limit_cooldown_until = 0
with patch.object(server, "download_last_part", return_value=Path("0003.wrpl")), \
     patch.object(server, "parse_with_lineup_fallback",
                  return_value={"players": [{**resolved_player, "uid": "4014227",
                                             "configured": [{**replay_core.vehicle("a-20g"), "mrank": 5}]}]}):
    server.repair_old_missing_lineups()
with server.db() as connection:
    assert connection.execute("SELECT match_br_max FROM battle.matches WHERE sid=?",
                              (legacy_sid,)).fetchone()[0] == 2.7
    assert json.loads(connection.execute(
        "SELECT configured_vehicles FROM samples WHERE sid=?",
        (legacy_sid,)).fetchone()[0])[0]["code"] == "a-20g"
    assert connection.execute("SELECT 1 FROM lineup_repair_attempts WHERE sid=?",
                              (legacy_sid,)).fetchone() is not None
lower_only_sid = "3434343434343434"
with server.db() as connection:
    connection.execute("INSERT INTO battle.matches(sid,mode,match_br_max) "
                       "VALUES(?,'air',2.7)", (lower_only_sid,))
    connection.execute("INSERT INTO replays(sid,mode,group_name,last_part,status,processed_at) "
                       "VALUES(?,'realistic','air',3,'done',0)", (lower_only_sid,))
    connection.execute("INSERT INTO samples(sid,uid,player_name,mode,team,stats_json) "
                       "VALUES(?,'4014227','RXDimA','air',1,?)",
                       (lower_only_sid, json.dumps({"score": 717})))
with patch.object(server, "download_last_part", return_value=Path("0003.wrpl")), \
     patch.object(server, "parse_with_lineup_fallback",
                  return_value={"players": [{**resolved_player, "uid": "4014227",
                                             "configured": [{**replay_core.vehicle("a-20g"), "mrank": 5}]}]}):
    server.repair_old_missing_lineups()
with server.db() as connection:
    assert tuple(connection.execute(
        "SELECT match_br_min,match_br_max FROM battle.matches WHERE sid=?",
        (lower_only_sid,)).fetchone()) == (2.7, 2.7)
retry_sid = "4545454545454545"
with server.db() as connection:
    connection.execute("INSERT INTO battle.matches(sid,mode) VALUES(?,'air')",
                       (retry_sid,))
    connection.execute("INSERT INTO lineup_repair_attempts "
                       "(sid,checked_at,retryable) VALUES(?,0,0)", (retry_sid,))
    connection.execute("DELETE FROM settings WHERE key='team_interval_repair_v3'")
server.init_db()
with server.db() as connection:
    assert connection.execute("SELECT 1 FROM lineup_repair_attempts WHERE sid=?",
                              (retry_sid,)).fetchone() is None
official_items = [
    {"sessionIdHex": "1010101010101010", "startTime": 1791840000,
     "gameMode": "realistic", "gameType": "randomBattle",
     "statisticGroup": "aircraft", "isCompleted": True},
    {"sessionIdHex": "2020202020202020", "startTime": 1791840001,
     "gameMode": "realistic", "gameType": "randomBattle",
     "statisticGroup": "tank", "isCompleted": True},
    {"sessionIdHex": "3030303030303030", "startTime": 1791840002,
     "gameMode": "arcade", "gameType": "randomBattle",
     "statisticGroup": "aircraft", "isCompleted": True}]
with server.db() as connection:
    connection.execute("CREATE TABLE official_replays(sid TEXT PRIMARY KEY)")
    connection.execute("INSERT INTO settings VALUES('official_index_complete','1')")
server.init_db()
with server.db() as connection:
    assert connection.execute("SELECT 1 FROM sqlite_master WHERE name='official_replays'").fetchone() is None
    assert connection.execute("SELECT 1 FROM settings WHERE key='official_index_complete'").fetchone() is None
assert "coverage" not in server.status()
with patch.object(server, "process_replay") as process:
    server.process_page(official_items)
    server.process_page(official_items)
    assert process.call_count == 4
new_sid = "abababababababac"
lower_squad_member = {**human, "uid": "5", "configured": [{"code": "a-20g", "mrank": 2}]}
with patch.object(server, "download_last_part", return_value=Path("ignored.wrpl")), \
     patch.object(server, "parse_with_lineup_fallback", side_effect=[
         {"players": [human, lower_squad_member, other_human, bot, unspawned]},
         {"players": [human, other_human]}]):
    server.process_replay({**bot_only_item, "sessionIdHex": new_sid})
    short_sid = "be95b0800065709"
    server.process_replay({**bot_only_item, "sessionIdHex": short_sid})
for status_code, limit_sid in [(423, "abababababababe1"), (429, "abababababababe3")]:
    replay_response = Mock(status_code=status_code, headers={})
    with patch.object(server.wt, "request", return_value=replay_response) as official:
        server.process_replay({**bot_only_item, "sessionIdHex": limit_sid})
        official.assert_called_once()
    assert not server.stop_event.is_set()
    assert server.status()["rate_limit_http_status"] == status_code
    assert str(status_code) in server.runtime["last_notice"]
    with server.db() as connection:
        assert tuple(connection.execute("SELECT status,error FROM replays WHERE sid=?",
                                        (limit_sid,)).fetchone()) == ("pending", f"结算段 HTTP {status_code}")
with patch.object(server, "download_last_part", return_value=Path("ignored.wrpl")), \
     patch.object(server, "parse_with_lineup_fallback", return_value={"players": [human, other_human]}):
    server.process_replay({**bot_only_item, "sessionIdHex": "abababababababe2"})
assert server.status()["rate_limit_http_status"] == 429
server.rate_limit_cooldown_until = 0
assert server.valid_sid(short_sid)
assert not server.valid_sid(short_sid + "00")
response = Mock(status_code=200, headers={"Content-Length": "1235"})
response.iter_content.return_value = [b"x" * 1235]
with patch.object(server.wt, "request", return_value=response) as request:
    assert server.download_last_part(short_sid, 1).is_file()
    assert request.call_args.args[0].endswith("/0" + short_sid + "/0001.wrpl")
with patch.object(server.wt, "request", return_value=Mock(status_code=404)) as request:
    assert server.latest_published_part(short_sid, 2) is None
    assert request.call_args.args[0].endswith("/0" + short_sid + "/0002.wrpl")
with server.db() as connection:
    assert connection.execute("SELECT status FROM replays WHERE sid=?",
                              (short_sid,)).fetchone()[0] == "done"
    assert connection.execute("SELECT COUNT(*) FROM samples WHERE sid=?",
                              (short_sid,)).fetchone()[0] == 2
    saved_country = connection.execute(
        "SELECT country,country_code,country_name FROM samples WHERE sid=? AND uid='1'",
        (new_sid,)).fetchone()
    assert tuple(saved_country) == ("美国", "US", "United States")
    assert connection.execute("SELECT br_ceiling_tick FROM replays WHERE sid=?",
                              (new_sid,)).fetchone()[0] == 150
    exported = list(server.player_csv_rows(connection))
    assert "br_ceiling_tick" in exported[0]
    assert exported[0][-1] == "up_tier"
    assert all(row[exported[0].index("br_ceiling_tick")] == 150
               for row in exported[1:] if row[0] == new_sid)
    exported_player = next(row for row in exported[1:] if row[0] == new_sid)
    assert exported_player[exported[0].index("squad_br")] == 2.7
    assert exported_player[-1] == 0
    assert json.loads(exported_player[exported[0].index(
        "configured_vehicles_json")])[0]["mrank"] == 5
    exported_battle = next(row for row in server.battle_csv_rows(connection)
                           if row[0] == new_sid)
    assert exported_battle[server.BATTLE_COLUMNS.index("match_br_max")] == 2.7
    # Both members of team 1 are in one squad, but the individual BRs are 2.7 and 1.7.
    assert exported_battle[-3:] == (71 / 30, 2.2, 2.7)
    assert connection.execute("SELECT squad_br FROM samples WHERE sid=? AND uid='5'",
                              (new_sid,)).fetchone()[0] == 2.7
    connection.execute("INSERT INTO replays(sid,mode,group_name,status,processed_at) "
                       "VALUES('abababababababad','realistic','air','done',0)")
    connection.execute("DELETE FROM settings WHERE key='sid_width_rescan_v1'")
server.save_setting("page", 37)
server.init_db()
assert server.setting("page", 0) == 1
server.save_setting("page", 37)
server.init_db()
assert server.setting("page", 0) == 37
with server.db() as connection:
    assert connection.execute("SELECT COUNT(*) FROM samples WHERE sid=?",
                              (short_sid,)).fetchone()[0] == 2
    assert connection.execute("SELECT br_ceiling_tick FROM replays "
                              "WHERE sid='abababababababad'").fetchone()[0] == 147
with patch.object(zipfile, "ZIP64_LIMIT", 128):
    response = server.export_all_zip()
    with zipfile.ZipFile(response.path) as archive:
        names = archive.namelist()
        assert len(names) == 2
        players = archive.read(next(name for name in names if "players" in name))
        assert len(players) > 128 and b"session_id" in players and b"up_tier" in players
    Path(response.path).unlink()

# Simulate reopening the databases left by a build that allowed BRs up to 20.0.
with server.db() as connection:
    connection.execute("DELETE FROM settings WHERE key='realistic_br_ceilings_v1'")
    for sid, mode, br, code, rank in (
        ("feed1", "air", 15.3, "su_30sm2", 43),
        ("feed2", "ground", 15.7, "unknown_craft", 44),
        ("feed3", "ground", 14.0, "su_30sm2", 39),
    ):
        connection.execute("INSERT INTO replays(sid,group_name,status,processed_at,match_br,br_ceiling_tick) "
                           "VALUES(?,?,'done',0,?,200)", (sid, mode, br))
        connection.execute("INSERT INTO samples(sid,uid,mode,squad_br,match_br,team,party_key,configured_vehicles) "
                           "VALUES(?,'555',?,?,?,1,'solo:555',?)",
                           (sid, mode, br, br, json.dumps([{"code": code, "mrank": rank}])))
        connection.execute("INSERT INTO battle.matches(sid,mode,match_br_min,match_br_max,team1_br_min,team1_br_max) "
                           "VALUES(?,?,?,?,?,?)", (sid, mode, br, br, br, br))
server.prepare_database()
with server.db() as connection:
    for sid, br, ceiling in (("feed1", 15.0, 150), ("feed2", None, 140), ("feed3", 14.0, 140)):
        replay = connection.execute("SELECT match_br,br_ceiling_tick FROM replays WHERE sid=?", (sid,)).fetchone()
        assert tuple(replay) == (br, ceiling), (sid, tuple(replay))
        sample = connection.execute("SELECT squad_br,match_br,configured_vehicles FROM samples WHERE sid=?", (sid,)).fetchone()
        assert tuple(sample)[:2] == (br, br), (sid, tuple(sample))
        assert "mrank" in sample["configured_vehicles"]
        battle = connection.execute("SELECT match_br_max,team1_br_max FROM battle.matches WHERE sid=?", (sid,)).fetchone()
        assert tuple(battle) == (br, br), (sid, tuple(battle))

with Path("battles.csv").open("w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=server.mysql_sync.LEGACY_MATCH_COLUMNS)
    writer.writeheader()
    writer.writerow({"sid": "feed4", "mode": "ground", "match_br_min": 14.7, "match_br_max": 15.7})
assert server.import_battles_file(Path("battles.csv"))["imported_battles"] == 1
with path.open("w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=(*fields, "match_br", "br_ceiling_tick"))
    writer.writeheader()
    writer.writerow({"session_id": "feed4", "uid": "556", "mode": "ground", "squad_br": 15.7,
                     "match_br": 15.7, "br_ceiling_tick": 200})
assert server.import_csv_file(path)["imported_samples"] == 1
with server.db() as connection:
    assert tuple(connection.execute("SELECT match_br,br_ceiling_tick FROM replays WHERE sid='feed4'").fetchone()) == (None, 140)
    assert tuple(connection.execute("SELECT squad_br,match_br FROM samples WHERE sid='feed4'").fetchone()) == (None, None)
    assert connection.execute("SELECT match_br_max FROM battle.matches WHERE sid='feed4'").fetchone()[0] is None

with Path("battles.csv").open("w", newline="", encoding="utf-8") as file:
    writer = csv.DictWriter(file, fieldnames=server.BATTLE_COLUMNS)
    writer.writeheader()
    writer.writerow({"sid": "feed4", "mode": "ground", "match_average_player_br": 12.75,
                     "team1_average_player_br": 12.5, "team2_average_player_br": 13.0})
    for sid, started, n, mean in (("feed5", "22:30", 20, 12.1), ("feed6", "09:00", 10, 12.5),
                                  ("feed7", "00:30", 5, None)):
        writer.writerow({"sid": sid, "mode": "ground", "start_utc": f"2026-10-13T{started}:00Z",
                         "player_count": n, "match_br_max": 13.0, "match_average_player_br": mean})
result = server.import_battles_file(Path("battles.csv"))
assert (result["imported_battles"], result["skipped_battles"]) == (3, 1)
with server.db() as connection:
    row = connection.execute("SELECT match_average_player_br,team1_average_player_br,"
                             "team2_average_player_br FROM battle.matches WHERE sid='feed4'").fetchone()
    assert tuple(row) == (12.75, 12.5, 13.0)
assert server.match_average_br("ground")["items"] == [{"weight": 13.0, "average": 12.3, "matches": 2}]
assert server.match_average_br("ground", 22*60, 2*60)["items"] == [
    {"weight": 13.0, "average": 12.1, "matches": 1}]

with server.db() as connection:
    connection.executemany(
        "INSERT INTO samples(sid,uid,country,mode,squad_br,match_br,squad_countries,party_key) "
        "VALUES(?,?,?,'ground',?,13.0,'[]',?)",
        [(sid, uid, country, br, 'solo:'+uid) for sid, uid, country, br in (
            ("feed5", "571", "美国", 12.3), ("feed5", "572", "美国", 12.3),
            ("feed5", "573", "德国", 13.0), ("feed6", "574", "德国", 12.3),
            ("feed7", "575", "美国", 12.3))])
overview = server.analytics("ground", 12.3)
assert overview["selected"]["sample_count"] == 4
assert overview["selected"]["match_average_player_br"] == 12.3  # Two matches; the extra squad adds no weight.
assert overview["selected"]["match_average_br_difference"] == 0
higher_squad = next(row for row in overview["overview"] if row["weight"] == 13.0)
assert higher_squad["match_average_player_br"] == 12.1
assert higher_squad["match_average_br_difference"] == -0.9
filtered = server.analytics("ground", 12.3, country="德国", teammate_count="0")["selected"]
assert filtered["match_average_player_br"] == 12.5
assert filtered["match_average_br_difference"] == 0.2
assert server.analytics("ground", 12.3, time_start=22*60, time_end=2*60)["selected"]["match_average_player_br"] == 12.1
empty = server.analytics("ground", 12.7)["selected"]
assert empty["match_average_player_br"] is None and empty["match_average_br_difference"] is None

with server.db() as connection:
    connection.executemany(
        "INSERT INTO replays(sid,group_name,status,processed_at,match_br,br_ceiling_tick) "
        "VALUES(?,'air','done',0,?,?)", [("ea1", 6.0, 150), ("ea2", 15.0, 150), ("ea3", 14.7, 147)])
    expected_tiers = {
        "ea1": (0, 1, 2, 3, None, None),
        "ea2": (1, 2, 3, None),
        "ea3": (1, 2, 3),
    }
    for sid, brs in (("ea1", (6.0, 5.7, 5.3, 5.0, 4.7, None)),
                     ("ea2", (15.0, 14.7, 14.3, 13.7)), ("ea3", (14.7, 14.3, 14.0))):
        connection.executemany("INSERT INTO samples(sid,uid,mode,squad_br) VALUES(?,?,'air',?)",
                               ((sid, str(uid), br) for uid, br in enumerate(brs, 1)))
    exported = list(server.player_csv_rows(connection))
    for sid, expected in expected_tiers.items():
        assert tuple(row[-1] for row in exported[1:] if row[0] == sid) == expected

# Use the public production version to filter the actual scan before any download.
class LauncherVersion:
    status_code = 200
    headers = {}
    def __init__(self, text): self.text = text
    def __enter__(self): return self
    def __exit__(self, *exc): pass

dev = {"sessionIdHex": "5970da8e0039779d", "gameVersion": "2.62.0.29", "version": 101429}
live = {"sessionIdHex": "ea4", "gameVersion": "2.61.0.67", "version": 101429}
older_live = {"sessionIdHex": "ea5", "gameVersion": "2.59.0.92"}
unconfirmed_patch = {"sessionIdHex": "ea6", "gameVersion": "2.61.0.68"}
missing_version = {"sessionIdHex": "ea7", "version": 101429}
delivered = []

def check_download_queue(items):
    delivered.append(items)
    if items:
        server.stop_event.set()

server.stop_event.clear()
server.save_setting("page", 1)
server.production_releases_valid_until = 0
with patch.object(server.requests, "get", return_value=LauncherVersion(" 2.61.0.67 ")) as production, \
     patch.object(server, "fetch_page", side_effect=[{"items": [dev]},
                         {"items": [dev, live, older_live, unconfirmed_patch, missing_version]}]) as pages, \
     patch.object(server, "retry_pending"), patch.object(server, "repair_old_missing_lineups"), \
     patch.object(server, "process_page", side_effect=check_download_queue), \
     patch.object(server.stop_event, "wait", return_value=False):
    server.scan_pages()
    assert delivered == [[], [live, older_live]]
    assert [call.args[0] for call in pages.call_args_list] == [1, 2]
    assert production.call_count == 1
    assert production.call_args.kwargs["params"] == {"proj": "warthunder", "tag": ""}
server.stop_event.clear()

new_live = {"gameVersion": "2.63.0.13"}
server.production_releases_valid_until = 0
with patch.object(server.requests, "get", return_value=LauncherVersion("2.63.0.13")):
    assert server.production_items([new_live, live, dev]) == [new_live, live]
server.production_releases_cache = None
with patch.object(server.requests, "get", return_value=LauncherVersion("2.65.0.12")):
    assert server.production_items([new_live, live, dev]) == [new_live, live]
server.production_releases_valid_until = 0
with patch.object(server.requests, "get", return_value=LauncherVersion("NOITEM")), \
     patch.object(server, "fetch_page", return_value={"items": [live, dev]}):
    try:
        server.fetch_scan_page(2)
    except server.HTTPException as error:
        assert error.status_code == 503
    else:
        raise AssertionError("The scan must wait when the production version cannot be confirmed")
"""
            environment = os.environ.copy()
            environment.pop("PYTHONPATH", None)
            smoke_test = isolated / "smoke_test.py"
            smoke_test.write_text(script, encoding="utf-8")
            try:
                completed = subprocess.run(
                    [sys.executable, str(smoke_test)], cwd=isolated, env=environment,
                    text=True, capture_output=True, timeout=15,
                )
            except subprocess.TimeoutExpired as error:
                self.fail(f"isolated process timed out: {error.stdout!r} {error.stderr!r}")
            self.assertEqual(completed.returncode, 0, completed.stderr)


if __name__ == "__main__":
    unittest.main()
