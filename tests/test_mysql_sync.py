import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import mysql_sync
import replay_core


class FakeCursor:
    def __init__(self, remote):
        self.remote = remote

    def execute(self, sql, params=None):
        self.sql = sql
        self.remote.statements.append((sql, params))
        if self.remote.fail:
            raise RuntimeError("remote unavailable")

    def executemany(self, sql, rows):
        self.remote.statements.append((sql, rows))

    def fetchall(self):
        columns = self.remote.sample_columns if self.sql.endswith("`samples`") else self.remote.match_columns
        return [(name,) for name in columns]

    def fetchone(self):
        return (1,) if self.remote.has_sample_sqd else None

    def close(self):
        pass


class FakeRemote:
    def __init__(self, fail=False, match_columns=mysql_sync.MATCH_COLUMNS,
                 sample_columns=mysql_sync.MYSQL_SAMPLE_COLUMNS, has_sample_sqd=False):
        self.statements = []
        self.commits = 0
        self.rollbacks = 0
        self.fail = fail
        self.match_columns = match_columns
        self.sample_columns = sample_columns
        self.has_sample_sqd = has_sample_sqd

    def cursor(self):
        return FakeCursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class ChangingRemote(FakeRemote):
    def __init__(self, main_db):
        super().__init__()
        self.main_db = main_db

    def commit(self):
        super().commit()
        with closing(sqlite3.connect(self.main_db)) as db:
            db.execute("UPDATE samples SET player_name='newer' WHERE sid='abc' AND uid='123'")
            db.commit()


class MySQLSyncTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=Path(__file__).resolve().parent)
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.main = self.root / "main.sqlite3"
        self.battle = self.root / "battle.sqlite3"
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("CREATE TABLE settings(key TEXT PRIMARY KEY,value TEXT)")
            types = {"match_br": "REAL", "squad_br": "REAL", "br_ceiling_tick": "INTEGER"}
            db.execute("CREATE TABLE replays(sid TEXT PRIMARY KEY," +
                       ",".join(f"{name} {types.get(name, 'TEXT')}" for name in mysql_sync.REPLAY_COLUMNS[1:]) + ")")
            db.execute("CREATE TABLE samples(sid TEXT,uid TEXT," +
                       ",".join(f"{name} {types.get(name, 'TEXT')}" for name in mysql_sync.SAMPLE_COLUMNS[2:]) +
                       ",PRIMARY KEY(sid,uid))")
            db.execute("INSERT INTO replays(sid,status,processed_at) VALUES('abc','done',1)")
            db.execute("INSERT INTO samples(sid,uid,mode) VALUES('abc','123','air')")
            db.commit()
        with closing(sqlite3.connect(self.battle)) as db:
            db.execute("CREATE TABLE matches(sid TEXT PRIMARY KEY," +
                       ",".join(f"{name} TEXT" for name in mysql_sync.MATCH_COLUMNS[1:]) + ")")
            db.execute("INSERT INTO matches(sid,mode) VALUES('abc','air')")
            db.commit()
        self.config = {"host": "26.48.27.164", "port": 3306,
                       "database": "wtstat_all", "user": "wt_collector", "password": "secret"}

    def test_blank_host_disables_upload(self):
        (self.root / mysql_sync.CONFIG_NAME).write_text(json.dumps({"host": ""}), encoding="utf-8")
        self.assertIsNone(mysql_sync.load_config(self.root))
        mysql_sync.start(self.root, self.main, self.battle)
        self.assertFalse(mysql_sync.status()["enabled"])
        with closing(sqlite3.connect(self.main)) as db:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertNotIn("mysql_sync_outbox", tables)

    def test_mrank_ratings_and_raw_lineup_reach_mysql(self):
        player = {"uid": "123", "team": 1, "auto_squad": True,
                  "configured": [replay_core.craft_vehicle(
                      {"name": "f_2a_adtw", "mrank": 39})]}
        data = {"game_mode": "realistic", "battle_group": "aircraft",
                "players": [player]}
        replay_core.add_battle_ratings(data)
        self.assertEqual((player["max_br"], player["squad_br"], data["match_br"]),
                         (14.0, 14.0, 14.0))
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("UPDATE replays SET match_br=? WHERE sid='abc'", (data["match_br"],))
            db.execute("UPDATE samples SET squad_br=?,match_br=?,configured_vehicles=? "
                       "WHERE sid='abc' AND uid='123'",
                       (player["squad_br"], data["match_br"],
                        json.dumps(player["configured"])))
            db.commit()
        with closing(sqlite3.connect(self.battle)) as db:
            db.execute("UPDATE matches SET match_br_max=? WHERE sid='abc'",
                       (data["match_br"],))
            db.commit()
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        remote = FakeRemote()
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 1)
        inserts = {name: rows for sql, rows in remote.statements
                   for name in ("samples", "matches", "replays")
                   if sql.startswith(f"INSERT INTO `{name}`")}
        sample = inserts["samples"][0]
        self.assertEqual(sample[mysql_sync.SAMPLE_COLUMNS.index("squad_br")], 14.0)
        self.assertEqual(json.loads(sample[mysql_sync.SAMPLE_COLUMNS.index(
            "configured_vehicles")])[0]["mrank"], 39)
        self.assertEqual(inserts["matches"][0][mysql_sync.MATCH_COLUMNS.index(
            "match_br_max")], "14.0")
        self.assertEqual(inserts["replays"][0][mysql_sync.REPLAY_COLUMNS.index(
            "match_br")], 14.0)

    def test_up_tier_after_remote_schema_upgrade(self):
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("UPDATE replays SET match_br=15.0,br_ceiling_tick=150 WHERE sid='abc'")
            db.execute("UPDATE samples SET squad_br=14.7 WHERE sid='abc' AND uid='123'")
            db.executemany("INSERT INTO samples(sid,uid,mode,squad_br) VALUES('abc',?,'air',?)",
                           [("124", 14.3), ("125", 13.7)])
            db.commit()
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        legacy = FakeRemote(sample_columns=mysql_sync.SAMPLE_COLUMNS)
        columns = mysql_sync.remote_sample_columns(legacy)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, legacy, sample_columns=columns), 1)
        (sql, _), = [(sql, rows) for sql, rows in legacy.statements if sql.startswith("INSERT INTO `samples`")]
        self.assertNotIn("`up_tier`", sql)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)

        remote = FakeRemote()
        columns = mysql_sync.remote_sample_columns(remote)
        mysql_sync.queue_up_tier_backfill(self.main, self.battle)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 1)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote, sample_columns=columns), 1)
        (sql, rows), = [(sql, rows) for sql, rows in remote.statements if sql.startswith("INSERT INTO `samples`")]
        self.assertIn("`up_tier`", sql)
        self.assertEqual({row[1]: row[-1] for row in rows}, {"123": 2, "124": 3, "125": None})
        mysql_sync.queue_up_tier_backfill(self.main, self.battle)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)

    def test_backfill_changes_and_acknowledgement(self):
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 2)
        remote = FakeRemote()
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 1)
        self.assertEqual(remote.commits, 1)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 0)
        self.assertEqual(remote.commits, 1)
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("UPDATE samples SET player_name='changed',country_code='CN',"
                       "country_name='China',squad_country_codes='[\"US\"]',"
                       "squad_country_names='[\"United States\"]' "
                       "WHERE sid='abc' AND uid='123'")
            db.commit()
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 1)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 1)
        sample_inserts = [(sql, rows) for sql, rows in remote.statements
                          if sql.startswith("INSERT INTO `samples`")]
        sql, rows = sample_inserts[-1]
        self.assertIn("`country_code`", sql)
        self.assertIn("`squad_country_names`", sql)
        self.assertEqual(rows[0][mysql_sync.SAMPLE_COLUMNS.index("country_code")], "CN")
        self.assertEqual(rows[0][mysql_sync.SAMPLE_COLUMNS.index("country_name")], "China")
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("DELETE FROM samples WHERE sid='abc' AND uid='123'")
            db.commit()
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 1)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)

    def test_sample_sqd_groups_members_and_keeps_member_fields_aligned(self):
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("UPDATE replays SET match_br=15.0,br_ceiling_tick=150 WHERE sid='abc'")
            db.execute("DELETE FROM samples")
            db.executemany(
                "INSERT INTO samples(sid,uid,player_name,country,country_code,"
                "squad_br,mode,party_key,configured_vehicles,stats_json,team) "
                "VALUES('abc',?,?,?,?,?,'air',?,?,?,?)",
                [("123", "甲", "美国", "US", 14.3, "squad:1:8", '[{"name":"plane-a"}]', '{"kills":2}', 1),
                 ("012", "乙", "美国", "US", 14.3, "squad:1:8", '[{"name":"plane-b"}]', None, 1),
                 ("300", "丙", None, None, 14.0, "squad:2:8", None, None, 2),
                 ("400", "丁", None, None, 14.7, "solo:400", None, None, 2),
                 ("500", None, None, None, None, None, None, '{"legacy":NaN}', None),
                 ("501", None, None, None, None, None, None, None, None)],
            )
            db.execute("UPDATE samples SET squad_countries='[null]' WHERE uid='501'")
            db.commit()
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        remote = FakeRemote(has_sample_sqd=True)
        self.assertTrue(mysql_sync.remote_has_sample_sqd(remote))
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote, include_squads=True), 1)
        (rows,) = [rows for sql, rows in remote.statements if sql.startswith("INSERT INTO `sample_sqd`")]
        squads = {row[1]: dict(zip(mysql_sync.SAMPLE_SQD_COLUMNS, row)) for row in rows}
        self.assertEqual(set(squads), {"012", "300", "400", "500", "501"})
        squad = squads["012"]
        self.assertEqual(squad["party_key"], "squad:1:8")
        self.assertEqual((squad["squad_br"], squad["match_br"], squad["mode"], squad["up_tier"]),
                         (14.3, 15.0, "air", 2))
        self.assertEqual(json.loads(squad["uid"]), ["012", "123"])
        self.assertEqual(json.loads(squad["player_name"]), ["乙", "甲"])
        self.assertEqual(json.loads(squad["country"]), ["美国", "美国"])
        self.assertEqual(json.loads(squad["vehicles"]), [[{"name": "plane-b"}], [{"name": "plane-a"}]])
        self.assertEqual(json.loads(squad["stat"]), [None, {"kills": 2}])
        self.assertEqual([member["country_code"] for member in json.loads(squad["extra"])], ["US", "US"])
        self.assertEqual(squads["300"]["party_key"], "squad:2:8")
        self.assertEqual(squads["400"]["up_tier"], 1)
        self.assertEqual({uid: row["grouped"] for uid, row in squads.items()},
                         {"012": 1, "300": 1, "400": 0, "500": 0, "501": 1})
        self.assertIsNone(squads["500"]["party_key"])
        self.assertIsNone(squads["500"]["up_tier"])
        self.assertEqual(json.loads(squads["500"]["stat"]), ['{"legacy":NaN}'])
        self.assertEqual(remote.commits, 1)

    def test_sample_sqd_backfill_requeues_unrated_sessions_and_syncs_deletions(self):
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        legacy = FakeRemote()
        self.assertFalse(mysql_sync.remote_has_sample_sqd(legacy))
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, legacy), 1)
        self.assertFalse(any("`sample_sqd`" in sql for sql, _ in legacy.statements))
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)

        mysql_sync.queue_sample_sqd_backfill(self.main, self.battle)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 1)
        remote = FakeRemote(has_sample_sqd=True, sample_columns=mysql_sync.SAMPLE_COLUMNS)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote, include_squads=True,
                                               sample_columns=mysql_sync.remote_sample_columns(remote)), 1)
        (rows,) = [rows for sql, rows in remote.statements if sql.startswith("INSERT INTO `sample_sqd`")]
        self.assertEqual(json.loads(rows[0][2]), ["123"])
        self.assertIsNone(rows[0][-1])
        mysql_sync.queue_sample_sqd_backfill(self.main, self.battle)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)

        with closing(sqlite3.connect(self.main)) as db:
            db.execute("DELETE FROM samples WHERE sid='abc'")
            db.commit()
        remote.statements.clear()
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote, include_squads=True), 1)
        self.assertIn(("DELETE FROM `sample_sqd` WHERE sid IN (%s)", ("abc",)), remote.statements)
        self.assertFalse(any(sql.startswith("INSERT INTO `sample_sqd`") for sql, _ in remote.statements))

    def test_match_averages_follow_remote_schema(self):
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        with closing(sqlite3.connect(self.battle)) as db:
            db.execute("UPDATE matches SET match_average_player_br=13.0, "
                       "team1_average_player_br=12.7, team2_average_player_br=13.3 WHERE sid='abc'")
            db.commit()
        remote = FakeRemote()
        columns = mysql_sync.remote_match_columns(remote)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote, match_columns=columns), 1)
        (_, rows), = [(sql, rows) for sql, rows in remote.statements if sql.startswith("INSERT INTO `matches`")]
        self.assertEqual(rows[0][-3:], ("13.0", "12.7", "13.3"))

        with closing(sqlite3.connect(self.battle)) as db:
            db.execute("UPDATE matches SET match_average_player_br=13.1 WHERE sid='abc'")
            db.commit()
        legacy = FakeRemote(match_columns=mysql_sync.LEGACY_MATCH_COLUMNS)
        columns = mysql_sync.remote_match_columns(legacy)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, legacy, match_columns=columns), 1)
        (sql, rows), = [(sql, rows) for sql, rows in legacy.statements if sql.startswith("INSERT INTO `matches`")]
        self.assertNotIn("average_player_br", sql)
        self.assertEqual(len(rows[0]), len(mysql_sync.LEGACY_MATCH_COLUMNS))

    def test_remote_failure_keeps_outbox(self):
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        remote = FakeRemote(fail=True)
        with self.assertRaisesRegex(RuntimeError, "remote unavailable"):
            mysql_sync.sync_batch(self.main, self.battle, remote)
        self.assertEqual(remote.rollbacks, 1)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 2)

    def test_change_during_upload_remains_queued(self):
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        remote = ChangingRemote(self.main)
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 1)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 1)

    def test_multiple_sessions_use_one_remote_commit(self):
        with closing(sqlite3.connect(self.main)) as db:
            db.execute("INSERT INTO replays(sid,status,processed_at) VALUES('def','done',2)")
            db.execute("INSERT INTO samples(sid,uid,mode) VALUES('def','456','ground')")
            db.commit()
        with closing(sqlite3.connect(self.battle)) as db:
            db.execute("INSERT INTO matches(sid,mode) VALUES('def','ground')")
            db.commit()
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        remote = FakeRemote()
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 2)
        self.assertEqual(remote.commits, 1)
        self.assertEqual(mysql_sync._pending_count(self.main, self.battle), 0)
        deletes = [sql for sql, _ in remote.statements if sql.startswith("DELETE")]
        self.assertEqual(len(deletes), 3)
        self.assertTrue(all("IN (%s,%s)" in sql for sql in deletes))

    def test_bulk_clear_queues_deletions_and_preserves_triggers(self):
        mysql_sync.install_outbox(self.main, self.battle, self.config)
        with mysql_sync._local_connection(self.main, self.battle) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute("INSERT INTO samples(sid,uid,mode) VALUES('abc','456','air')")
            mysql_sync.clear_mirrored_tables(db)
            for table in ("replays", "samples", "battle.matches"):
                self.assertEqual(db.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0], 0)
            self.assertEqual(len(mysql_sync._pending(db)), 1)
        remote = FakeRemote()
        self.assertEqual(mysql_sync.sync_batch(self.main, self.battle, remote), 1)
        self.assertEqual(len(remote.statements), 3)
        self.assertTrue(all(sql.startswith("DELETE") for sql, _ in remote.statements))
        with mysql_sync._local_connection(self.main, self.battle) as db:
            db.execute("INSERT INTO samples(sid,uid,mode) VALUES('abc','123','air')")
            db.execute("DELETE FROM samples WHERE sid='abc'")
            self.assertEqual(mysql_sync._pending(db), [("abc", 2, None)])


if __name__ == "__main__":
    unittest.main()
