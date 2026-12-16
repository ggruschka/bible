"""Use tiny independent files. No running reader or installed library required."""
import sqlite3
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import bibliotheca as lib


class LibraryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        settings = patch.object(lib, "DATA", Path(tmp.name))
        settings.start()
        self.addCleanup(settings.stop)

    def populate(self):
        with closing(sqlite3.connect(lib.DATA / "bibliotheca.sqlite")) as db:
            db.executescript("""
                CREATE TABLE parallel_text(work,locator,position,title,period,language,latin,vernacular);
                INSERT INTO parallel_text VALUES
                    ('st-main','I-II q. 81 a. 3 ad 1',1,'Summa','pre','es','Proba','Prueba'),
                    ('aug','XX',1,'Aug','pre','es','Liber','Libro'),
                    ('ccc','998',1,'CCC','post','es','Codex','Código');
            """)
        with closing(sqlite3.connect(lib.DATA / "graph.sqlite")) as db:
            db.executescript("""
                CREATE TABLE edges(id INTEGER PRIMARY KEY, source_work,source_locator,
                    source_lang,source_kind,source_note,evidence,context,target_work,target_locator,confidence);
                CREATE TABLE verse_targets(edge_id,book,chapter,verse);
                INSERT INTO edges VALUES
                    (1,'aug','XX','es','body',NULL,'I Cor 15,51','cita','scripture','1Cor 15:51','explicit'),
                    (2,'aug','XX','la','body',NULL,'I Cor 15,51','locus','scripture','1Cor 15:51','explicit'),
                    (3,'ccc','998','es','apparatus',NULL,'1Co 15,51','pie','scripture','1Cor 15:51','explicit'),
                    (4,'st-main','I-II q. 81 a. 3 ad 1','es','body',NULL,'1Co 15,51','?','scripture','1Cor 15:51','candidate'),
                    (5,'st-main','I-II q. 81 a. 3 ad 1','es','body',NULL,'1Co 15','?','scripture','1Cor 15','explicit'),
                    (6,'straubinger-notes','11870','es','footnote',11870,'I-II','nota','st-main','I-II q. 81 a. 3 ad 1','explicit'),
                    (7,'straubinger-notes','11870','es','footnote',11870,'Jn 3,16-18','nota','scripture','John 3:16–18','explicit');
                INSERT INTO verse_targets VALUES
                    (1,'1Cor',15,51),(2,'1Cor',15,51),(3,'1Cor',15,51),(4,'1Cor',15,51),
                    (5,'1Cor',15,0),(7,'John',3,17),(7,'John',3,16),(7,'John',3,18);
                ALTER TABLE edges ADD COLUMN relation TEXT DEFAULT 'cites';
            """)

    def test_incoming_links_and_encoding(self):
        self.assertEqual(lib.parse_address("1Cor.15.51"), ("1Cor", 15, 51))
        self.assertEqual(lib.parse_address("Sir.29"), ("Sir", 29, None))
        for invalid in ("1Cor.15.0", "1Cor.15.51/4", "1Cor.15.-5", "1Cor.15.9999"):
            self.assertIsNone(lib.parse_address(invalid))
        self.assertTrue(lib.section_url("test", "I/II #1").endswith("#test/I%2FII%20%231"))

    def test_standalone(self):
        self.assertIsNone(lib.lookup("John", 1, 1, []))
        self.assertEqual(list(lib.DATA.iterdir()), [])

    def test_inbound_periods_language_pair_and_precision(self):
        self.populate()
        items = lib.lookup("1Cor", 15, 51, [])["inbound"]
        self.assertEqual(len(items), 1)
        self.assertEqual((items[0]["latin"], items[0]["vernacular"]), ("locus", "cita"))
        self.assertEqual(len(lib.lookup("1Cor", 15, 51, [], "all")["inbound"]), 2)
        post = lib.lookup("1Cor", 15, 51, [], "post")["inbound"]
        self.assertEqual([r["source_kind"] for r in post], ["apparatus"])

    def test_outgoing_note_links(self):
        self.populate()
        note = {"source_number": 11870, "source": lib.NOTE_SOURCE}
        result = lib.lookup("1Cor", 15, 51, [note])
        self.assertEqual([(r["work"], r["latin"]) for r in result["cited"]], [("st-main", "Proba")])
        self.assertEqual(result["scripture"], [("John 3:16–18", "John.3.16")])
        note["source"] = "Another commentary"
        self.assertFalse(lib.lookup("1Cor", 15, 51, [note])["cited"])

    def test_grouped_chapters_have_distinct_edition_targets(self):
        self.populate()
        with closing(sqlite3.connect(lib.DATA / "graph.sqlite")) as db:
            db.executescript("""
                CREATE TABLE bible_map(book,chapter,verse,locator);
                INSERT INTO bible_map VALUES('Gen',5,1,'Gen 5');
            """)
        with closing(sqlite3.connect(lib.DATA / "bibliotheca.sqlite")) as db:
            db.executescript("""
                CREATE TABLE sections(work,locator);
                INSERT INTO sections VALUES('bible-torres','Gen 5:1');
            """)
        pairs=dict(lib.lookup("Gen",5,1,[])["parallels"])
        self.assertTrue(pairs["Straubinger"].endswith("bible-straubinger/Gen%205"))
        self.assertTrue(pairs["Torres Amat"].endswith("bible-torres/Gen%205%3A1"))
