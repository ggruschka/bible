"""Run with python -m unittest discover -s tests, without a PDF or live database."""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import import_straubinger_notes as notes
import query_bible as query


class FootnoteTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name) / "test.db"
        settings = patch.multiple(query, DB_PATH=str(path), _default_bid=1)
        settings.start()
        self.addCleanup(settings.stop)
        self.db = sqlite3.connect(path)
        self.addCleanup(self.db.close)
        self.db.executescript((ROOT / "db/schema.sql").read_text(encoding="utf-8"))
        self.db.executescript("""
            INSERT INTO testament VALUES (1,'AT','OT','AT');
            INSERT INTO book(id,testament_id,name_es,slug,osis_id) VALUES (1,1,'Prueba','prueba','Test');
            INSERT INTO bible(name,language) VALUES ('A','es'),('B','es');
        """)
        self.records = [
            (1, 1, None, None, None, "Intro", "Test.intro", 1, 1, None, None),
            (2, 1, 1, 1, 2, "1 s. Range", "Test.1.1", 1, 2, None, None),
            (3, 1, 1, 1, None, "Gloss", "Test.1.1", 2, 2, None, None),
            (4, 1, 1, 3, None, "[3] Omitted", "Test.1.3", 3, 3, 4, "omitted"),
        ]

    def legacy_schema(self):
        self.db.executescript("""
            DROP TABLE footnote_placement;
            DROP TABLE footnote;
            CREATE TABLE footnote (
                id INTEGER PRIMARY KEY, source_id INTEGER, book_id INTEGER,
                chapter_number INTEGER NOT NULL, verse_start INTEGER NOT NULL,
                verse_end INTEGER, text TEXT, UNIQUE(source_id,book_id,chapter_number,verse_start)
            );
            INSERT INTO commentary_source(name) VALUES ('Other source');
            INSERT INTO footnote VALUES (23,1,1,1,5,NULL,'Prior note');
        """)

    def test_ranges(self):
        for label in ("1 s. Body", "1. s. Body", "1 s.: Body"):
            self.assertEqual(notes.verse_range("Ps.113b.1", label), (113, 9, 10))
        self.assertEqual(notes.verse_range("Ps.9b.11", "11 ss. Body"), (9, 32, None))
        self.assertEqual(notes.verse_range("Tob.9.9", "9-11. Body"), (9, 9, 11))
        self.assertEqual(notes.verse_range("Sir.29.16", "16 ss. Body"), (29, 16, 18))

    def test_reading_order_and_bounds(self):
        notes.install(self.db, 1, self.records)
        self.assertEqual(len(query.get_chapter_footnotes("Test", 1)), 4)
        self.assertEqual(query.get_chapter_footnotes("Test", 2), [])
        self.assertEqual([r["source_number"] for r in query.get_footnotes(1, 1, 1)], [2, 3])
        self.assertEqual([r["source_number"] for r in query.get_footnotes(1, 1, 2)], [2])
        self.assertEqual(query.get_footnotes(1, 1, 3), query.get_footnotes(1, 1, 4))
        self.assertEqual(query.get_footnotes(1, 1, 4, bible_id=2), [])
        self.assertEqual(query.get_footnotes(1, 1, 3, bible_id=2)[0]["text"], "[3] Omitted")

    def test_migration_preserves_existing_notes_and_repeat_is_safe(self):
        self.legacy_schema()
        before = query.get_footnotes(1, 1, 5)
        notes.install(self.db, 1, self.records)
        self.assertEqual(query.get_footnotes(1, 1, 5), before)
        changes = self.db.total_changes
        notes.install(self.db, 1, self.records)
        self.assertEqual(self.db.total_changes, changes)
        with self.assertRaises(ValueError):
            notes.install(self.db, 1, self.records[:-1])

    def test_failed_migration_rolls_back_schema_and_data(self):
        self.legacy_schema()
        with self.assertRaises(sqlite3.IntegrityError):
            notes.install(self.db, 1, self.records + self.records[:1])
        self.assertEqual(query.get_footnotes(1, 1, 5)[0]["id"], 23)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM commentary_source").fetchone()[0], 1)
        self.assertNotIn("source_number", [r[1] for r in self.db.execute("PRAGMA table_info(footnote)")])
