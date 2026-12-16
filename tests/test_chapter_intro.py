"""Verify that a printed chapter preface stays separate from verses and notes."""
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import query_bible as q


class ChapterIntroductionTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name) / "chapters.db"
        settings = patch.multiple(q, DB_PATH=str(path), _default_bid=None)
        settings.start()
        self.addCleanup(settings.stop)
        self.db = sqlite3.connect(path)
        self.addCleanup(self.db.close)
        self.db.executescript((ROOT / "db/schema.sql").read_text(encoding="utf-8"))
        self.db.executescript("""
            INSERT INTO testament VALUES (1,'AT','OT','AT');
            INSERT INTO book(id,testament_id,name_es,abbrev_es,slug,osis_id,category)
                VALUES (1,1,'Baruc','Ba','baruc','Bar','prophecy');
            INSERT INTO chapter(id,book_id,number) VALUES (10,1,5),(11,1,6);
            INSERT INTO bible(name,language)
                VALUES ('Straubinger (SWORD)','es'),('Straubinger (Corrección 28)','es');
            INSERT INTO verse(bible_id,chapter_id,book_id,chapter_number,verse_number,text_clean)
                VALUES (1,11,1,6,1,'Anterior'),(2,10,1,5,9,'Fin.'),(2,11,1,6,1,'Principio.');
            INSERT INTO chapter_introduction(bible_id,chapter_id,heading,title,text,page)
                VALUES (2,11,'Apéndice','Carta de jeremías a los desterrados','Prefacio.',2949);
        """)

    def test_preface_belongs_to_one_chapter_and_edition(self):
        self.assertEqual(q.get_chapter_introduction("Bar", 6), {
            "heading": "Apéndice", "title": "Carta de jeremías a los desterrados",
            "text": "Prefacio.", "page": 2949,
        })
        self.assertIsNone(q.get_chapter_introduction(1, 6, bible_id=1))
        self.assertIsNone(q.get_chapter_introduction("Baruc", 5))
        self.assertEqual(q.get_verse("Bar", 5, 9)["text"], "Fin.")
        self.assertEqual([v["text"] for v in q.get_chapter("Bar", 6)], ["Principio."])
        self.assertEqual(q.get_chapter_footnotes("Bar", 6), [])
        self.assertEqual(q.search_text("Prefacio"), [])

    def test_legacy_database(self):
        self.db.execute("DROP TABLE chapter_introduction")
        self.assertIsNone(q.get_chapter_introduction("Bar", 6))
        self.assertEqual(q.get_verse("Bar", 6, 1)["text"], "Principio.")
