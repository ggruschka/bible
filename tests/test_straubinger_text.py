"""Edition, PDF reading order, bracketed omissions and migration tests."""
import hashlib
import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))
import import_straubinger_text as importer
import query_bible as q
from straubinger_text import Passage, chapter_heading, finalize, read_passages


class PrintTests(unittest.TestCase):
    def test_amos_reading_is_confined_to_the_reviewed_passage(self):
        passage = Passage("Amos", 5, 14, "14", 3294, [
            (3294, 305, "Buscad el bien, y no el mal, para que tengáis"),
            (3294, 327, "y así Yahvé de los ejércitos [vida;"),
            (3294, 349, "estará con vosotros, como lo decís."),
        ])
        other = Passage("Amos", 5, 15, "15", 3294, passage.parts.copy())
        data = finalize([passage, other])
        self.assertEqual(data["Amos", 5, 14]["text"],
                         "Buscad el bien, y no el mal, para que tengáis vida; y así Yahvé "
                         "de los ejércitos estará con vosotros, como lo decís.")
        self.assertEqual(data["Amos", 5, 14]["page_start"], 3294)
        self.assertEqual(data["Amos", 5, 15]["text"], passage.text())
        passage.parts[1] = (3294, 327, "y así Yahvé de los ejércitos vida")
        with self.assertRaisesRegex(ValueError, "Amos 5:14"):
            finalize([passage])

    def test_line_joins_preserve_dash_length_and_source_typos(self):
        verse = Passage("Gen", 31, 47, "47", 1, [
            (1, 50, "Jegar-"), (1, 71, "Sahaduta —"), (1, 92, "Despuésde (sólo)"),
            (1, 92, "en parte."), (1, 87, '"'),
        ])
        self.assertEqual(verse.text(), 'Jegar-Sahaduta —Despuésde (sólo) en parte."')
        verse.parts = [(120, 700, "Betel -"), (120, 721, "antiguamente")]
        self.assertEqual(verse.text(), "Betel -antiguamente")
        verse.parts = [(3960, 700, "lo digo –"), (3961, 25, "en tanto")]
        self.assertEqual(verse.text(), "lo digo –en tanto")
        verse.parts = [(3294, 10, "tengáis"), (3294, 31, "y así Yahvé de los ejércitos [vida;")]
        self.assertEqual(verse.text(), "tengáis y así Yahvé de los ejércitos [vida;")
        verse.parts = [(1, 20, "nombre—"), (1, 40, "sigue - aquí")]
        self.assertEqual(verse.text(), "nombre— sigue - aquí")
        verse.parts = [(2, 100, "(de Dios),"), (2, 100, "sino"), (2, 95, ".")]
        self.assertEqual(verse.text(), "(de Dios), sino.")

    def test_baruch_preface_is_separate_and_glyph_fix_is_font_specific(self):
        main = "MaiandraGD-Regular"
        spans = [
            (main, 22.1, 42, 30, "Baruc 5"), (main, 11, 42, 50, "9"),
            (main, 18, 50, 55, "Fin - ¾"), ("SymbolMT", 18, 80, 55, "¾"),
            ("SymbolMT", 18, 99, 55, "-"),
            (main, 24, 42, 70, "Apéndice"),
            ("Cambria-Italic", 18, 42, 90, "Carta de jeremías a los desterrados"),
            (main, 18, 42, 110, "Copia"), (main, 18, 42, 130, "de la"),
            (main, 18, 42, 150, "carta."), (main, 18, 42, 175, "Volver al Indice"),
            (main, 22.1, 42, 195, "Baruc 6"), (main, 11, 42, 215, "1"),
            (main, 18, 52, 220, "Principio."),
        ]
        intros = []
        with patch("straubinger_text.read_boundaries", return_value={}):
            data = finalize(read_passages([(2949, spans)], {"Bar": "Baruc"}, introductions=intros))
        self.assertEqual(data["Bar", 5, 9]["text"], "Fin - ¾—−")
        self.assertEqual(data["Bar", 6, 1]["text"], "Principio.")
        self.assertEqual(intros, [("Bar", 6, "Apéndice", "Carta de jeremías a los desterrados",
                                   "Copia de la carta.", 2949)])

    def test_psalm_parts(self):
        titles = {"salmo": "Ps"}
        self.assertEqual(chapter_heading(titles, 22.1, "Salmo 9 b (10)"), ("Ps", 9, 21))
        self.assertEqual(chapter_heading(titles, 22.1, "Salmo 113 b (115)"), ("Ps", 113, 8))
        self.assertIsNone(chapter_heading(titles, 22.1, "EPÍLOGO"))

    def test_skip_notes_and_preserve_words_after_heading(self):
        main = "MaiandraGD-Regular"
        pages = [(3461, [
            (main, 22.1, 200, 30, "MATEO I"),
            (main, 10.9, 42, 45, "1"),
            (main, 18, 50, 50, "Primer texto"),
            (main, 11, 90, 45, "*"),
            (main, 18, 95, 50, "."),
            ("Tahoma", 13.9, 42, 700, "1. Nota separada"),
        ]), (3462, [
            (main, 18, 56, 20, "T"),
            (main, 14.4, 66, 20, "ÍTULO"),
            (main, 18, 120, 20, ". Continúa aquí."),
            (main, 10.9, 250, 15, "2"),
            (main, 18, 256, 20, "Segundo texto."),
        ])]
        with patch("straubinger_text.read_boundaries", return_value={}):
            result = finalize(read_passages(pages, {"Matt": "Mateo"}))
        self.assertEqual(result["Matt", 1, 1]["text"], "Primer texto. Continúa aquí.")
        self.assertEqual(result["Matt", 1, 1]["page_end"], 3462)
        self.assertEqual(result["Matt", 1, 2]["text"], "Segundo texto.")

    def test_omissions_and_transposition(self):
        def passage(book, chapter, number, text):
            return Passage(book, chapter, number, str(number), 1, [(1, 10, text)])
        data = finalize([passage("Mark", 9, 43, "Fin. ["), passage("Mark", 9, 44, "]."),
                         passage("John", 18, 13, "Fin. ["), passage("John", 18, 24, "Texto]."),
                         passage("John", 18, 14, "Siguiente."),
                         passage("John", 18, 24, "[Va después del 13].")])
        self.assertNotIn(("Mark", 9, 44), data)
        self.assertEqual(data["Mark", 9, 43]["editorial"], "[44].")
        self.assertEqual(data["John", 18, 24]["text"], "[Texto].")
        self.assertEqual(data["John", 18, 24]["sequence"], 3)
        self.assertEqual(data["John", 18, 24]["editorial"], "[Va después del 13].")


class EditionTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        path = Path(folder.name) / "editions.db"
        settings = patch.multiple(q, DB_PATH=str(path), _default_bid=None)
        settings.start()
        self.addCleanup(settings.stop)
        self.db = sqlite3.connect(path)
        self.addCleanup(self.db.close)
        self.db.executescript((ROOT / "db/schema.sql").read_text(encoding="utf-8"))
        self.db.executescript("""
            DROP TABLE verse_source;
            INSERT INTO testament VALUES (1,'AT','OT','AT');
            INSERT INTO book(id,testament_id,name_es,abbrev_es,slug,osis_id)
                VALUES (1,1,'Prueba','Pr','prueba','Test');
            INSERT INTO chapter(id,book_id,number) VALUES (1,1,1);
            INSERT INTO bible(name,language) VALUES ('Straubinger (SWORD)','es');
            INSERT INTO verse(bible_id,chapter_id,book_id,chapter_number,verse_number,text_clean)
                VALUES (1,1,1,1,1,'Anterior');
        """)
        self.rows = [(1, 1, 1, 1, "Nuevo", 1, 1, 2, "1", None, None),
                     (1, 1, 1, 4, "Adelantado", 2, 2, 2, "4", None, None),
                     (1, 1, 1, 2, "Combinado", 3, 2, 2, "2–3", 3, None)]

    def test_add_and_repeat(self):
        edition = importer.install(self.db, self.rows, [])
        self.assertEqual(q.default_bible_id(), edition)
        self.assertEqual(q.get_verse(1, 1, 1, bible_id=1)["text"], "Anterior")
        self.assertEqual(q.get_verse(1, 1, 3)["text"], "Combinado")
        self.assertEqual([r["verse"] for r in q.get_chapter(1, 1)], [1, 4, 2])
        self.assertEqual(q.search_text("Anterior"), [])
        self.assertEqual(len(q.search_text("Nuevo")), 1)
        changes = self.db.total_changes
        importer.install(self.db, self.rows, [])
        self.assertEqual(self.db.total_changes, changes)
        with self.assertRaises(ValueError):
            importer.install(self.db, self.rows[:-1], [])

    def test_failed_import_leaves_text_and_fts_intact(self):
        with self.assertRaises(sqlite3.IntegrityError):
            importer.install(self.db, self.rows + self.rows[:1], [])
        self.assertEqual(q.available_bibles(), {1: "Straubinger (SWORD)"})
        self.assertEqual(q.search_text("Nuevo", bible_id=2), [])
        self.assertEqual(len(q.search_text("Anterior")), 1)
        self.assertFalse(self.db.execute("SELECT 1 FROM sqlite_master WHERE name='verse_source'").fetchone())

    def test_in_place_upgrade_is_guarded_atomic_and_repeatable(self):
        old = [(1, 1, 1, n, f"Original {n}", n, 1, 1, str(n), None, None) for n in range(1, 40)]
        new = [(*r[:4], f"Corregido {r[3]}", *r[5:]) for r in old]
        edition = importer.install(self.db, old, [])
        self.db.execute("DROP TABLE chapter_introduction")
        ids = self.db.execute("SELECT id FROM verse ORDER BY id").fetchall()
        preface = [(1, "Apéndice", "Carta", "Introducción", 2949)]
        with self.assertRaises(ValueError):
            importer.install(self.db, new, [], preface)
        digest = hashlib.sha256(json.dumps([r[4] for r in old]).encode()).hexdigest()
        with patch.object(importer, "PRIOR_TEXT_SHA", digest):
            # Failure after verse and FTS updates rolls back the added table too.
            with self.assertRaises(sqlite3.IntegrityError):
                importer.install(self.db, new, [], [(1, "Apéndice", "Carta", "Introducción", 0)])
            self.assertIsNone(importer.has_table(self.db, "chapter_introduction"))
            self.assertEqual(len(q.search_text("Original", bible_id=edition, limit=40)), 39)
            self.assertEqual(importer.install(self.db, new, [], preface), edition)
        self.assertEqual(ids, self.db.execute("SELECT id FROM verse ORDER BY id").fetchall())
        self.assertEqual(q.get_chapter_introduction(1, 1)["text"], "Introducción")
        self.assertEqual(q.search_text("Original"), [])
        self.assertEqual(len(q.search_text("Corregido", limit=40)), 39)
        self.assertEqual(q.get_verse(1, 1, 1, bible_id=1)["text"], "Anterior")
        before = self.db.total_changes
        importer.install(self.db, new, [], preface)
        self.assertEqual(before, self.db.total_changes)
        with self.assertRaises(ValueError):
            importer.install(self.db, new, [], [])

    def test_followup_preserves_and_checks_first_audit_preface(self):
        old = [(1, 1, 1, n, f"Texto — anterior {n}", n, 1, 1, str(n), None, None)
               for n in range(1, 16)]
        new = [(*r[:4], r[4].replace("— ", "—"), *r[5:]) for r in old]
        preface = [(1, "Apéndice", "Carta", "Introducción", 2949)]
        edition = importer.install(self.db, old, [], preface)
        digest = hashlib.sha256(json.dumps([r[4] for r in old], ensure_ascii=False).encode()).hexdigest()
        with patch.object(importer, "FIRST_AUDIT_SHA", digest):
            with self.assertRaises(ValueError):
                importer.install(self.db, new, [], [(1, "Apéndice", "Otra", "Introducción", 2949)])
            self.assertEqual(importer.install(self.db, new, [], preface), edition)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM chapter_introduction").fetchone()[0], 1)
        self.assertEqual(q.get_verse(1, 1, 1)["text"], "Texto —anterior 1")
        self.assertEqual(importer.plan(self.db, new, [], preface), (edition, []))

    def test_single_verse_update_after_second_review(self):
        preface = [(1, "Apéndice", "Carta", "Introducción", 2949)]
        edition = importer.install(self.db, self.rows, [], preface)
        new = [(*self.rows[0][:4], "tengáis vida;", *self.rows[0][5:]), *self.rows[1:]]
        digest = hashlib.sha256(json.dumps([r[4] for r in self.rows]).encode()).hexdigest()
        with patch.object(importer, "SECOND_AUDIT_SHA", digest):
            with self.assertRaises(ValueError):
                importer.plan(self.db, new, [], [])
            self.assertEqual(importer.install(self.db, new, [], preface), edition)
        self.assertEqual(q.search_text("Nuevo"), [])
        self.assertEqual(len(q.search_text('"tengáis vida"')), 1)
        self.assertEqual(q.get_verse(1, 1, 1, bible_id=1)["text"], "Anterior")
        self.assertEqual(importer.plan(self.db, new, [], preface), (edition, []))
