"""Exercise transactional SQLite refresh with synthetic vectors, without inference."""
import sqlite3
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
try:
    import numpy as np
    import sqlite_vec
    import embed_verses as embed
except ImportError as exc:
    raise unittest.SkipTest(f"Optional embedding dependencies unavailable: {exc}") from exc


def vector(index):
    dense = np.zeros(embed.DENSE_DIM, dtype=np.float32)
    dense[index] = 1
    return dense


def encode(*args):
    verses = args[4]
    return [dict(verse_id=vid, dense=vector(i), sparse={"1": vid},
                 colbert=np.stack([vector(i)] * (i + 1)).astype(np.float16), num_tokens=i + 1)
            for i, (vid, _) in enumerate(verses)]


class RefreshTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.executescript("""
            CREATE TABLE verse(id INTEGER PRIMARY KEY, bible_id, chapter_id, verse_number, text_clean);
            CREATE TABLE verse_source(verse_id INTEGER PRIMARY KEY, sequence INTEGER);
            INSERT INTO verse VALUES (1,1,7,1,'SWORD'), (2,2,7,14,'Last'),
                (3,2,7,24,'Before'), (4,2,8,1,'Untouched'), (5,3,7,1,'Unindexed');
            INSERT INTO verse_source VALUES (2,2),(3,1),(4,3);
        """)
        embed.load_sqlite_vec(self.db)
        embed.create_vec_tables(self.db)
        embed.create_regular_tables(self.db)
        self.db.execute("""CREATE VIRTUAL TABLE chapter_vec USING vec0(
                        chapter_id INTEGER PRIMARY KEY, embedding float[1024] distance_metric=cosine)""")
        old = embed.serialize_float32(vector(10))
        self.db.execute("INSERT INTO chapter_vec VALUES (7,?)", (old,))
        self.db.executemany("INSERT INTO chapter_vec_by_bible (bible_id,chapter_id,embedding) VALUES (?,?,?)",
                            [(1, 7, old), (2, 7, old), (2, 8, old)])
        for suffix in ("", "_noctx"):
            for vid in range(1, 5):
                self.db.execute(f"INSERT INTO verse_vec{suffix} VALUES (?,?)", (vid, old))
                self.db.execute(f"INSERT INTO verse_sparse{suffix} VALUES (?,?)", (vid, "{}"))
                self.db.execute(f"INSERT INTO verse_colbert{suffix} VALUES (?,?,?)",
                                (vid, 1, vector(10).astype(np.float16).tobytes()))
        self.db.commit()
        self.before = self.snapshot()
        self.db.execute("UPDATE verse SET text_clean='Updated' WHERE id=3")
        for owner, name, options in [
                (embed.torch.cuda, "is_available", dict(return_value=False)),
                (embed, "load_model", dict(return_value=(None,) * 4)),
                (embed, "encode_chapter", dict(side_effect=encode)),
                (embed, "encode_batch_nocontext", dict(side_effect=encode))]:
            mock = patch.object(owner, name, **options)
            mock.start()
            self.addCleanup(mock.stop)

    def snapshot(self):
        tables = ["verse", "chapter_vec", "chapter_vec_by_bible"]
        tables += [base + suffix for base in ("verse_vec", "verse_sparse", "verse_colbert")
                   for suffix in ("", "_noctx")]
        return {name: self.db.execute(f"SELECT * FROM {name} ORDER BY 1,2").fetchall() for name in tables}

    def test_scoped_updates_and_caller_rollback(self):
        self.assertEqual(embed.refresh_chapters(self.db, 2, [7, 7]), 1)
        self.assertTrue(self.db.in_transaction)
        for encoder in (embed.encode_chapter, embed.encode_batch_nocontext):
            encoder.assert_called_once_with(None, None, None, None, [(3, "Updated"), (2, "Last")], "cpu")
        after = self.snapshot()
        for table in after:
            if table.startswith("verse_"):
                changed = [a[0] for a, b in zip(after[table], self.before[table]) if a != b]
                self.assertEqual(changed, [2, 3], table)
        self.assertEqual(after["chapter_vec"], self.before["chapter_vec"])
        changed = [a for a, b in zip(after["chapter_vec_by_bible"], self.before["chapter_vec_by_bible"])
                   if a != b]
        self.assertEqual([row[1:3] for row in changed], [(2, 7)])
        dense = np.frombuffer(changed[0][-1], dtype=np.float32)
        np.testing.assert_allclose(dense, (vector(0) + 2 * vector(1)) / np.sqrt(5), rtol=1e-6)
        self.db.rollback()
        self.assertEqual(self.snapshot(), self.before)

    def test_unindexed_edition_is_skipped(self):
        self.assertEqual(embed.refresh_chapters(self.db, 3, [7]), 0)
        self.assertEqual(embed.refresh_chapters(self.db, 2, []), 0)
        blank = sqlite3.connect(":memory:")
        self.addCleanup(blank.close)
        blank.execute("BEGIN")
        self.assertEqual(embed.refresh_chapters(blank, 2, [7]), 0)
        embed.load_model.assert_not_called()
        self.assertTrue(self.db.in_transaction)

    def test_multiple_chapters_on_reopened_connection(self):
        self.db.rollback()
        other = sqlite3.connect(":memory:")
        self.addCleanup(other.close)
        self.db.backup(other)
        other.row_factory = sqlite3.Row
        other.execute("BEGIN IMMEDIATE")
        other.execute("UPDATE verse SET text_clean='Current' WHERE id=4")
        self.assertEqual(embed.refresh_chapters(other, 2, [8, 7]), 2)
        self.assertEqual(embed.encode_chapter.call_count, 2)
        embed.encode_chapter.assert_called_with(None, None, None, None, [(4, "Current")], "cpu")
        self.assertTrue(other.in_transaction)

    def test_refuse_partial_index_or_ambiguous_source(self):
        for sql in ("DELETE FROM verse_sparse_noctx WHERE verse_id=2",
                    "DELETE FROM chapter_vec_by_bible WHERE bible_id=2 AND chapter_id=7",
                    "INSERT INTO chapter_vec_by_bible (bible_id,chapter_id,embedding) "
                    "SELECT 2,7,embedding FROM chapter_vec",
                    "DELETE FROM verse_source WHERE verse_id=3",
                    "UPDATE verse_source SET sequence=2 WHERE verse_id=3"):
            with self.subTest(sql=sql):
                self.db.execute(sql)
                with self.assertRaises(ValueError):
                    embed.refresh_chapters(self.db, 2, [7])
                self.assertTrue(self.db.in_transaction)
                self.db.rollback()
        embed.load_model.assert_not_called()

    def test_incomplete_encoder_results_can_be_rolled_back(self):
        embed.encode_batch_nocontext.side_effect = lambda *args: []
        with self.assertRaisesRegex(ValueError, "Incomplete verse_vec_noctx"):
            embed.refresh_chapters(self.db, 2, [7])
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertEqual(self.snapshot(), self.before)

    def test_caller_must_own_transaction(self):
        self.db.rollback()
        with self.assertRaisesRegex(ValueError, "transaction"):
            embed.refresh_chapters(self.db, 2, [7])
        embed.load_model.assert_not_called()


if __name__ == "__main__":
    unittest.main()
