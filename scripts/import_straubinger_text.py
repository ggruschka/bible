#!/usr/bin/env python3
"""Verify the January 2024 Corrección 28 text, optionally installing it alongside SWORD."""
import argparse
import hashlib
import json
import sqlite3
from collections import defaultdict
from contextlib import closing
from pathlib import Path

from import_straubinger_notes import ROOT, SOURCE, backup
from query_bible import C28_NAME
from straubinger_pdf import PDF_SHA, verify
from straubinger_text import pdf_pages, read_passages, finalize

# Includes verse keys, text, provenance and the appendix before Baruch 6.
TEXT_SHA = "ad46c7142e6c94be0e6f42cf29badc8cd79258781ae93a754747c625592cf335"
# Recognize the original import and both prior audit passes by hashing the
# verse texts in print order. Check metadata, note links and preface separately.
PRIOR_TEXT_SHA = "c47110ec2cf4ef494bee007dec5417019b409634a8705c7145aff4e62534b96e"
FIRST_AUDIT_SHA = "eecf2c33427812960e16df649d7cbc136c6e0c42cf051d27ddc46d52110d514f"
SECOND_AUDIT_SHA = "905121e05fd88c45141244137d9ecaa9b16a187bb2fcbd03b9a695cd7c4a97fb"
OMISSIONS = {("Mark", 9, 44), ("Mark", 9, 46), ("Acts", 8, 37)}


def verify_text(data, introductions):
    digest = hashlib.sha256(json.dumps([list(data.items()), introductions],
                                       sort_keys=True, ensure_ascii=False).encode())
    verify(digest.hexdigest() == TEXT_SHA, "Unexpected PDF extraction. Check the PDF and PyMuPDF version")
    coverage = defaultdict(set)
    for (book, chapter, verse), row in data.items():
        covered = set(range(verse, (row["verse_end"] or verse) + 1))
        existing = coverage[book, chapter]
        verify(covered.isdisjoint(existing), f"Overlap in {book} {chapter}")
        existing.update(covered)
    gaps = {(b, c, v) for (b, c), nums in coverage.items()
            for v in range(1, max(nums) + 1) if v not in nums}
    verify(gaps == OMISSIONS, f"Unexpected numbering gaps: {gaps}")
    verify(len(data) == 35816 and len(coverage) == 1334 and len({b for b, c in coverage}) == 73,
           "Unexpected coverage")
    return coverage


def prepare(db, pdf):
    names = dict(db.execute("SELECT osis_id,name_es FROM book"))
    introductions = []
    passages = read_passages(pdf_pages(pdf), names, introductions=introductions)
    data = finalize(passages)
    coverage = verify_text(data, introductions)
    chapters = {(b, c): (book_id, chapter_id) for b, c, book_id, chapter_id in db.execute("""
        SELECT b.osis_id,c.number,b.id,c.id FROM chapter c JOIN book b ON b.id=c.book_id
        WHERE b.category!='appendix'
    """)}
    verify(set(coverage) == set(chapters), "Canonical chapter metadata differs")
    rows = []
    for (b, c, v), r in data.items():
        book_id, chapter_id = chapters[b, c]
        rows.append((chapter_id, book_id, c, v, r["text"], r["sequence"], r["page_start"],
                     r["page_end"], r["printed_label"], r["verse_end"], r["editorial"]))

    # No verse text exists for these bracketed numbers. Show their notes
    # at the printed address and next to the following verse in this edition.
    placements = []
    notes = db.execute("""
        SELECT f.id,b.osis_id,f.chapter_number,f.verse_start,f.verse_end
        FROM footnote f JOIN book b ON b.id=f.book_id
        JOIN commentary_source s ON s.id=f.source_id
        WHERE s.name=? AND f.verse_start IS NOT NULL ORDER BY f.id
    """, (SOURCE,)).fetchall()
    for note_id, book, chapter, start, end in notes:
        if (book, chapter, start) in OMISSIONS:
            verify(start + 1 in coverage[book, chapter], "Missing place for omitted verse")
            placements.append((note_id, start + 1, "omitted"))
        else:
            verify(all(v in coverage[book, chapter] for v in range(start, (end or start) + 1)),
                   f"Unlinked footnote {note_id}")
    verify(len(notes) == 13081 and len(placements) == 2, "Import the Corrección 28 notes first")
    prefaces = [(chapters[book, ch][1], *fields) for book, ch, *fields in introductions]
    return rows, placements, prefaces


def has_table(db, name):
    return db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)).fetchone()


def plan(db, rows, placements, prefaces):
    """Return edition ID and audited updates, refusing to overwrite other edits."""
    record = db.execute("SELECT id FROM bible WHERE name=?", (C28_NAME,)).fetchone()
    if not record:
        return None, []
    existing = db.execute("""
        SELECT v.id,v.chapter_id,v.book_id,v.chapter_number,v.verse_number,v.text_clean,
               s.sequence,s.page_start,s.page_end,s.printed_label,s.verse_end,s.editorial
        FROM verse v LEFT JOIN verse_source s ON s.verse_id=v.id
        WHERE v.bible_id=? ORDER BY s.sequence
    """, record).fetchall()
    links = db.execute("""
        SELECT p.footnote_id,p.verse_number,p.reason FROM footnote_placement p
        JOIN footnote f ON f.id=p.footnote_id JOIN commentary_source s ON s.id=f.source_id
        WHERE p.bible_id=? AND s.name=? ORDER BY p.footnote_id
    """, (record[0], SOURCE)).fetchall()
    stored = []
    if has_table(db, "chapter_introduction"):
        stored = db.execute("""
            SELECT chapter_id,heading,title,text,page FROM chapter_introduction
            WHERE bible_id=? ORDER BY chapter_id
        """, record).fetchall()
    mismatch = "Existing Corrección 28 differs from the reviewed imports. No changes made."
    verify(links == placements and len(existing) == len(rows), mismatch)
    changes = []
    for saved, new in zip(existing, rows):
        verify(saved[1:5] == new[:4] and saved[6:] == new[5:], mismatch)
        if saved[5] != new[4]:
            changes.append((new[4], saved[0], new[0]))
    if changes:
        original = json.dumps([r[5] for r in existing], ensure_ascii=False).encode()
        digest = hashlib.sha256(original).hexdigest()
        verify(len(prefaces) == 1, mismatch)
        expected = {PRIOR_TEXT_SHA: 39, FIRST_AUDIT_SHA: 15, SECOND_AUDIT_SHA: 1}
        verify(expected.get(digest) == len(changes), mismatch)
        verify(stored == ([] if digest == PRIOR_TEXT_SHA else list(prefaces)), mismatch)
    else:
        verify(stored == list(prefaces), mismatch)
    return record[0], changes


def install(db, rows, placements, prefaces=()):
    db.execute("PRAGMA foreign_keys=ON")
    with db:
        db.execute("BEGIN IMMEDIATE")
        edition, changes = plan(db, rows, placements, prefaces)
        if edition is not None and not changes:
            return edition
        # Apply the same table definition to old installations and fresh builds.
        with closing(sqlite3.connect(":memory:")) as schema:
            schema.executescript((ROOT / "db/schema.sql").read_text(encoding="utf-8"))
            for name in ("verse_source", "chapter_introduction"):
                if not has_table(db, name):
                    db.execute(schema.execute("SELECT sql FROM sqlite_master WHERE name=?", (name,)).fetchone()[0])
        if changes:
            # Keep verse IDs and related material intact. The update trigger
            # refreshes FTS5. Re-encode whole chapters for contextual search.
            db.executemany("UPDATE verse SET text_clean=? WHERE id=? AND chapter_id=?", changes)
            if has_table(db, "verse_vec") or has_table(db, "verse_vec_noctx"):
                from embed_verses import refresh_chapters
                count = refresh_chapters(db, edition, {ch for _, _, ch in changes})
                print(f"Refreshed SQLite embeddings for {count} chapters.", flush=True)
        else:
            edition = insert_edition(db, rows, placements)
        db.executemany("""
            INSERT INTO chapter_introduction(bible_id,chapter_id,heading,title,text,page)
            VALUES (?,?,?,?,?,?)
            ON CONFLICT(bible_id,chapter_id) DO NOTHING
        """, ((edition, *row) for row in prefaces))
        verify(plan(db, rows, placements, prefaces) == (edition, []), "Import verification failed")
        indexed = db.execute("""
            SELECT COUNT(*), COUNT(DISTINCT verse_id), SUM(v.text_clean IS NOT f.text_clean)
            FROM verse_fts f LEFT JOIN verse v ON v.id=f.verse_id AND v.bible_id=f.bible_id
            WHERE f.bible_id=?
        """, (edition,)).fetchone()
        verify(indexed == (len(rows), len(rows), 0), "Incomplete or stale full-text index")
        verify(not db.execute("PRAGMA foreign_key_check").fetchone(), "Foreign key violation")
        db.execute("""
            INSERT INTO import_log(step,status,records,message,finished_at)
            VALUES (?,'completed',?,?,datetime('now'))
        """, ("correct_straubinger_text" if changes else "import_straubinger_text",
              len(changes or rows), f"{C28_NAME} bible_id={edition}, PDF SHA-256 {PDF_SHA}"))
        return edition


def insert_edition(db, rows, placements):
    edition = db.execute("""
        INSERT INTO bible(name,full_name,language,canon,method,year,description)
        VALUES (?,?,'es','catholic','human',2024,?)
    """, (C28_NAME, "Sagrada Biblia, Mons. Juan Straubinger, Corrección 28",
          f"Enero de 2024. PDF SHA-256 {PDF_SHA}")).lastrowid
    for row in rows:
        verse_id = db.execute("""
            INSERT INTO verse(bible_id,chapter_id,book_id,chapter_number,verse_number,text_clean)
            VALUES (?,?,?,?,?,?)
        """, (edition, *row[:5])).lastrowid
        db.execute("""
            INSERT INTO verse_source(verse_id,sequence,page_start,page_end,printed_label,verse_end,editorial)
            VALUES (?,?,?,?,?,?,?)
        """, (verse_id, *row[5:]))
    db.executemany("""
        INSERT INTO footnote_placement(footnote_id,bible_id,verse_number,reason) VALUES (?,?,?,?)
    """, ((note, edition, verse, reason) for note, verse, reason in placements))
    return edition


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdf", type=Path, required=True)
    parser.add_argument("--db", type=Path, default=ROOT / "bible.db")
    parser.add_argument("--apply", action="store_true", help="Back up and install or update the edition")
    args = parser.parse_args()
    path = args.db.resolve()
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        rows, placements, prefaces = prepare(db, args.pdf)
        print(f"Checked {len(rows)} passages, the Baruch 6 introduction and 13,081 verse notes.", flush=True)
        edition, changes = plan(db, rows, placements, prefaces)
        if changes:
            print(f"Recognized reviewed import. Verses to update: {len(changes)}. "
                  f"Affected chapters: {len({ch for _, _, ch in changes})}.", flush=True)
        elif edition is not None:
            print(f"All stored rows match, bible_id={edition}.")
            return
        if not args.apply:
            print("Read-only verification complete.")
            return
        backup(db, path, "c28-corrections" if changes else "c28-text")
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
        edition = install(db, rows, placements, prefaces)
    print(f"Imported {C28_NAME} as bible_id={edition}.")


if __name__ == "__main__":
    main()
