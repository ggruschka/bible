#!/usr/bin/env python3
"""Import the January 2024 Straubinger footnotes. Read-only unless --apply is given."""
import argparse
import csv
import hashlib
import json
import re
import sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path

from straubinger_pdf import PDF_SHA, extract, verify

ROOT = Path(__file__).resolve().parents[1]
REVIEW = ROOT / "db/straubinger_c28_review.csv"
SOURCE = "Straubinger · Corrección 28"
# Guards against layout changes (including library upgrades) shifting any
# editorial decisions onto the wrong notes. Includes every character and page.
EXTRACTION_SHA = "089883a33ee9b159bb79be7490cfdceff1d739a2e5ac0094102141f4f1826402"

# Extra display locations in SpaPlatense only. The six combined verse rows
# contain the quoted text. Acts 8:37 is a bracketed omission in the PDF.
PLACEMENTS = {
    "Gen.50.26": (25, "merged"),
    "Deut.33.28": (27, "merged"),
    "Ps.55.14": (13, "merged"),
    "Jer.37.21": (20, "merged"),
    "Mark.4.41": (40, "merged"),
    "Acts.7.60": (59, "merged"),
    "Acts.8.37": (38, "omitted"),
    "Rev.3.14": (15, "split"),  # The phrase about Amén occurs in SWORD verse 15.
}


def read_review(rows):
    decisions = {}
    with REVIEW.open(encoding="utf-8-sig", newline="") as file:
        for record in csv.DictReader(file):
            seq = int(record["seq"])
            row = rows[seq - 1]
            verify(seq not in decisions and record["decision"].strip(), f"Review error at {seq}")
            verify(int(record["page"]) == row["page"] and record["marker"] == (row["ref"] or ""),
                   f"Review out of sync at {seq}")
            decisions[seq] = record["reference"]
    verify(len(decisions) == 209 and decisions.get(2825) == "empty", "Incomplete review")
    return decisions


def verse_range(source_ref, text):
    """Translate the two split psalms to continuous numbering, retaining the PDF reference."""
    if source_ref.endswith(".intro"):
        return None, None, None
    _, number, verse = source_ref.split(".")
    chapter = int(number.rstrip("ab"))
    offset = {"9b": 21, "113b": 8}.get(number, 0)
    start = int(verse) + offset
    end = None
    span = re.match(r"^(\d+)-(\d+)\.", text)
    if span:
        verify(int(span[1]) == int(verse), source_ref)
        end = int(span[2]) + offset
    elif re.match(r"^\d+\.?\s*s\.", text):
        end = start + 1
    elif source_ref == "Sir.29.16":
        # PDF p. 2412 prints 16, 17, 18 together. The note names both numbers.
        end = 18
    # Open-ended 'ss.' stays at the anchor. Prose references do not set bounds.
    return chapter, start, end


def prepare(db, pdf):
    book_ids = dict(db.execute("SELECT osis_id,id FROM book"))
    names = dict(db.execute("SELECT osis_id,name_es FROM book"))
    edition = db.execute("SELECT id FROM bible WHERE name='Straubinger (SWORD)'").fetchone()
    verify(edition, "Import the SpaPlatense verses before the notes")
    bible_id = edition[0]
    verses = set(db.execute("SELECT book_id,chapter_number,verse_number FROM verse WHERE bible_id=?",
                            (bible_id,)))
    rows = extract(pdf, names)
    data = json.dumps(rows, sort_keys=True, ensure_ascii=False).encode()
    verify(hashlib.sha256(data).hexdigest() == EXTRACTION_SHA, "Unexpected extraction. Check PyMuPDF version")
    review = read_review(rows)
    records = []
    for seq, row in enumerate(rows, 1):
        ref = review.get(seq, row["ref"])
        text = row["text"]
        if ref == "empty":
            verify(seq == 2825 and not text, "Unexpected empty marker")
            continue
        verify(text and ref, f"Unresolved note {seq}")
        if seq not in review:
            label = re.match(r"^(\d+)\b", text)
            verify(label and int(label[1]) == int(ref.split(".")[-1]), f"Label mismatch at {seq}")
            # Only the second halves need an offset. They were all reviewed.
            ref = ref.replace("Ps.9.", "Ps.9a.").replace("Ps.113.", "Ps.113a.")
        book = book_ids[ref.split(".")[0]]
        chapter, start, end = verse_range(ref, text)
        placement, reason = PLACEMENTS.get(ref, (None, None))
        if chapter is not None:
            if placement is not None:
                verify(((book, chapter, start) in verses) == (reason == "split") and end is None, ref)
            for verse in range(placement or start, (placement or end or start) + 1):
                verify((book, chapter, verse) in verses, f"No display verse for note {seq}, {ref}")
        records.append((seq, book, chapter, start, end, text, ref, row["page"], row["end"],
                        placement, reason))
    verify(len(records) == 13083 and len({r[1] for r in records}) == 73, "Unexpected coverage")
    verify(sum(r[2] is None for r in records) == 2, "Unexpected number of introductions")
    verify(sum(r[4] is not None for r in records) == 873, "Unexpected number of ranges")
    verify(sum(r[-1] is not None for r in records) == len(PLACEMENTS), "Missing placement")
    return bible_id, records


def migrate(db):
    """Rebuild only the legacy footnote table, inside the caller's transaction."""
    columns = [r[1] for r in db.execute("PRAGMA table_info(footnote)")]
    if "source_number" in columns:
        return
    verify(columns == ["id", "source_id", "book_id", "chapter_number", "verse_start", "verse_end", "text"],
           "Unrecognized footnote schema")
    # Use the same DDL as fresh builds. executescript would commit a live transaction.
    with closing(sqlite3.connect(":memory:")) as schema:
        schema.executescript((ROOT / "db/schema.sql").read_text(encoding="utf-8"))
        ddl = dict(schema.execute("SELECT name,sql FROM sqlite_master WHERE sql IS NOT NULL"))
    db.execute("ALTER TABLE footnote RENAME TO footnote_legacy")
    db.execute(ddl["footnote"])
    db.execute("""INSERT INTO footnote(id,source_id,book_id,chapter_number,verse_start,verse_end,text)
                  SELECT * FROM footnote_legacy""")
    db.execute("DROP TABLE footnote_legacy")
    db.execute(ddl["idx_footnote_verse"])
    db.execute(ddl["footnote_placement"])


def already_imported(db, bible_id, records):
    source = db.execute("SELECT id FROM commentary_source WHERE name=?", (SOURCE,)).fetchone()
    if not source:
        return False
    stored = db.execute("""
        SELECT f.source_number,f.book_id,f.chapter_number,f.verse_start,f.verse_end,
               f.text,f.source_ref,f.page_start,f.page_end,p.verse_number,p.reason
        FROM footnote f LEFT JOIN footnote_placement p ON p.footnote_id=f.id AND p.bible_id=?
        WHERE f.source_id=? ORDER BY f.source_number
    """, (bible_id, source[0])).fetchall()
    verify(stored == records, "This source already exists with different data. No changes made.")
    return True


def install(db, bible_id, records):
    db.execute("PRAGMA foreign_keys=ON")
    with db:
        db.execute("BEGIN IMMEDIATE")
        if already_imported(db, bible_id, records):
            return
        migrate(db)
        source_id = db.execute("""
            INSERT INTO commentary_source(name,full_name,language,year,description)
            VALUES (?,?,'es',2024,?)
        """, (SOURCE, "Sagrada Biblia, Mons. Juan Straubinger, Corrección 28",
              f"Enero de 2024. PDF SHA-256 {PDF_SHA}")).lastrowid
        for record in records:
            note_id = db.execute("""
                INSERT INTO footnote(source_id,source_number,book_id,chapter_number,verse_start,
                                     verse_end,text,source_ref,page_start,page_end)
                VALUES (?,?,?,?,?,?,?,?,?,?)
            """, (source_id, *record[:-2])).lastrowid
            placement, reason = record[-2:]
            if placement is not None:
                db.execute("INSERT INTO footnote_placement VALUES (?,?,?,?)",
                           (note_id, bible_id, placement, reason))
        verify(already_imported(db, bible_id, records), "Import did not round-trip")
        verify(not db.execute("PRAGMA foreign_key_check").fetchone(), "Foreign key violation")
        db.execute("""INSERT INTO import_log(step,status,records,message,finished_at)
                      VALUES ('import_straubinger_notes','completed',?,?,datetime('now'))""",
                   (len(records), f"{SOURCE}, PDF SHA-256 {PDF_SHA}"))


def backup(db, path, step="c28"):
    folder = path.parent / "_backup"
    folder.mkdir(exist_ok=True)
    target = folder / f"{path.stem}-before-{step}-{datetime.now():%Y%m%d-%H%M%S-%f}.db"
    target.touch(exist_ok=False)
    with closing(sqlite3.connect(target)) as copy:
        db.backup(copy)
        verify(copy.execute("PRAGMA quick_check").fetchall() == [("ok",)], "Backup check failed")
    print(f"Verified backup: {target}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdf", type=Path, required=True)
    parser.add_argument("--db", type=Path, default=ROOT / "bible.db")
    parser.add_argument("--apply", action="store_true", help="Back up and import the checked notes")
    args = parser.parse_args()
    path = args.db.resolve()
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
        bible_id, records = prepare(db, args.pdf)
        print(f"Checked {len(records)} notes including 2 introductions, "
              f"{sum(r[4] is not None for r in records)} bounded ranges", flush=True)
        if already_imported(db, bible_id, records):
            print("Already imported. All rows match.")
            return
        if not args.apply:
            print("Read-only check complete. Pass --apply to import.")
            return
        backup(db, path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
        install(db, bible_id, records)
    print(f"Imported {len(records)} notes into {path}")


if __name__ == "__main__":
    main()
