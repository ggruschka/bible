"""Optional read-only links to the local Bibliotheca library and citation index."""
import os
import re
import sqlite3
from contextlib import closing
from pathlib import Path
from urllib.parse import quote


DATA = Path(os.environ.get(
    "BIBLIOTHECA_DATA", Path(__file__).resolve().parents[2] / "bibliotheca" / "data"
))
READER = "http://127.0.0.1:8765/"
NOTE_SOURCE = "Straubinger · Corrección 28"


def parse_address(ref):
    """A Bible link uses OSIS and the app's chapter and verse numbering."""
    m = re.fullmatch(r"([1-3]?[A-Za-z]{2,8})\.([1-9][0-9]{0,2})(?:\.([1-9][0-9]{0,2}))?", ref)
    if m:
        return m[1], int(m[2]), int(m[3]) if m[3] else None
    return None


def section_url(work, locator):
    return READER + "#" + quote(work, safe="") + "/" + quote(locator, safe="")


def installed():
    return (DATA / "graph.sqlite").is_file() and (DATA / "bibliotheca.sqlite").is_file()


def _read_only(path):
    return path.resolve().as_uri() + "?mode=ro"


def _previews(rows):
    """Show one item per passage, with the actual matching context in each language."""
    groups = {}
    for row in rows:
        key = (row["work"], row["locator"], row["source_kind"], row["source_note"])
        if key not in groups:
            groups[key] = dict(row)
            if row["source_note"] is None:
                # Only display languages containing a matched citation.
                groups[key].update(latin=None, vernacular=None)
        item = groups[key]
        if row["source_note"] is None and row["context"]:
            side = "latin" if row["source_lang"] == "la" else "vernacular"
            item[side] = row["context"]
    return list(groups.values())


def lookup(osis, chapter, verse, notes, period="pre"):
    """Look up explicit citations to an address and references from C28 notes.

    The reader can run without either library file. Candidate edges and general
    chapter references are never presented as direct citations of this verse.
    """
    if not installed():
        return None
    note_numbers = sorted({n["source_number"] for n in notes
                           if n["source"] == NOTE_SOURCE and n.get("source_number") is not None})
    with closing(sqlite3.connect(_read_only(DATA / "graph.sqlite"), uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        db.execute("ATTACH DATABASE ? AS library", (_read_only(DATA / "bibliotheca.sqlite"),))
        db.execute("PRAGMA query_only=ON")
        # A rebuilt edition can retain the same locator with different wording.
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='editions'").fetchone():
            mismatch = db.execute("""
                SELECT 1 FROM library.works w LEFT JOIN main.editions g ON g.work=w.slug
                WHERE w.import_sha256 IS NOT g.import_hash LIMIT 1
            """).fetchone()
            if mismatch:
                raise sqlite3.DatabaseError("Rebuild the Bibliotheca citation index")
        # Match by stable work / locator, as the integer IDs change on rebuild.
        fields = """
            p.work, p.locator, p.title, p.language, p.period,
            substr(p.latin,1,190) AS latin, substr(p.vernacular,1,190) AS vernacular,
            e.source_kind, e.source_note, e.source_locator, e.source_lang, e.evidence, e.context,
            e.relation"""
        inbound = _previews(db.execute(f"""
            SELECT {fields} FROM verse_targets v JOIN edges e ON e.id=v.edge_id
            JOIN library.parallel_text p ON p.work=e.source_work AND p.locator=e.source_locator
            WHERE v.book=? AND v.chapter=? AND v.verse=?
              AND e.target_work='scripture' AND e.confidence='explicit'
              AND e.source_note IS NULL AND (p.period=? OR ?='all')
            ORDER BY (e.relation='comments_on') DESC,p.title,p.position,e.id
        """, (osis, chapter, verse, period, period)))
        cited, scripture = [], []
        if note_numbers:
            marks = ",".join("?" for _ in note_numbers)
            source = f"""e.source_work='straubinger-notes' AND e.source_note IN ({marks})
                         AND e.confidence='explicit'"""
            cited = _previews(db.execute(f"""
                SELECT {fields} FROM edges e
                JOIN library.parallel_text p ON p.work=e.target_work AND p.locator=e.target_locator
                WHERE {source} AND (p.period=? OR ?='all')
                ORDER BY e.source_note,e.id
            """, (*note_numbers, period, period)))
            # Each range has several targets. Link once to the first address.
            seen = set()
            for row in db.execute(f"""
                SELECT e.evidence, e.target_locator, v.book, v.chapter, v.verse
                FROM edges e JOIN verse_targets v ON e.id=v.edge_id
                WHERE {source} AND e.target_work='scripture'
                ORDER BY e.id,v.chapter,v.verse
            """, note_numbers):
                if row["target_locator"] in seen:
                    continue
                seen.add(row["target_locator"])
                ref = f"{row['book']}.{row['chapter']}"
                if row["verse"]:
                    ref += f".{row['verse']}"
                if parse_address(ref):
                    scripture.append((row["target_locator"], ref))
        parallels = []
        if db.execute("SELECT 1 FROM sqlite_master WHERE name='bible_map'").fetchone():
            c28 = db.execute("SELECT locator FROM bible_map WHERE book=? AND chapter=? AND verse=?",
                             (osis, chapter, verse)).fetchone()
            if c28:
                parallels.append(("Straubinger", section_url("bible-straubinger", c28[0])))
            ref, ch = f"{osis} {chapter}:{verse}", f"{osis} {chapter}"
            torres = db.execute("""SELECT locator FROM library.sections WHERE work='bible-torres'
                                AND locator IN (?,?) ORDER BY locator=? DESC LIMIT 1""",(ref,ch,ref)).fetchone()
            if torres:
                parallels.append(("Torres Amat", section_url("bible-torres",torres[0])))
        return {"inbound": inbound, "cited": cited, "scripture": scripture, "parallels": parallels}
