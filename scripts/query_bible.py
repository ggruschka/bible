#!/usr/bin/env python3
"""
Query utilities for the Sagrada Biblia database.

Provides functions for common queries: verse lookup, chapter reading,
full-text search, footnote retrieval, and cross-reference lookup.
"""

import sqlite3
import os
from pathlib import Path

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'bible.db')
C28_NAME = 'Straubinger (Corrección 28)'

_default_bid = None


def get_conn():
    """Readers and semantic queries must never create or modify the source."""
    return sqlite3.connect(Path(DB_PATH).resolve().as_uri() + '?mode=ro', uri=True)


def available_bibles():
    """Return populated editions in preference order, with C28 first when installed."""
    conn = get_conn()
    try:
        return dict(conn.execute("""
            SELECT b.id, b.name
            FROM bible b JOIN verse v ON v.bible_id = b.id
            GROUP BY b.id
            ORDER BY b.name = ? DESC, COUNT(*) DESC, b.id
        """, (C28_NAME,)))
    finally:
        conn.close()


def default_bible_id():
    """Prefer Corrección 28, falling back to the edition with the most verses."""
    global _default_bid
    if _default_bid is None:
        _default_bid = next(iter(available_bibles()), None)
        if _default_bid is None:
            conn = get_conn()
            try:
                row = conn.execute("SELECT id FROM bible ORDER BY id LIMIT 1").fetchone()
                _default_bid = row[0] if row else 1
            finally:
                conn.close()
    return _default_bid


def resolve_book(conn, book):
    """Resolve a book identifier to its id and name.

    Accepts any of: slug ('juan'), OSIS id ('John'), Spanish abbreviation ('Jn'),
    English abbreviation ('John'), Spanish name ('Génesis'), or numeric id (1).

    Returns (book_id, name_es) or (None, None) if not found.
    """
    if isinstance(book, int):
        row = conn.execute(
            "SELECT id, name_es FROM book WHERE id = ?", (book,)).fetchone()
        return (row[0], row[1]) if row else (None, None)

    # Try exact match on slug, osis_id, abbreviations, then name
    row = conn.execute('''
        SELECT id, name_es FROM book
        WHERE slug = ? OR osis_id = ? OR abbrev_es = ? OR abbrev_en = ? OR name_es = ?
        LIMIT 1
    ''', (book, book, book, book, book)).fetchone()
    if row:
        return row[0], row[1]

    # Case-insensitive fallback
    b = book.lower()
    row = conn.execute('''
        SELECT id, name_es FROM book
        WHERE LOWER(slug) = ? OR LOWER(osis_id) = ? OR LOWER(abbrev_es) = ?
              OR LOWER(abbrev_en) = ? OR LOWER(name_es) = ?
        LIMIT 1
    ''', (b, b, b, b, b)).fetchone()
    return (row[0], row[1]) if row else (None, None)


def _read_verses(book, chapter, bible_id, verse=None):
    """Use the printed order and ranges when the database has edition metadata."""
    if bible_id is None:
        bible_id = default_bible_id()
    conn = get_conn()
    try:
        book_id, book_name = resolve_book(conn, book)
        if book_id is None:
            return []
        conn.row_factory = sqlite3.Row
        has_source = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='verse_source'"
        ).fetchone()
        fields = join = condition = ""
        order = "v.verse_number"
        if has_source:
            fields = ", s.sequence, s.page_start, s.page_end, s.printed_label, s.verse_end, s.editorial"
            join = "LEFT JOIN verse_source s ON s.verse_id=v.id"
            order = "COALESCE(s.sequence, v.verse_number), v.verse_number"
        if verse is not None:
            condition = "AND v.verse_number=:verse"
            if has_source:
                # Sirach 29:16–18 is one phrase. Its three addresses share one row.
                condition = "AND (v.verse_number=:verse OR :verse BETWEEN v.verse_number AND s.verse_end)"
        rows = conn.execute(f"""
            SELECT v.verse_number AS verse, v.text_clean AS text, :name AS book {fields}
            FROM verse v
            {join}
            WHERE v.book_id=:book AND v.chapter_number=:chapter AND v.bible_id=:edition
                  {condition}
            ORDER BY {order}
        """, dict(name=book_name, book=book_id, chapter=chapter, edition=bible_id, verse=verse))
        return [dict(row) for row in rows]
    finally:
        conn.close()


def get_verse(book, chapter, verse, bible_id=None):
    """Look up a verse. A combined passage returns its first number and verse_end."""
    rows = _read_verses(book, chapter, bible_id, verse)
    if not rows:
        return None
    return dict(rows[0], chapter=chapter)


def get_chapter(book, chapter, bible_id=None):
    """Get all verses in reading order, with combined passages included once."""
    return _read_verses(book, chapter, bible_id)


def get_chapter_introduction(book, chapter, bible_id=None):
    """Return the edition's unnumbered chapter preface, if available."""
    if bible_id is None:
        bible_id = default_bible_id()
    conn = get_conn()
    try:
        book_id, _ = resolve_book(conn, book)
        if book_id is None or not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='chapter_introduction'"
        ).fetchone():
            return None
        conn.row_factory = sqlite3.Row
        row = conn.execute("""
            SELECT i.heading, i.title, i.text, i.page
            FROM chapter_introduction i JOIN chapter c ON c.id=i.chapter_id
            WHERE i.bible_id=? AND c.book_id=? AND c.number=?
        """, (bible_id, book_id, chapter)).fetchone()
        return dict(row) if row else None
    finally:
        conn.close()


def search_text(query, bible_id=None, limit=20):
    """Full-text search across all verses."""
    if bible_id is None:
        bible_id = default_bible_id()
    conn = get_conn()
    try:
        rows = conn.execute('''
            SELECT b.abbrev_es, f.chapter_number, f.verse_number,
                   snippet(verse_fts, 0, '>>>', '<<<', '...', 30)
            FROM verse_fts f
            JOIN book b ON f.book_id = b.id
            WHERE text_clean MATCH ? AND f.bible_id = ?
            LIMIT ?
        ''', (query, bible_id, limit)).fetchall()
        return [{'ref': f'{r[0]} {r[1]}:{r[2]}', 'snippet': r[3]} for r in rows]
    finally:
        conn.close()


def get_chapter_footnotes(book, chapter, bible_id=None):
    """Fetch notes once in reading order. Include book notes with chapter one."""
    if bible_id is None:
        bible_id = default_bible_id()
    conn = get_conn()
    try:
        book_id, _ = resolve_book(conn, book)
        if book_id is None:
            return []
        conn.row_factory = sqlite3.Row
        # Older databases remain readable before the optional C28 import.
        modern = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='footnote_placement'"
        ).fetchone()
        if modern:
            fields = """f.source_number, f.source_ref, f.page_start, f.page_end,
                        p.verse_number AS placement, p.reason"""
            join = "LEFT JOIN footnote_placement p ON p.footnote_id=f.id AND p.bible_id=:edition"
        else:
            fields = """NULL AS source_number, NULL AS source_ref, NULL AS page_start,
                        NULL AS page_end, NULL AS placement, NULL AS reason"""
            join = ""
        rows = conn.execute(f"""
            SELECT f.id, f.text, f.verse_start, f.verse_end, s.name AS source, {fields}
            FROM footnote f JOIN commentary_source s ON s.id=f.source_id
            {join}
            WHERE f.book_id=:book AND
                  (f.chapter_number=:chapter OR (f.chapter_number IS NULL AND :chapter=1))
            ORDER BY f.verse_start, f.source_id, source_number, f.id
        """, dict(edition=bible_id, book=book_id, chapter=chapter))
        return [dict(row) for row in rows]
    finally:
        conn.close()


def footnote_verses(note):
    """All addresses for lookup and badges, including edition-specific placements."""
    start = note['verse_start']
    if start is not None:
        yield from range(start, (note['verse_end'] or start) + 1)
        if note['placement'] is not None:
            yield note['placement']


def get_footnotes(book, chapter, verse, bible_id=None):
    """Look up a verse by its shared address or its location in the displayed edition."""
    return [note for note in get_chapter_footnotes(book, chapter, bible_id)
            if verse in footnote_verses(note)]


def get_cross_refs(book, chapter, verse, limit=20):
    """Get cross-references for a specific verse, ordered by relevance."""
    conn = get_conn()
    try:
        book_id, _ = resolve_book(conn, book)
        if book_id is None:
            return []
        rows = conn.execute('''
            SELECT b.abbrev_es, cr.target_chapter, cr.target_verse, cr.votes
            FROM cross_reference cr
            JOIN book b ON cr.target_book_id = b.id
            WHERE cr.source_book_id = ? AND cr.source_chapter = ? AND cr.source_verse = ?
            ORDER BY cr.votes DESC
            LIMIT ?
        ''', (book_id, chapter, verse, limit)).fetchall()
        return [{'ref': f'{r[0]} {r[1]}:{r[2]}', 'votes': r[3]} for r in rows]
    finally:
        conn.close()


def get_section_headings(book, chapter):
    """Get section headings for a chapter."""
    conn = get_conn()
    try:
        book_id, _ = resolve_book(conn, book)
        if book_id is None:
            return []
        rows = conn.execute('''
            SELECT sh.before_verse, sh.heading_text, sh.heading_style
            FROM section_heading sh
            WHERE sh.book_id = ? AND sh.chapter_number = ?
            ORDER BY sh.before_verse
        ''', (book_id, chapter)).fetchall()
        return [{'before_verse': r[0], 'text': r[1], 'style': r[2]} for r in rows]
    finally:
        conn.close()


# ─── CLI Demo ───

if __name__ == '__main__':
    print("=== Sagrada Biblia Database Query Demo ===\n")

    # Verse lookup — different identifier formats
    v = get_verse('Gen', 1, 1)               # OSIS id
    print(f"Gen 1:1 (OSIS 'Gen'): {v['text']}\n")

    v = get_verse('Jn', 3, 16)               # Spanish abbreviation
    print(f"Juan 3:16 (abbrev 'Jn'): {v['text']}\n")

    v = get_verse('Ps', 22, 1)               # OSIS 'Ps'
    print(f"Salmo 22:1 (OSIS 'Ps'): {v['text']}\n")

    v = get_verse(73, 1, 1)                  # numeric id
    print(f"Book 73, 1:1 (id=73): {v['text']}\n")

    # Chapter reading
    ch = get_chapter('Ps', 22)
    print(f"Salmo 22 (= Hebrew Psalm 23) — {len(ch)} verses:")
    for verse in ch:
        print(f"  {verse['verse']}. {verse['text']}")
    print()

    # Full-text search
    results = search_text('bienaventurado', limit=5)
    print(f"Search 'bienaventurado' — {len(results)} results:")
    for r in results:
        print(f"  {r['ref']}: {r['snippet']}")
    print()

    # Footnotes
    fns = get_footnotes('Gen', 1, 1)
    print(f"Footnotes for Gen 1:1 — {len(fns)} notes:")
    for fn in fns:
        print(f"  [{fn['id']}] {fn['text'][:150]}...")
    print()

    # Cross-references
    refs = get_cross_refs('John', 3, 16, limit=5)
    print(f"Cross-refs for John 3:16 — top 5:")
    for r in refs:
        print(f"  → {r['ref']} (votes: {r['votes']})")
    print()

    # Section headings
    headings = get_section_headings('Matt', 5)
    print(f"Section headings for Matt 5:")
    for h in headings:
        print(f"  Before v.{h['before_verse']}: {h['text']} [{h['style']}]")
