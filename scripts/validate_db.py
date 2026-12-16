#!/usr/bin/env python3
"""
Step 5: Validate the Sagrada Biblia database.

Runs comprehensive checks on data integrity, verse counts, footnote linkage,
cross-reference integrity, and FTS synchronization.
"""

import sqlite3
import os
from pathlib import Path

DB_PATH = os.path.join(os.path.dirname(__file__), '..', 'bible.db')


def validate_fts(conn, editions, check):
    """Compare the indexed text and reference of every verse to its edition."""
    indexed = {bid: (total, unique, stale) for bid, total, unique, stale in conn.execute("""
        SELECT f.bible_id, COUNT(*), COUNT(DISTINCT f.verse_id),
               SUM(v.id IS NULL OR v.bible_id IS NOT f.bible_id
                   OR v.book_id IS NOT f.book_id OR v.chapter_number IS NOT f.chapter_number
                   OR v.verse_number IS NOT f.verse_number OR v.text_clean IS NOT f.text_clean)
        FROM verse_fts f LEFT JOIN verse v ON v.id=f.verse_id
        GROUP BY f.bible_id
    """)}
    for bid, name, language, count in editions:
        total, unique, stale = indexed.pop(bid, (0, 0, 0))
        check(f"{name}: FTS5 matches verses", total == unique == count and stale == 0,
              f"rows={total}, distinct={unique}, verses={count}, stale={stale}")
        if language == 'es' and count >= 30000:
            results = conn.execute("""
                SELECT COUNT(*) FROM verse_fts WHERE text_clean MATCH 'pastor' AND bible_id=?
            """, (bid,)).fetchone()[0]
            check(f"{name}: FTS5 search works", results > 0, f"'pastor' → {results} results")
    check("No FTS5 rows for unknown or empty Bibles", not indexed, f"extra={sum(r[0] for r in indexed.values())}")


def validate_sqlite_embeddings(conn, editions, check, warn):
    """Check optional SQLite embeddings without loading any model."""
    try:
        import sqlite_vec
        conn.enable_load_extension(True)
        try:
            sqlite_vec.load(conn)
        finally:
            conn.enable_load_extension(False)
    except (ImportError, OSError, AttributeError, sqlite3.Error) as exc:
        warn("sqlite-vec extension not available — skipping embedding checks", str(exc))
        return

    tables = {name for name, in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    # Verse IDs are global. A left join also detects vectors for deleted verses.
    counts = {}
    for suffix in ('', '_noctx'):
        for base in ('verse_vec', 'verse_sparse', 'verse_colbert'):
            table = base + suffix
            counts[table] = {}
            if table not in tables:
                continue
            counts[table] = dict(conn.execute(f"""
                SELECT v.bible_id, COUNT(*) FROM {table} d
                LEFT JOIN verse v ON v.id=d.verse_id GROUP BY v.bible_id
            """))
            orphans = counts[table].pop(None, 0)
            check(f"{table} has no orphan rows", orphans == 0, f"got {orphans}")

    # Chapters are shared between editions. A legacy index belongs to the
    # unique edition with context-aware verse vectors, regardless of its size.
    chapters = {}
    if 'chapter_vec_by_bible' in tables:
        for bid, cid in conn.execute("SELECT bible_id, chapter_id FROM chapter_vec_by_bible"):
            chapters.setdefault(bid, []).append(cid)
    elif 'chapter_vec' in tables:
        legacy = [cid for cid, in conn.execute("SELECT chapter_id FROM chapter_vec")]
        if legacy:
            owners = list(counts['verse_vec'])
            check("Legacy chapter vectors have one identifiable Bible", len(owners) == 1)
            if len(owners) == 1:
                chapters[owners[0]] = legacy

    for bid, name, _, count in editions:
        indexed = chapters.pop(bid, [])
        for suffix, label in (('', 'context-aware'), ('_noctx', 'context-free')):
            sizes = {base: counts[base + suffix].get(bid, 0)
                     for base in ('verse_vec', 'verse_sparse', 'verse_colbert')}
            if not any(sizes.values()) and (suffix or not indexed):
                warn(f"{name}: no {label} SQLite embeddings",
                     f"run embed_verses.py --backend sqlite --bible-id {bid}")
                continue
            check(f"{name}: {label} verse coverage", all(n == count for n in sizes.values()),
                  f"verses={count}, dense={sizes['verse_vec']}, sparse={sizes['verse_sparse']}, "
                  f"ColBERT={sizes['verse_colbert']}")
            if not suffix:
                expected = {cid for cid, in conn.execute(
                    "SELECT DISTINCT chapter_id FROM verse WHERE bible_id=?", (bid,)
                )}
                check(f"{name}: chapter vector coverage",
                      len(indexed) == len(expected) and set(indexed) == expected,
                      f"rows={len(indexed)}, distinct={len(set(indexed))}, chapters={len(expected)}")
    check("No chapter vectors for unknown or empty Bibles", not chapters)


def validate():
    """Run all validation checks."""
    conn = sqlite3.connect(Path(DB_PATH).resolve().as_uri() + '?mode=ro', uri=True)
    passed = 0
    failed = 0
    warnings = 0

    def check(name, condition, detail=""):
        nonlocal passed, failed
        status = "PASS" if condition else "FAIL"
        if condition:
            passed += 1
        else:
            failed += 1
        suffix = f" — {detail}" if detail else ""
        print(f"  [{status}] {name}{suffix}")

    def warn(name, detail=""):
        nonlocal warnings
        warnings += 1
        suffix = f" — {detail}" if detail else ""
        print(f"  [WARN] {name}{suffix}")

    editions = conn.execute("""
        SELECT b.id, b.name, b.language, COUNT(*) FROM bible b JOIN verse v ON v.bible_id=b.id
        GROUP BY b.id ORDER BY COUNT(*) DESC, b.id
    """).fetchall()
    bid = editions[0][0] if editions else None

    # ─── Structure Checks ───
    print("\n=== Structure ===")

    books = conn.execute("SELECT COUNT(*) FROM book").fetchone()[0]
    check("78 books", books == 78, f"got {books}")

    testaments = conn.execute("SELECT COUNT(*) FROM testament").fetchone()[0]
    check("2 testaments", testaments == 2)

    bibles = conn.execute("SELECT COUNT(*) FROM bible").fetchone()[0]
    check("At least 1 Bible", bibles >= 1, f"got {bibles}")

    chapters = conn.execute("SELECT COUNT(*) FROM chapter").fetchone()[0]
    check("Chapters created", chapters > 1300, f"got {chapters}")

    # ─── Verse Checks ───
    print("\n=== Verses ===")

    if bid is None:
        warn("No Bible with verses imported yet")
    else:
        total_verses = conn.execute(
            "SELECT COUNT(*) FROM verse WHERE bible_id=?", (bid,)).fetchone()[0]
        check("Verse count >= 30000", total_verses >= 30000, f"got {total_verses}")

        # Check canonical books have verses (exclude appendiceal books which may be empty)
        empty_canonical = conn.execute('''
            SELECT b.name_es FROM book b
            LEFT JOIN verse v ON v.book_id = b.id AND v.bible_id = ?
            WHERE b.category != 'appendix'
            GROUP BY b.id HAVING COUNT(v.id) = 0
        ''', (bid,)).fetchall()
        if empty_canonical:
            warn(f"{len(empty_canonical)} canonical books with 0 verses",
                 f"e.g. {empty_canonical[0][0]}")
        else:
            check("All canonical books have verses", True)

        # Spot check specific verses
        gen11 = conn.execute('''
            SELECT text_clean FROM verse v JOIN book b ON v.book_id=b.id
            WHERE b.slug='genesis' AND v.chapter_number=1 AND v.verse_number=1 AND v.bible_id=?
        ''', (bid,)).fetchone()
        check("Gen 1:1 exists", gen11 is not None)
        if gen11:
            check("Gen 1:1 has text", len(gen11[0]) > 10, f"got: {gen11[0][:80]}")

    # ─── Footnote Checks ───
    print("\n=== Footnotes ===")

    fn_count = conn.execute("SELECT COUNT(*) FROM footnote").fetchone()[0]
    if fn_count == 0:
        warn("No footnotes imported yet")
    else:
        check("Footnotes present", fn_count > 0, f"got {fn_count}")

        orphan_fn = conn.execute('''
            SELECT COUNT(*) FROM footnote f
            LEFT JOIN book b ON f.book_id = b.id
            WHERE b.id IS NULL
        ''').fetchone()[0]
        check("All footnotes reference valid books", orphan_fn == 0, f"got {orphan_fn} orphans")

        empty_fn = conn.execute(
            "SELECT COUNT(*) FROM footnote WHERE text IS NULL OR text = ''").fetchone()[0]
        check("No empty footnotes", empty_fn == 0, f"got {empty_fn}")

        c28 = conn.execute(
            "SELECT id FROM commentary_source WHERE name='Straubinger · Corrección 28'"
        ).fetchone()
        if c28:
            stats = conn.execute("""
                SELECT COUNT(*), COUNT(DISTINCT book_id), COUNT(*) - COUNT(verse_start),
                       COUNT(verse_end), SUM(page_end > page_start)
                FROM footnote WHERE source_id=?
            """, c28).fetchone()
            check("C28 notes, books, introductions, ranges, page breaks",
                  stats == (13083, 73, 2, 873, 815), f"got {stats}")
            missing = conn.execute("""
                SELECT COUNT(*) FROM footnote f
                LEFT JOIN bible b ON b.name='Straubinger (SWORD)'
                LEFT JOIN footnote_placement p ON p.footnote_id=f.id AND p.bible_id=b.id
                WHERE f.source_id=? AND f.verse_start IS NOT NULL AND
                  (SELECT COUNT(*) FROM verse v WHERE v.bible_id=b.id AND v.book_id=f.book_id
                   AND v.chapter_number=f.chapter_number
                   AND (v.verse_number BETWEEN f.verse_start AND COALESCE(f.verse_end,f.verse_start)
                        OR v.verse_number=p.verse_number))
                  != 1 + COALESCE(f.verse_end-f.verse_start,0) + COALESCE(p.reason='split',0)
            """, c28).fetchone()[0]
            check("C28 verse notes reachable in SpaPlatense", missing == 0, f"got {missing} failures")

            edition = conn.execute("SELECT id FROM bible WHERE name='Straubinger (Corrección 28)'").fetchone()
            if edition:
                stats = conn.execute("""
                    SELECT COUNT(*), COUNT(DISTINCT v.book_id), COUNT(DISTINCT v.chapter_id),
                           COUNT(DISTINCT s.sequence), SUM(s.page_end > s.page_start)
                    FROM verse v JOIN verse_source s ON s.verse_id=v.id WHERE v.bible_id=?
                """, edition).fetchone()
                check("C28 passages, books, chapters, positions, page breaks",
                      stats == (35816, 73, 1334, 35816, 2927), f"got {stats}")
                prefaces = []
                if conn.execute("SELECT 1 FROM sqlite_master WHERE name='chapter_introduction'").fetchone():
                    prefaces = conn.execute("""
                        SELECT b.osis_id,c.number,i.heading,i.title,i.page,i.text,
                               (SELECT COUNT(*) FROM verse v WHERE v.bible_id=i.bible_id
                                AND instr(v.text_clean,i.text)>0)
                        FROM chapter_introduction i JOIN chapter c ON c.id=i.chapter_id
                        JOIN book b ON b.id=c.book_id WHERE i.bible_id=?
                    """, edition).fetchall()
                check("C28 Letter of Jeremiah introduction separate from verse text",
                      len(prefaces) == 1
                      and prefaces[0][:5] == ("Bar", 6, "Apéndice", "Carta de jeremías a los desterrados", 2949)
                      and prefaces[0][5].startswith("Copia de la carta que envió Jeremías")
                      and prefaces[0][6] == 0)
                # Verify every number, including the interior of a multi-verse note.
                addresses = set()
                for book, ch, start, end in conn.execute("""
                    SELECT v.book_id,v.chapter_number,v.verse_number,s.verse_end
                    FROM verse v JOIN verse_source s ON s.verse_id=v.id WHERE v.bible_id=?
                """, edition):
                    addresses.update((book, ch, v) for v in range(start, (end or start) + 1))
                missing = []
                for book, ch, start, end, extra in conn.execute("""
                    SELECT f.book_id,f.chapter_number,f.verse_start,f.verse_end,p.verse_number
                    FROM footnote f
                    LEFT JOIN footnote_placement p ON p.footnote_id=f.id AND p.bible_id=:edition
                    WHERE f.source_id=:source AND f.verse_start IS NOT NULL
                """, dict(edition=edition[0], source=c28[0])):
                    for v in range(start, (end or start) + 1):
                        if (book, ch, extra or v) not in addresses:
                            missing.append((book, ch, v))
                check("C28 verse notes reachable in Corrección 28", not missing,
                      f"got {len(missing)} failures")

    # ─── Cross-Reference Checks ───
    print("\n=== Cross-References ===")

    xref_count = conn.execute("SELECT COUNT(*) FROM cross_reference").fetchone()[0]
    check("Cross-refs >= 300000", xref_count >= 300000, f"got {xref_count}")

    # Gen 1:1 has cross-refs
    gen_id = conn.execute("SELECT id FROM book WHERE slug='genesis'").fetchone()[0]
    gen11_refs = conn.execute('''
        SELECT COUNT(*) FROM cross_reference
        WHERE source_book_id=? AND source_chapter=1 AND source_verse=1
    ''', (gen_id,)).fetchone()[0]
    check("Gen 1:1 has cross-refs", gen11_refs > 0, f"got {gen11_refs}")

    # Check Gen 1:1 → John 1:1 exists
    john_id = conn.execute("SELECT id FROM book WHERE slug='juan'").fetchone()[0]
    gen_john = conn.execute('''
        SELECT COUNT(*) FROM cross_reference
        WHERE source_book_id=? AND source_chapter=1 AND source_verse=1
              AND target_book_id=? AND target_chapter=1 AND target_verse=1
    ''', (gen_id, john_id)).fetchone()[0]
    check("Gen 1:1 → John 1:1 cross-ref exists", gen_john > 0)

    # Psalm numbering check: Hebrew Ps 23:1 cross-refs should be under LXX Ps 22
    salmo_id = conn.execute("SELECT id FROM book WHERE slug='salmo'").fetchone()[0]
    ps22_refs = conn.execute('''
        SELECT COUNT(*) FROM cross_reference
        WHERE source_book_id=? AND source_chapter=22
    ''', (salmo_id,)).fetchone()[0]
    check("LXX Psalm 22 has cross-refs (Hebrew 23)", ps22_refs > 0, f"got {ps22_refs}")

    # ─── FTS5 Checks ───
    print("\n=== FTS5 Search ===")

    validate_fts(conn, editions, check)

    # ─── Embeddings (optional) ───
    print("\n=== Embeddings ===")
    validate_sqlite_embeddings(conn, editions, check, warn)

    # ─── Qdrant Embeddings (optional) ───
    print("\n=== Qdrant Embeddings ===")

    qdrant_ok = False
    try:
        from qdrant_client import QdrantClient
        qdrant_url = os.environ.get('QDRANT_URL', 'http://localhost:6333')
        qclient = QdrantClient(url=qdrant_url)
        qclient.get_collections()
        qdrant_ok = True
    except Exception:
        pass

    if not qdrant_ok:
        warn("Qdrant server not available — skipping Qdrant checks")
    else:
        for col_name, label in [('verses_ctx', 'context-aware'),
                                ('verses_noctx', 'context-free'),
                                ('chapters', 'chapters')]:
            try:
                info = qclient.get_collection(col_name)
                q_count = info.points_count
            except Exception:
                q_count = 0

            if q_count == 0:
                warn(f"Qdrant {col_name}: no points (run embed_verses.py --backend qdrant)")
            else:
                if col_name == 'chapters':
                    chapter_count = conn.execute("SELECT COUNT(*) FROM chapter").fetchone()[0]
                    check(f"Qdrant {col_name} has entries",
                          q_count > 0, f"got {q_count}/{chapter_count}")
                elif bid is not None:
                    verse_count = conn.execute(
                        "SELECT COUNT(*) FROM verse WHERE bible_id=?", (bid,)
                    ).fetchone()[0]
                    check(f"Qdrant {col_name} matches verse count",
                          q_count == verse_count,
                          f"qdrant={q_count}, verses={verse_count}")
                else:
                    print(f"    Qdrant {col_name}: {q_count} points")

    # ─── Bible Info ───
    print("\n=== Bibles ===")

    bibles_info = conn.execute("SELECT name, language, method FROM bible").fetchall()
    check("Bible table populated", len(bibles_info) >= 1, f"got {len(bibles_info)}")
    for b in bibles_info:
        print(f"    Bible: {b[0]} (lang={b[1]}, method={b[2]})")

    # ─── Import Log ───
    print("\n=== Import Log ===")

    logs = conn.execute(
        "SELECT step, status, records, message FROM import_log ORDER BY id"
    ).fetchall()
    for log in logs:
        print(f"    {log[0]}: {log[1]} ({log[2]} records) — {log[3]}")

    # ─── Summary ───
    print(f"\n{'='*60}")
    print(f"Validation complete: {passed} passed, {failed} failed, {warnings} warnings")
    print(f"{'='*60}")

    conn.close()
    return failed == 0


if __name__ == '__main__':
    success = validate()
    exit(0 if success else 1)
