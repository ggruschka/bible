# Multi-Bible Database

A SQLite database designed to hold **multiple Bibles** with shared cross-references, footnotes, and full-text search. The schema supports any number of Bibles across different canons (Catholic, Protestant, Orthodox) and languages.

## Optional parallel library

The verse explorer can read an independent Bibliotheca index. When the sibling folder `../bibliotheca/data` contains both `bibliotheca.sqlite` and `graph.sqlite`, it shows Vulgate parallels, references from Straubinger's notes, and sections citing or commenting on the current verse. Set `BIBLIOTHECA_DATA` to use another directory. Both databases open read-only. Bible also runs on its own.

The first filter shows works from before Vatican II. A cited verse can belong to a larger range. References to an entire chapter are kept separate from verse matches. The index matches addresses in the Corrección 28 numbering scheme. Differences between editions still need textual review.

With the optional library installed, **Start Study.cmd** opens the merged [Biblia view](http://127.0.0.1:8765/#biblia/1Cor.15.51) in Bibliotheca. It reads these scripts, the two editions, notes and semantic indexes directly. The original Streamlit app remains available with **Start Bible.cmd**, or run `python study.py --legacy` from Bibliotheca for both ports. The original URL [1 Corinthians 15:51](http://127.0.0.1:8501/?ref=1Cor.15.51) opens the standalone explorer. Use [the chapter](http://127.0.0.1:8501/?ref=1Cor.15) for context.

## Current Data

| Content | Count |
|---------|-------|
| Bibles | Straubinger (Corrección 28) and Straubinger (SWORD) |
| Books | 73 per edition, with metadata for 5 additional books |
| Chapters | 1,334 populated per edition |
| Corrección 28 | 35,816 passages |
| SWORD | 35,791 verse rows |
| Cross-references | 344,795 |
| Straubinger, Corrección 28 | 13,081 verse notes and 2 introduction notes |

For a **fresh** local database, place your SWORD module at `data/sword/SpaPlatense.zip` and run the following commands from the repository root. `create_db.py` replaces an existing database. To add notes to an existing database, skip to [Straubinger footnotes](#straubinger-footnotes).

```bash
python -m pip install pysword==0.2.8
python scripts/create_db.py          # Schema + seed data
python scripts/import_sword.py       # Import verses (requires pysword)
python scripts/import_crossrefs.py   # Import cross-references
python scripts/embed_verses.py --backend sqlite --bible-id 1  # Optional SWORD embeddings
```

## Straubinger footnotes

Open **Leer → Notas del capítulo** or select a verse and press **Explorar versiculo**. The verse explorer shows **Notas al pie** above similar passages. **Configuracion → Anotaciones** adds counts in the chapter text. The Psalms and Sirach each have an introduction note above chapter 1.

The notes come directly from the January 2024 Corrección 28 PDF. To add them to a database that already contains the SWORD verses, point the importer at your local copy of that 4,381-page PDF.

```bash
python -m pip install PyMuPDF==1.28.2
python scripts/import_straubinger_notes.py --pdf "Biblia Straubinger version 28.pdf"
python scripts/import_straubinger_notes.py --pdf "Biblia Straubinger version 28.pdf" --apply
python scripts/validate_db.py
```

The first import command checks the PDF, extracted text and links without writing. With `--apply`, the importer saves a verified SQLite backup under `_backup/` next to the database, then migrates and imports in one transaction. Repeating the command checks every stored row and refuses to overwrite a changed source. Use `--db PATH` for another database. No embedding rebuild is needed.

The [review log](db/straubinger_c28_review.csv) records the 209 cases flagged during comparison with SpaPlatense. The importer keeps note labels and page spans, normalizes whitespace and omits the empty marker on page 1120. Two notes can share one verse, as in Ezekiel 8:3. A label ending in `s.` covers the next verse as well. Open-ended `ss.` labels stay at the start unless the printed passage identifies a definite span, as in Sirach 29:16–18.

Each note retains its source address. The reader uses continuous verse numbering for Psalms 9 and 113. The `footnote_placement` table adds edition-specific links for six combined verses, the bracketed omission at Acts 8:37 and the split text at Revelation 3:14–15. These links preserve direct access by the original verse number.

Run the migration and lookup tests with `python -m unittest discover -s tests`. They use temporary databases.

## Corrección 28 text

The reader opens Corrección 28 by default. Switch **Edición** in the sidebar to read the original SWORD edition. The selection applies to reading, navigation, footnotes, keyword searches and both SQLite semantic search modes. Try Genesis 50:26 or Revelation 3:14 to see how the verse boundaries differ.

After importing the notes, use the same PDF to install the text. The importer checks the file hash, the complete extraction, verse coverage and note links. The first command is read-only. The second saves a full backup under `_backup/` and adds a new edition in one transaction. Repeating the import verifies the existing edition without replacing it. The PDF and database stay local.

```bash
python scripts/import_straubinger_text.py --pdf "Biblia Straubinger version 28.pdf"
python scripts/import_straubinger_text.py --pdf "Biblia Straubinger version 28.pdf" --apply
# For semantic search, use the bible_id printed by the importer (2 on a fresh two-edition build).
python scripts/embed_verses.py --backend sqlite --bible-id 2 --device cuda
python scripts/validate_db.py
```

The importer reads the PDF text layer directly. It removes navigation links, footnote callouts and section headings from the verse text and preserves apparent typos in print. The first audit corrected 14 hyphenated names split across lines, five spaces lost at font changes, two spaces before raised punctuation and two misread dashes in 1 Kings 8:42 and 2 Kings 10:14.

The second review joined 12 opening dashes to the next word across line or page breaks. It preserved the original dash lengths and restored the printed minus signs (U+2212) in Isaiah 22:25 and Ezekiel 20:16.

Amos 5:14 uses an approved editorial reading. Page 3294 prints `[vida;` at the end of the second poetic line after `ejércitos`. The reader moves the word and semicolon together to `para que tengáis vida; y así Yahvé` and omits the bracket. The source page remains attached to the verse.

The same commands upgrade all three earlier Corrección 28 imports. The dry run verifies the text, metadata, chapter introduction and note links. With `--apply`, the importer verifies a backup and updates the changed verses in place. The original import needs 39 changes including the Baruch split, the first audited import needs 15, and the second needs only Amos 5:14. If SQLite embeddings are present, the update requires the embedding dependencies and BGE-M3 model. It refreshes both search modes and chapter vectors for the affected chapters within the same transaction. An unexpected edit or failed refresh aborts the upgrade. A repeat run verifies the corrected edition without another write.

SWORD serves as a reference during editorial review. The [boundary file](db/straubinger_c28_verses.csv) records 26 corrected labels and 48 inferred boundaries. Page numbers start at 1. Span indexes and character offsets start at 0 and use the nonblank spans returned by `pdf_pages`.

- `verse_source` records PDF pages, print order, original labels and editorial markers. A missing label indicates an inferred boundary.
- `chapter_introduction` stores the Letter of Jeremiah preface from page 2949 before Baruch 6:1 in Corrección 28. Use `get_chapter_introduction("Bar", 6)` to read it separately. The paragraph is excluded from verse searches.
- Sirach 29:16–18 shares one searchable row. All three numbers resolve to it. John 18:24 appears after verse 13 as printed.
- Mark 9:44, Mark 9:46 and Acts 8:37 have only bracketed numbers. The reader shows the markers without indexing fictitious verse text. Notes for Mark 9:44 and Acts 8:37 also appear at the following verse.
- Psalms 9 and 113 use continuous numbering in the app. For the second part add 21 or 8, respectively, to the PDF verse number.

### Reproduce the verse audit

After both editions are installed, run the independent read-only check with Python 3.10+ and Poppler (`pdftohtml` and `pdftoppm`). Use `--poppler PATH` if the executables are outside your search path.

```bash
python scripts/verse_audit/audit.py --pdf "Biblia Straubinger version 28.pdf" --out audit-output/current
```

Open `audit-output/current/index.html` to see the readings and rendered PDF excerpts. Add `--before` and use a different output directory to reconstruct the first audit. Generated reports include both editions, excerpts and local file paths. The `audit-output/` directory is ignored by Git.

## Schema

The [schema](db/schema.sql) defines 26 ordinary tables and one FTS5 table, plus optional embedding storage.

```
testament ─1:N─ book ─1:N─ chapter ─1:N─ verse ─N:1─ bible
                 │
                 ├── footnote ─1:N─ footnote_placement
                 ├── cross_reference
                 ├── commentary
                 ├── section_heading
                 ├── parallel_passage
                 └── topic_verse
```

**Embedding storage** (choose one or both backends):

| Backend | Tables / Collections | Notes |
|---------|---------------------|-------|
| **Qdrant** (default) | 3 collections (`verses_ctx`, `verses_noctx`, `chapters`) | Docker server, HNSW indexes, on-disk vectors |
| **sqlite-vec** | `verse_vec`, `chapter_vec_by_bible`, `verse_vec_noctx` and 4 regular tables | In-process, no server needed. The legacy `chapter_vec` table is preserved on upgrade. |

Both backends coexist. Use `--backend sqlite|qdrant` to select.

All annotations (footnotes, cross-references, section headings, commentary) reference verses by address `(book_id, chapter, verse)` — not by Bible-specific verse ID. This means annotations are automatically shared across all Bibles.

See [`db/schema.sql`](db/schema.sql) for the full DDL.

## Query Examples

### Python

```python
from scripts.query_bible import *

# Verse lookup — accepts OSIS, slug, abbreviation, name, or numeric id
get_verse('Gen', 1, 1)           # OSIS id
get_verse('genesis', 1, 1)       # slug
get_verse('Gn', 1, 1)            # Spanish abbreviation
get_verse(1, 1, 1)               # numeric book id
# -> {'text': 'Al principio creó Dios el cielo y la tierra.', ...}

# Full chapter
get_chapter('Ps', 22)  # LXX Psalm 22 = Hebrew Psalm 23
# -> [{'verse': 1, 'text': 'Salmo de David. Yahvé es mi pastor, nada me faltará.'}, ...]

# Full-text search (diacritics-insensitive)
search_text('bienaventurado')
# -> [{'ref': 'Prov 8:34', 'snippet': '>>>Bienaventurado<<< el hombre que me oye...'}, ...]

# Footnotes for a verse (shared across all Bibles)
get_footnotes('Gen', 1, 1)

# Cross-references (sorted by community votes)
get_cross_refs('John', 3, 16, limit=5)
# -> [{'ref': 'Rm 5:8', 'votes': 949}, {'ref': '1 Jn 4:9', 'votes': 674}, ...]
```

### Raw SQL

```sql
-- Get Juan 3:16
SELECT v.text_clean FROM verse v
JOIN book b ON v.book_id = b.id
WHERE b.slug = 'juan' AND v.chapter_number = 3 AND v.verse_number = 16;

-- Full-text search
SELECT b.abbrev_es, f.chapter_number, f.verse_number,
       snippet(verse_fts, 0, '>>>', '<<<', '...', 20)
FROM verse_fts f
JOIN book b ON f.book_id = b.id
WHERE text_clean MATCH 'misericordia';

-- Cross-references for a verse
SELECT tb.abbrev_es, cr.target_chapter, cr.target_verse, cr.votes
FROM cross_reference cr
JOIN book sb ON cr.source_book_id = sb.id
JOIN book tb ON cr.target_book_id = tb.id
WHERE sb.slug = 'genesis' AND cr.source_chapter = 1 AND cr.source_verse = 1
ORDER BY cr.votes DESC LIMIT 10;
```

## Multi-Bible Support

Each Bible is a row in the `bible` table. Verses are scoped by `bible_id`, while annotations are shared by address.

```sql
-- Add a new Bible
INSERT INTO bible (name, full_name, language, canon, method)
VALUES ('KJV', 'King James Version', 'en', 'protestant', 'human');

-- Add verses for it
INSERT INTO verse (bible_id, chapter_id, book_id, chapter_number, verse_number, text_clean)
VALUES (2, 1, 1, 1, 1, 'In the beginning God created the heaven and the earth.');

-- Query all Bibles for a verse
SELECT bi.name, v.text_clean
FROM verse v JOIN bible bi ON v.bible_id = bi.id
WHERE v.book_id = 1 AND v.chapter_number = 1 AND v.verse_number = 1;
```

## Semantic Search

BGE-M3 embeddings enable meaning-based verse search with three retrieval modes combined via hybrid scoring:

| Mode | What it captures | Storage |
|------|-----------------|---------|
| **Dense** (1024-dim) | Overall semantic meaning | ~144 MB |
| **Sparse** (learned token weights) | Keyword importance (neural BM25) | ~7 MB |
| **ColBERT** (per-token embeddings) | Fine-grained token-level matching | ~2.2 GB |

**Dual embedding modes:**
- **Context-aware** (late chunking): entire chapters fed to encoder, verses attend to full chapter context. Better for thematic/chapter-level search.
- **Context-free**: each verse encoded independently. Better for verse-to-verse similarity and cross-reference discovery (wider similarity spread, less same-chapter bias).

### Setup

```bash
pip install -r requirements-embeddings.txt   # FlagEmbedding + sqlite-vec + qdrant-client

# sqlite-vec backend, one command per edition (use your local IDs)
python scripts/embed_verses.py --backend sqlite --bible-id 1
python scripts/embed_verses.py --backend sqlite --bible-id 2

# Qdrant backend (optional, requires Docker)
docker run -d --name qdrant -p 6333:6333 -v $(pwd)/qdrant_data:/qdrant/storage qdrant/qdrant:latest
python scripts/embed_verses.py --backend qdrant --bible-id 2
```

### Usage

```python
from scripts.semantic_search import *

# Find verses similar to a given verse (no model needed — reads from DB)
find_similar('Gen', 1, 1, top_k=10)

# Context-free mode: better for verse-to-verse matching
find_similar('Gen', 1, 1, top_k=10, use_context=False, exclude_same_chapter=True)

# Same with Qdrant backend
find_similar('Gen', 1, 1, top_k=10, backend='qdrant')

# Search by meaning (loads model lazily)
search_meaning('el amor de Dios', top_k=10)

# Chapter-level search
find_similar_chapters('Gen', 1, top_k=5)

# Two-stage: chapters first, then verses within
hierarchical_search('la resurrección de los muertos')

# Discover novel cross-references not in OpenBible.info
discover_crossrefs('John', 3, 16, top_k=50, use_context=False, exclude_same_chapter=True)

# Evaluate against high-vote cross-references
evaluate_quality(sample_size=500)
evaluate_quality(sample_size=500, backend='qdrant')  # compare backends
```

## Psalm Numbering

The database uses **LXX/Vulgate numbering** (standard for Catholic Bibles). The `psalm_number_map` table maps between LXX and Hebrew numbering:

| LXX | Hebrew | Content |
|-----|--------|---------|
| Psalm 22 | Psalm 23 | "The Lord is my shepherd" |
| Psalm 50 | Psalm 51 | Miserere |
| Psalm 9 (a+b) | Psalms 9-10 | Merged in LXX |
| Psalm 113 (a+b) | Psalms 114-115 | Merged in LXX |

Cross-references from Protestant datasets are automatically converted to LXX numbering during import.

## Web UI

A Streamlit app for browsing, searching, and exploring the Bible database interactively.

```bash
pip install -r requirements-app.txt
streamlit run app.py
```

Three tabs:
- **Leer** — Browse chapters with a collapsible book tree. Toggle inline annotation badges.
- **Busqueda** — Keyword search (FTS5) or semantic meaning search (BGE-M3). Results grouped by book.
- **Versiculo** — Explore a specific verse: similar verses (verse-to-verse + contextual), footnotes, cross-references, commentary. Click any result to chain-explore.

The reader and search tabs work without embeddings. Semantic features require `requirements-embeddings.txt` and a running Qdrant (or sqlite-vec fallback).

On Windows, `Start Bible.cmd` runs the local SQLite reader at `http://127.0.0.1:8501`. It uses the repository's `.venv` if present or the Python on your path. It uses cached models under `data/hf` in offline mode.

## Project Structure

```
bible/
├── app.py                        # Streamlit web UI
├── bible.db                      # Built locally (gitignored)
├── db/
│   ├── schema.sql                # Full DDL
│   ├── straubinger_c28_verses.csv  # Reviewed verse boundaries
│   └── straubinger_c28_review.csv  # Reviewed PDF anchors and evidence
├── requirements-app.txt          # Streamlit dependency
├── requirements-embeddings.txt   # Optional deps for semantic search
└── scripts/
    ├── create_db.py              # Schema + seed reference data
    ├── import_sword.py           # Import a SWORD module (requires pysword)
    ├── straubinger_pdf.py        # Extract PDF markers and footnote text
    ├── import_straubinger_notes.py  # Verify and import Corrección 28
    ├── straubinger_text.py       # Extract verse text in print order
    ├── import_straubinger_text.py  # Add or verify Corrección 28 text
    ├── import_crossrefs.py       # Import cross-references from OpenBible.info
    ├── embed_verses.py           # BGE-M3 embeddings (--backend sqlite|qdrant, GPU)
    ├── semantic_search.py        # Hybrid semantic search + cross-ref discovery (dual backend)
    ├── validate_db.py            # Database validation checks
    └── query_bible.py            # Query utilities
```

## Data Sources

| Source | Records | License |
|--------|---------|---------|
| SWORD SpaPlatense module (Straubinger 1948) | 35,791 verses | Public domain |
| Local Straubinger PDF, Corrección 28 (January 2024) | 35,816 passages and 13,083 notes | Local copy, PDF and database excluded from Git |
| [OpenBible.info Cross-References](https://www.openbible.info/labs/cross-references/) | 344,795 cross-refs | CC-BY |

## Requirements

- Python 3.8+ (only needed for scripts)
- SQLite 3.35+ (for FTS5 support)
- Import dependencies are `pysword` for SWORD verses and `PyMuPDF==1.28.2` for the optional Corrección 28 PDF.
- Optional: `pip install -r requirements-embeddings.txt` for semantic search (GPU recommended)
- Optional: Docker for Qdrant backend (`docker run -d --name qdrant -p 6333:6333 qdrant/qdrant:latest`)
- Set `QDRANT_URL` environment variable to override the default Qdrant address (`http://localhost:6333`)
