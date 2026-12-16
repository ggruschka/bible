-- Sagrada Biblia Relational Database Schema
-- Supports multiple Bibles, cross-references, footnotes, and commentary

PRAGMA journal_mode = WAL;
PRAGMA foreign_keys = ON;

-- ─── Core Tables ───

CREATE TABLE IF NOT EXISTS testament (
    id          INTEGER PRIMARY KEY,
    name_es     TEXT NOT NULL UNIQUE,
    name_en     TEXT NOT NULL UNIQUE,
    abbrev      TEXT NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS bible (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE,
    full_name   TEXT,
    language    TEXT NOT NULL,          -- ISO 639-1
    canon       TEXT NOT NULL DEFAULT 'catholic',  -- catholic/protestant/orthodox
    parent_id   INTEGER REFERENCES bible(id),  -- NULL if original; points to parent for revisions or language translations
    method      TEXT NOT NULL DEFAULT 'human',        -- human/ai/hybrid
    year        INTEGER,
    license     TEXT,
    description TEXT
);

CREATE TABLE IF NOT EXISTS book (
    id              INTEGER PRIMARY KEY,  -- canonical order 1–73
    testament_id    INTEGER NOT NULL REFERENCES testament(id),
    name_es         TEXT NOT NULL UNIQUE,
    name_en         TEXT,
    abbrev_es       TEXT,
    abbrev_en       TEXT,
    slug            TEXT NOT NULL UNIQUE,
    osis_id         TEXT NOT NULL UNIQUE,
    total_chapters  INTEGER,
    category        TEXT,  -- pentateuch/history/wisdom/prophecy/gospel/epistle/apocalypse
    alt_name_es     TEXT
);

CREATE TABLE IF NOT EXISTS chapter (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    book_id     INTEGER NOT NULL REFERENCES book(id),
    number      INTEGER NOT NULL,
    UNIQUE(book_id, number)
);

CREATE TABLE IF NOT EXISTS verse (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    bible_id        INTEGER NOT NULL REFERENCES bible(id),
    chapter_id      INTEGER NOT NULL REFERENCES chapter(id),
    book_id         INTEGER NOT NULL REFERENCES book(id),
    chapter_number  INTEGER NOT NULL,
    verse_number    INTEGER NOT NULL,
    text_clean      TEXT,      -- plain text, footnote refs stripped
    UNIQUE(bible_id, book_id, chapter_number, verse_number)
);

CREATE INDEX IF NOT EXISTS idx_verse_book_chapter ON verse(book_id, chapter_number);
CREATE INDEX IF NOT EXISTS idx_verse_bible ON verse(bible_id);

-- Page references and reading order for editions with a print source.
-- A range such as Sir 29:16–18 has just one verse row.
CREATE TABLE IF NOT EXISTS verse_source (
    verse_id        INTEGER PRIMARY KEY REFERENCES verse(id) ON DELETE CASCADE,
    sequence        INTEGER NOT NULL,
    page_start      INTEGER NOT NULL,
    page_end        INTEGER NOT NULL CHECK (page_end >= page_start),
    printed_label   TEXT,    -- NULL for an inferred boundary
    verse_end       INTEGER,
    editorial       TEXT     -- printed omission or direction, excluded from search
);

-- A printed introduction belongs to one edition and precedes its chapter.
-- It is separate from the numbered text and shared commentary.
CREATE TABLE IF NOT EXISTS chapter_introduction (
    bible_id        INTEGER NOT NULL REFERENCES bible(id) ON DELETE CASCADE,
    chapter_id      INTEGER NOT NULL REFERENCES chapter(id) ON DELETE CASCADE,
    heading         TEXT NOT NULL,
    title           TEXT NOT NULL,
    text            TEXT NOT NULL,
    page            INTEGER NOT NULL CHECK (page > 0),
    PRIMARY KEY (bible_id, chapter_id)
);

-- FTS5 virtual table for full-text search
CREATE VIRTUAL TABLE IF NOT EXISTS verse_fts USING fts5(
    text_clean,
    bible_id UNINDEXED,
    book_id UNINDEXED,
    chapter_number UNINDEXED,
    verse_number UNINDEXED,
    verse_id UNINDEXED,
    tokenize = 'unicode61 remove_diacritics 2'
);

-- Triggers to keep FTS in sync
CREATE TRIGGER IF NOT EXISTS verse_ai AFTER INSERT ON verse BEGIN
    INSERT INTO verse_fts(text_clean, bible_id, book_id, chapter_number, verse_number, verse_id)
    VALUES (NEW.text_clean, NEW.bible_id, NEW.book_id, NEW.chapter_number, NEW.verse_number, NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS verse_ad AFTER DELETE ON verse BEGIN
    DELETE FROM verse_fts WHERE verse_id = OLD.id;
END;

CREATE TRIGGER IF NOT EXISTS verse_au AFTER UPDATE ON verse BEGIN
    DELETE FROM verse_fts WHERE verse_id = OLD.id;
    INSERT INTO verse_fts(text_clean, bible_id, book_id, chapter_number, verse_number, verse_id)
    VALUES (NEW.text_clean, NEW.bible_id, NEW.book_id, NEW.chapter_number, NEW.verse_number, NEW.id);
END;

-- ─── Cross-Reference Tables ───

CREATE TABLE IF NOT EXISTS cross_reference (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_book_id  INTEGER NOT NULL REFERENCES book(id),
    source_chapter  INTEGER NOT NULL,
    source_verse    INTEGER NOT NULL,
    target_book_id  INTEGER NOT NULL REFERENCES book(id),
    target_chapter  INTEGER NOT NULL,
    target_verse    INTEGER NOT NULL,
    votes           INTEGER,
    source_dataset  TEXT NOT NULL DEFAULT 'openbible',
    relation_type   TEXT,  -- parallel/quotation/allusion/prophecy_fulfillment
    UNIQUE(source_book_id, source_chapter, source_verse,
           target_book_id, target_chapter, target_verse, source_dataset)
);

CREATE INDEX IF NOT EXISTS idx_xref_source ON cross_reference(source_book_id, source_chapter, source_verse);
CREATE INDEX IF NOT EXISTS idx_xref_target ON cross_reference(target_book_id, target_chapter, target_verse);

CREATE TABLE IF NOT EXISTS osis_book_map (
    osis_id     TEXT PRIMARY KEY,
    book_id     INTEGER REFERENCES book(id)  -- NULL if not in Catholic canon
);

CREATE TABLE IF NOT EXISTS psalm_number_map (
    lxx_number      TEXT PRIMARY KEY,     -- "9a", "9b", "22", "113a", etc.
    hebrew_number   INTEGER NOT NULL,
    lxx_display     TEXT                  -- "Salmo 9 a", "Salmo 22 (23)"
);

-- ─── Commentary & Footnote Tables ───

CREATE TABLE IF NOT EXISTS commentary_source (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    name        TEXT NOT NULL UNIQUE,
    full_name   TEXT,
    description TEXT,
    language    TEXT,   -- ISO 639-1
    year        INTEGER,
    license     TEXT
);

CREATE TABLE IF NOT EXISTS footnote (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id       INTEGER NOT NULL REFERENCES commentary_source(id),
    book_id         INTEGER NOT NULL REFERENCES book(id),
    chapter_number  INTEGER,          -- NULL for a book introduction
    verse_start     INTEGER,
    verse_end       INTEGER,          -- NULL if single verse
    text            TEXT NOT NULL,
    source_number   INTEGER,          -- stable order within the source, including gaps
    source_ref      TEXT,             -- source numbering, e.g. Ps.9b.3
    page_start      INTEGER,
    page_end        INTEGER,
    CHECK ((chapter_number IS NULL) = (verse_start IS NULL)),
    CHECK (verse_end IS NULL OR (verse_start IS NOT NULL AND verse_end > verse_start)),
    UNIQUE(source_id, source_number)
);

CREATE INDEX IF NOT EXISTS idx_footnote_verse
    ON footnote(book_id, chapter_number, verse_start);

-- A Bible can merge two verses or leave a verse out. Keep the shared
-- address on the note and only use this extra placement in that Bible.
CREATE TABLE IF NOT EXISTS footnote_placement (
    footnote_id     INTEGER NOT NULL REFERENCES footnote(id) ON DELETE CASCADE,
    bible_id        INTEGER NOT NULL REFERENCES bible(id),
    verse_number    INTEGER NOT NULL,
    reason          TEXT NOT NULL CHECK (reason IN ('merged', 'omitted', 'split')),
    PRIMARY KEY (footnote_id, bible_id)
);

CREATE TABLE IF NOT EXISTS commentary (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id       INTEGER NOT NULL REFERENCES commentary_source(id),
    bible_id        INTEGER REFERENCES bible(id),  -- NULL = Bible-independent
    book_id         INTEGER NOT NULL REFERENCES book(id),
    chapter_start   INTEGER NOT NULL,
    verse_start     INTEGER NOT NULL,
    chapter_end     INTEGER,   -- NULL = same as start
    verse_end       INTEGER,   -- NULL = single verse
    title           TEXT,
    text            TEXT,
    text_plain      TEXT,
    topic           TEXT
);

CREATE INDEX IF NOT EXISTS idx_commentary_verse ON commentary(book_id, chapter_start, verse_start);

-- ─── Parallel Passages ───

CREATE TABLE IF NOT EXISTS parallel_group (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT,
    description     TEXT,
    source_dataset  TEXT NOT NULL DEFAULT 'manual'
);

CREATE TABLE IF NOT EXISTS parallel_passage (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    group_id        INTEGER NOT NULL REFERENCES parallel_group(id),
    book_id         INTEGER NOT NULL REFERENCES book(id),
    chapter_start   INTEGER NOT NULL,
    verse_start     INTEGER NOT NULL,
    chapter_end     INTEGER,
    verse_end       INTEGER,
    position        INTEGER,
    UNIQUE(group_id, book_id, chapter_start, verse_start)
);

CREATE INDEX IF NOT EXISTS idx_parallel_book ON parallel_passage(book_id, chapter_start, verse_start);

-- ─── Semantic Clusters ───

CREATE TABLE IF NOT EXISTS semantic_cluster (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT,
    description     TEXT,
    parent_id       INTEGER REFERENCES semantic_cluster(id),
    model_name      TEXT NOT NULL,
    algorithm       TEXT,
    num_verses      INTEGER,
    created_at      TEXT DEFAULT (datetime('now'))
);

CREATE TABLE IF NOT EXISTS cluster_verse (
    cluster_id      INTEGER NOT NULL REFERENCES semantic_cluster(id),
    verse_id        INTEGER NOT NULL REFERENCES verse(id),
    similarity      REAL,
    PRIMARY KEY(cluster_id, verse_id)
);

CREATE INDEX IF NOT EXISTS idx_cluster_verse ON cluster_verse(verse_id);

-- ─── Topic Chains ───

CREATE TABLE IF NOT EXISTS topic (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    name            TEXT NOT NULL,
    description     TEXT,
    parent_id       INTEGER REFERENCES topic(id),
    source          TEXT NOT NULL DEFAULT 'manual'
);

CREATE TABLE IF NOT EXISTS topic_verse (
    topic_id        INTEGER NOT NULL REFERENCES topic(id),
    book_id         INTEGER NOT NULL REFERENCES book(id),
    chapter_number  INTEGER NOT NULL,
    verse_number    INTEGER NOT NULL,
    position        INTEGER,
    PRIMARY KEY(topic_id, book_id, chapter_number, verse_number)
);

CREATE INDEX IF NOT EXISTS idx_topic_verse_addr ON topic_verse(book_id, chapter_number, verse_number);

-- ─── Embedding Tables (context-aware, late-chunked) ───

CREATE TABLE IF NOT EXISTS verse_sparse (
    verse_id    INTEGER PRIMARY KEY REFERENCES verse(id),
    weights     TEXT NOT NULL  -- JSON {token_id: weight}
);

CREATE TABLE IF NOT EXISTS verse_colbert (
    verse_id          INTEGER PRIMARY KEY REFERENCES verse(id),
    num_tokens        INTEGER NOT NULL,
    token_embeddings  BLOB NOT NULL  -- float16 numpy array, shape (num_tokens, 1024)
);

-- ─── Embedding Tables (context-free, per-verse independent) ───

CREATE TABLE IF NOT EXISTS verse_sparse_noctx (
    verse_id    INTEGER PRIMARY KEY REFERENCES verse(id),
    weights     TEXT NOT NULL  -- JSON {token_id: weight}
);

CREATE TABLE IF NOT EXISTS verse_colbert_noctx (
    verse_id          INTEGER PRIMARY KEY REFERENCES verse(id),
    num_tokens        INTEGER NOT NULL,
    token_embeddings  BLOB NOT NULL  -- float16 numpy array, shape (num_tokens, 1024)
);

-- ─── Metadata Tables ───

CREATE TABLE IF NOT EXISTS section_heading (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    book_id         INTEGER NOT NULL REFERENCES book(id),
    chapter_number  INTEGER NOT NULL,
    before_verse    INTEGER NOT NULL,
    heading_text    TEXT NOT NULL,
    heading_style   TEXT  -- title/caps/outline
);

CREATE INDEX IF NOT EXISTS idx_heading_chapter
    ON section_heading(book_id, chapter_number);

CREATE TABLE IF NOT EXISTS import_log (
    id              INTEGER PRIMARY KEY AUTOINCREMENT,
    step            TEXT NOT NULL,
    status          TEXT NOT NULL,  -- started/completed/failed
    records         INTEGER,
    message         TEXT,
    started_at      TEXT,
    finished_at     TEXT
);
