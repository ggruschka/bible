#!/usr/bin/env python3
"""
Streamlit Bible Explorer — interactive UI for the multi-Bible database.

Run with:  streamlit run app.py
"""

import html as html_mod
import inspect
import sqlite3
import sys
import os
from collections import Counter

import streamlit as st

# Add scripts/ to path so we can import the existing API
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), 'scripts'))

import bibliotheca
from query_bible import (
    get_conn, available_bibles, default_bible_id, resolve_book,
    get_verse, get_chapter, get_chapter_introduction, search_text,
    get_footnotes, get_chapter_footnotes, footnote_verses, get_cross_refs,
)

# Semantic search — optional (requires embeddings)
try:
    import semantic_search as ss
    _SEMANTIC_AVAILABLE = True
except Exception:
    _SEMANTIC_AVAILABLE = False

# ─── Page Config ───

st.set_page_config(
    page_title="Sagrada Biblia",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── Category Labels (Spanish) ───

CATEGORY_LABELS = {
    'pentateuch': 'Pentateuco',
    'history': 'Historicos',
    'wisdom': 'Sapienciales',
    'prophecy': 'Profeticos',
    'gospel': 'Evangelios',
    'epistle': 'Epistolas',
    'apocalypse': 'Apocalipsis',
    'appendix': 'Apendice',
}

AT_CATEGORIES = ['pentateuch', 'history', 'wisdom', 'prophecy', 'appendix']
NT_CATEGORIES = ['gospel', 'history', 'epistle', 'apocalypse', 'appendix']

# ─── Cached Data ───

@st.cache_data(ttl=3600)
def load_books(bible_id):
    """Include only chapters that have text in the selected edition."""
    conn = get_conn()
    try:
        rows = conn.execute("""
            SELECT DISTINCT b.id, b.name_es, b.abbrev_es, b.category, b.testament_id,
                            v.chapter_number, b.osis_id
            FROM book b JOIN verse v ON v.book_id=b.id
            WHERE v.bible_id=?
            ORDER BY b.id, v.chapter_number
        """, (bible_id,))
        books = {}
        for book_id, name, abbrev, category, testament_id, chapter, osis in rows:
            book = books.setdefault(book_id, {
                'id': book_id, 'name': name, 'abbrev': abbrev, 'category': category, 'osis': osis,
                'testament_id': testament_id, 'chapters': [],
            })
            book['chapters'].append(chapter)
        return books
    finally:
        conn.close()


def verse_numbers(verses, notes):
    """Keep note-only addresses selectable, including omitted and merged verses."""
    numbers = set()
    for v in verses:
        numbers.update(range(v['verse'], (v.get('verse_end') or v['verse']) + 1))
    numbers.update(v for note in notes for v in footnote_verses(note))
    return sorted(numbers)


def select_available(label, options, key, **kwargs):
    """Keep the current selection when it exists in the new edition or chapter."""
    if key in st.session_state and st.session_state[key] not in options:
        st.session_state[key] = options[0]
    return st.selectbox(label, options, key=key, **kwargs)


# ─── Session State Defaults ───

def init_state():
    defaults = {
        'book_id': 1,
        'chapter': 1,
        'verse': 0,
        'backend': os.environ.get('BIBLE_BACKEND', 'qdrant'),
        'top_k': 20,
        'annotations': False,
        'search_mode': 'texto',
    }
    for k, v in defaults.items():
        if k not in st.session_state:
            st.session_state[k] = v


# ─── Navigation ───

def navigate_to_chapter(book_id, chapter):
    """Navigate the reader to a specific chapter."""
    st.session_state['book_id'] = book_id
    st.session_state['chapter'] = chapter
    st.session_state['verse'] = 0
    st.session_state['_open_tab'] = 'Leer'


def navigate_to_verse_tab(book_id, chapter, verse):
    """Set up the verse explorer tab with a specific verse."""
    st.session_state['_open_tab'] = 'Versiculo'
    st.session_state['_open_verse'] = (book_id, chapter, verse)


def open_reference():
    """Consume an incoming Bibliotheca link once, before creating keyed widgets."""
    ref = st.query_params.get("ref")
    if ref == st.session_state.get("_opened_ref"):
        return
    st.session_state["_opened_ref"] = ref
    if not ref:
        return
    address = bibliotheca.parse_address(ref)
    if address:
        osis, chapter, verse = address
        edition = default_bible_id()
        book = next((b for b in load_books(edition).values() if b['osis'] == osis), None)
        if book and chapter in book["chapters"]:
            key = (book["id"], chapter)
            if verse is None or get_verse(*key, verse, edition) or get_footnotes(*key, verse, edition):
                st.session_state["_bible_id"] = edition
                navigate_to_chapter(*key)
                if verse is not None:
                    navigate_to_verse_tab(*key, verse)
                return
    st.warning("No se encontró la referencia solicitada en esta edición.")


def parse_ref(ref_str):
    """Parse a reference like 'Gn 1:1' into (book_id, chapter, verse)."""
    parts = ref_str.rsplit(' ', 1)
    if len(parts) != 2:
        return None
    abbrev, ch_v = parts
    ch_v_parts = ch_v.split(':')
    if not ch_v_parts:
        return None
    try:
        chapter = int(ch_v_parts[0])
        verse = int(ch_v_parts[1]) if len(ch_v_parts) > 1 else 1
    except ValueError:
        return None
    conn = get_conn()
    try:
        book_id, _ = resolve_book(conn, abbrev)
    finally:
        conn.close()
    if book_id is None:
        return None
    return (book_id, chapter, verse)


# ─── Display Helpers ───

def verse_label(verse):
    start, end = verse['verse'], verse.get('verse_end')
    return f"{start}–{end}" if end else str(start)


def page_label(row):
    first, last = row['page_start'], row['page_end']
    return f"págs. {first}–{last}" if last and last != first else f"pág. {first}"


def display_footnotes(notes, abbrev, chapter):
    """Keep the original labels and avoid interpreting the PDF prose as Markdown."""
    for i, note in enumerate(notes):
        if i:
            st.divider()
        start, end = note['verse_start'], note['verse_end']
        fields = []
        if start is not None:
            ref = f"{abbrev} {chapter}:{start}"
            if end:
                ref += f"–{end}"
            fields.append(ref)
        fields.append(note['source'])
        if note['source_ref'] and start is not None:
            _, print_ch, print_v = note['source_ref'].split('.')
            if (print_ch, print_v) != (str(chapter), str(start)):
                fields.append(f"En el PDF {print_ch}:{print_v}")
        if note['page_start']:
            fields.append(page_label(note))
        placement = note['placement']
        if note['reason'] == 'merged':
            fields.append(f"Texto unido al v. {placement} en esta edición")
        elif note['reason'] == 'omitted':
            fields.append(f"Versículo omitido antes del v. {placement}")
        elif note['reason'] == 'split':
            fields.append(f"El texto continúa en el v. {placement} en esta edición")
        st.caption(" · ".join(fields))
        st.html(f"<p>{html_mod.escape(note['text'])}</p>")


def verse_button(ref, idx, bible_id, prefix=""):
    """Render a small button to navigate to a verse in the explorer tab."""
    key = f"{prefix}_goto_{idx}_{ref}"
    if st.button("->", key=key, help=f"Explorar {ref}"):
        parsed = parse_ref(ref)
        if parsed and (
            get_verse(*parsed, bible_id=bible_id)
            or (get_footnotes(*parsed, bible_id=bible_id)
                and get_chapter(*parsed[:2], bible_id=bible_id))
        ):
            navigate_to_verse_tab(*parsed)
            st.rerun()
        else:
            st.toast(f"{ref} no está disponible en esta edición.")


def display_verse_result(v, idx, bible_id, prefix="res"):
    """Display a single verse result with score and navigation button."""
    score_str = f"({v['score']:.3f})" if 'score' in v else ""
    col1, col2 = st.columns([0.92, 0.08])
    with col1:
        st.markdown(f"**{idx}. {v['ref']}** {score_str}")
        if v.get('text'):
            st.caption(v['text'][:300])
    with col2:
        verse_button(v['ref'], idx, bible_id, prefix)


def display_crossref_result(xr, idx, bible_id, prefix="xref"):
    """Display a cross-reference with vote count and navigation button."""
    col1, col2 = st.columns([0.92, 0.08])
    with col1:
        st.markdown(f"**{idx}. {xr['ref']}** ({xr['votes']} votos)")
    with col2:
        verse_button(xr['ref'], idx, bible_id, prefix)


# ─── Sidebar ───

def render_sidebar():
    with st.sidebar:
        st.title("Sagrada Biblia")
        editions = available_bibles()
        if not editions:
            st.warning("No hay ediciones con versículos disponibles.")
            st.stop()
        bible_id = select_available(
            "Edición", list(editions), key='_bible_id', format_func=editions.get,
        )
        books = load_books(bible_id)

        # Testament-level expanders
        for testament_id, testament_name in [(1, 'Antiguo Testamento'), (2, 'Nuevo Testamento')]:
            cat_order = AT_CATEGORIES if testament_id == 1 else NT_CATEGORIES
            testament_books = [b for b in books.values() if b['testament_id'] == testament_id]
            if not testament_books:
                continue

            with st.expander(testament_name, expanded=False):
                for cat in cat_order:
                    cat_books = [b for b in testament_books if b['category'] == cat]
                    if not cat_books:
                        continue
                    st.caption(CATEGORY_LABELS.get(cat, cat))
                    for book in cat_books:
                        with st.expander(book['name'], expanded=False):
                            # Chapter buttons in a grid
                            n_cols = 10
                            chapters = book['chapters']
                            for row_start in range(0, len(chapters), n_cols):
                                cols = st.columns(n_cols)
                                for ch, col in zip(chapters[row_start:row_start + n_cols], cols):
                                    with col:
                                        if st.button(
                                            str(ch),
                                            key=f"nav_{book['id']}_{ch}",
                                            use_container_width=True,
                                        ):
                                            navigate_to_chapter(book['id'], ch)
                                            st.rerun()

        st.divider()

        # Settings
        with st.expander("Configuracion", expanded=False):
            st.session_state['backend'] = st.selectbox(
                "Backend",
                ['qdrant', 'sqlite'],
                index=0 if st.session_state.get('backend', 'qdrant') == 'qdrant' else 1,
                key='_cfg_backend',
            )
            st.session_state['top_k'] = st.slider(
                "Resultados",
                min_value=5, max_value=100, value=st.session_state.get('top_k', 20),
                key='_cfg_topk',
            )
            st.session_state['annotations'] = st.checkbox(
                "Anotaciones",
                value=st.session_state.get('annotations', False),
                key='_cfg_annotations',
            )
    return bible_id, books


# ─── Tab 1: Leer ───

def render_tab_leer(bible_id, books):
    book_id = st.session_state['book_id']
    chapter = st.session_state['chapter']
    if book_id not in books:
        book_id = st.session_state['book_id'] = next(iter(books))
    book = books[book_id]
    chapters = book['chapters']
    if chapter not in chapters:
        chapter = st.session_state['chapter'] = chapters[0]

    st.header(f"{book['name']} {chapter}")

    verses = get_chapter(book_id, chapter, bible_id=bible_id)
    if not verses:
        st.warning("No hay versiculos para este capitulo.")
        return

    preface = get_chapter_introduction(book_id, chapter, bible_id=bible_id)
    if preface:
        with st.container(border=True):
            st.caption(f"{preface['heading']} · pág. {preface['page']}")
            st.html(
                f"<p><em>{html_mod.escape(preface['title'])}</em></p>"
                f"<p>{html_mod.escape(preface['text'])}</p>"
            )

    notes = get_chapter_footnotes(book_id, chapter, bible_id=bible_id)
    introductions = [n for n in notes if n['verse_start'] is None]
    if introductions:
        with st.expander("Notas de la introducción"):
            display_footnotes(introductions, book['abbrev'], chapter)
    notes = [n for n in notes if n['verse_start'] is not None]

    # Preload annotation data if toggle is on
    annotations_on = st.session_state.get('annotations', False)
    xref_counts = {}
    footnote_counts = {}
    headings = {}
    if annotations_on:
        conn = get_conn()
        try:
            # Cross-ref counts per verse
            rows = conn.execute("""
                SELECT source_verse, COUNT(*) FROM cross_reference
                WHERE source_book_id=? AND source_chapter=?
                GROUP BY source_verse
            """, (book_id, chapter)).fetchall()
            xref_counts = {r[0]: r[1] for r in rows}
            footnote_counts = Counter(v for note in notes for v in footnote_verses(note))
            # Section headings
            rows = conn.execute("""
                SELECT before_verse, heading_text FROM section_heading
                WHERE book_id=? AND chapter_number=?
                ORDER BY before_verse
            """, (book_id, chapter)).fetchall()
            headings = {}
            for r in rows:
                headings.setdefault(r[0], []).append(r[1])
        finally:
            conn.close()

    # Render chapter as continuous text
    text_parts = []
    for v in verses:
        vnum = v['verse']

        # Section headings before this verse
        if annotations_on and vnum in headings:
            for h in headings[vnum]:
                text_parts.append(f"\n\n**{html_mod.escape(h)}**\n\n")

        sup = f"<sup>{verse_label(v)}</sup>"
        text = html_mod.escape(v['text'])
        if v.get('editorial'):
            text += f" <small><i>{html_mod.escape(v['editorial'])}</i></small>"

        # Annotation badges
        badges = ""
        if annotations_on:
            xc = xref_counts.get(vnum, 0)
            fc = footnote_counts.get(vnum, 0)
            if xc > 0:
                badges += f' <small>[{xc} refs]</small>'
            if fc > 0:
                badges += f" <small>[{fc} {'nota' if fc == 1 else 'notas'}]</small>"

        text_parts.append(f"{sup} {text}{badges} ")

    # Display as one block of HTML
    chapter_html = "".join(text_parts)
    st.markdown(chapter_html, unsafe_allow_html=True)
    if notes:
        with st.expander(f"Notas del capítulo ({len(notes)})"):
            display_footnotes(notes, book['abbrev'], chapter)

    # Verse selector for clicking through to explorer
    st.divider()
    col1, col2, col3 = st.columns([0.4, 0.3, 0.3])
    with col1:
        selected_v = select_available(
            "Seleccionar versiculo",
            verse_numbers(verses, notes),
            key='_leer_verse_select',
        )
    with col2:
        if st.button("Explorar versiculo", key='_leer_explore'):
            navigate_to_verse_tab(book_id, chapter, selected_v)
            st.rerun()
    # Prev/next chapter navigation
    st.divider()
    chapter_index = chapters.index(chapter)
    col_prev, col_mid, col_next = st.columns([0.3, 0.4, 0.3])
    with col_prev:
        if chapter_index > 0:
            if st.button("< Capitulo anterior", key='_leer_prev'):
                navigate_to_chapter(book_id, chapters[chapter_index - 1])
                st.rerun()
    with col_next:
        if chapter_index + 1 < len(chapters):
            if st.button("Capitulo siguiente >", key='_leer_next'):
                navigate_to_chapter(book_id, chapters[chapter_index + 1])
                st.rerun()


# ─── Tab 2: Busqueda ───

def render_tab_busqueda(bible_id):
    st.header("Busqueda")

    mode = st.radio(
        "Modo",
        ["Texto", "Semantica"],
        horizontal=True,
        index=0 if st.session_state.get('search_mode', 'texto') == 'texto' else 1,
        key='_search_mode_radio',
    )
    st.session_state['search_mode'] = mode.lower()

    if mode == "Texto":
        render_search_texto(bible_id)
    else:
        render_search_semantica(bible_id)


def render_search_texto(bible_id):
    query = st.text_input(
        "Buscar palabras:",
        placeholder="bienaventurado, pastor, amor...",
        key='_fts_query',
    )
    st.caption("Soporta: AND (implicito), OR, NOT, \"frase exacta\", prefijo*")

    if not query:
        return

    top_k = st.session_state.get('top_k', 20)
    try:
        results = search_text(query, bible_id=bible_id, limit=top_k)
    except Exception as e:
        st.error(f"Error en busqueda: {e}")
        return

    if not results:
        st.info("No se encontraron resultados.")
        return

    st.subheader(f"{len(results)} resultados")

    # Group by book (parse the ref to get the book abbreviation)
    grouped = {}
    for r in results:
        book_abbrev = r['ref'].rsplit(' ', 1)[0]
        grouped.setdefault(book_abbrev, []).append(r)

    for book_abbrev, book_results in grouped.items():
        st.markdown(f"**{book_abbrev}** ({len(book_results)})")
        for i, r in enumerate(book_results):
            snippet = r['snippet'].replace('>>>', '**').replace('<<<', '**')
            col1, col2 = st.columns([0.92, 0.08])
            with col1:
                st.markdown(f"  {r['ref']}: {snippet}")
            with col2:
                verse_button(r['ref'], i, bible_id, f"fts_{book_abbrev}")


def render_search_semantica(bible_id):
    if not _SEMANTIC_AVAILABLE:
        st.warning("Busqueda semantica no disponible. Instala dependencias: `pip install -r requirements-embeddings.txt`")
        return

    query = st.text_input(
        "Buscar por significado:",
        placeholder="el amor incondicional de Dios...",
        key='_sem_query',
    )

    if not query:
        return

    top_k = st.session_state.get('top_k', 20)
    backend = st.session_state.get('backend', 'qdrant')
    # Keep the last results mounted so their navigation buttons survive reruns.
    search_key = (bible_id, query, top_k, backend)
    if st.button("Buscar", key='_sem_go'):
        st.session_state['_sem_search'] = (search_key, {})
    previous, results = st.session_state.get('_sem_search', (None, {}))
    if previous != search_key:
        return

    modes = [('Verso a verso', False, 'sem_v2v'), ('Contextual', True, 'sem_ctx')]
    for column, (title, use_context, prefix) in zip(st.columns(2), modes):
        with column:
            st.subheader(title)
            if prefix not in results:
                with st.spinner("Buscando..."):
                    try:
                        results[prefix] = ss.search_meaning(
                            query, top_k=top_k, bible_id=bible_id, use_context=use_context, backend=backend
                        )
                    except Exception as e:
                        st.error(f"Error: {e}")
                        continue
            for i, v in enumerate(results[prefix], 1):
                display_verse_result(v, i, bible_id, prefix)


# ─── Tab 3: Versiculo ───

PERIOD_LABELS = {
    "pre": "Antes del Vaticano II",
    "council": "Vaticano II",
    "post": "Después del Vaticano II",
    "all": "Todos los períodos",
}


def display_bibliotheca_passage(item):
    """Keep the original citation text separate from the destination preview."""
    url = bibliotheca.section_url(item["work"], item["locator"])
    title = html_mod.escape(f"{item['title']} · {item['locator']}")
    st.html(f'<a href="{url}" target="_blank" rel="noopener noreferrer"><b>{title}</b> ↗</a>')
    desc = [PERIOD_LABELS.get(item["period"], item["period"])]
    if item["source_kind"] == "apparatus":
        desc.append("Cita en las notas de la página · enlace al inicio de la página")
    elif item["source_kind"] == "endnote":
        desc.append("Referencia en una nota de la edición")
    if item["source_note"] is not None:
        desc.append(f"Nota de Straubinger · {item['source_locator']}")
    if item["relation"] == "comments_on":
        desc.append("Comentario al versículo")
    else:
        desc.append(item["evidence"])
    st.html(f"<small>{html_mod.escape(' · '.join(desc))}</small>")
    sides = [(lang, body) for lang, body in (
        ("LA", item["latin"]), (item["language"].upper(), item["vernacular"])) if body]
    columns = st.columns(2) if len(sides) == 2 else [st.container()]
    for column, (lang, body) in zip(columns, sides):
        with column:
            st.html(f"<small><b>{lang}</b> · {html_mod.escape(body)}</small>")


def render_bibliotheca(osis, chapter, verse, notes):
    if not bibliotheca.installed():
        return
    with st.expander("Bibliotheca", expanded=True):
        period = st.selectbox("Período de las obras", list(PERIOD_LABELS),
                              format_func=PERIOD_LABELS.get, key="_library_period")
        try:
            results = bibliotheca.lookup(osis, chapter, verse, notes, period)
        except (sqlite3.Error, OSError):
            st.caption("El índice de Bibliotheca no está disponible en este momento.")
            return
        if not results:
            return
        if results["parallels"]:
            links = [f'<a href="{url}" target="_blank" rel="noopener noreferrer">{name} ↗</a>'
                     for name, url in results["parallels"]]
            st.html("Vulgata en paralelo con " + " &nbsp;·&nbsp; ".join(links))
        if results["cited"] or results["scripture"]:
            st.markdown("**Referencias de las notas de Straubinger**")
            for item in results["cited"]:
                display_bibliotheca_passage(item)
            if results["scripture"]:
                links = [
                    f'<a href="?ref={ref}" target="_blank" rel="noopener noreferrer">{html_mod.escape(label)}</a>'
                    for label, ref in results["scripture"]
                ]
                st.html("Biblia · " + " &nbsp;·&nbsp; ".join(links))
        inbound = results["inbound"]
        if inbound:
            st.markdown(f"**Pasajes que citan o comentan este versículo ({len(inbound)})**")
            limit = st.session_state["top_k"]
            if len(inbound) > limit and st.checkbox("Mostrar todas las citas", key="_library_all"):
                limit = len(inbound)
            for item in inbound[:limit]:
                display_bibliotheca_passage(item)
        else:
            st.caption("No hay citas explícitas de este versículo en el período seleccionado.")
        if inbound or results["cited"] or results["parallels"]:
            st.caption("Para abrir los textos completos, inicia Bibliotheca en el puerto 8765.")


def render_tab_versiculo(bible_id, books):
    st.header("Explorador de versiculo")

    # Verse selector
    col1, col2, col3 = st.columns([0.4, 0.2, 0.2])

    with col1:
        selected_book_id = select_available(
            "Libro",
            list(books),
            format_func=lambda bid: books[bid]['name'],
            key='_vt_book',
        )

    book_info = books[selected_book_id]

    with col2:
        selected_ch = select_available(
            "Capitulo",
            book_info['chapters'],
            key='_vt_chapter',
        )

    verses = get_chapter(selected_book_id, selected_ch, bible_id=bible_id)
    notes = get_chapter_footnotes(selected_book_id, selected_ch, bible_id=bible_id)
    with col3:
        selected_v = select_available(
            "Versiculo", verse_numbers(verses, notes), key='_vt_verse',
        )

    # Show the selected verse text
    verse_data = get_verse(selected_book_id, selected_ch, selected_v, bible_id=bible_id)
    footnotes = [n for n in notes if selected_v in footnote_verses(n)]
    if verse_data:
        if verse_data.get('page_start'):
            st.caption(
                f"{book_info['abbrev']} {selected_ch}:{verse_label(verse_data)}"
                f" · {page_label(verse_data)}"
            )
        st.markdown(f"> {verse_data['text']}")
        if verse_data.get('editorial'):
            st.caption(verse_data['editorial'])
    elif footnotes:
        st.info("Esta edición no tiene un versículo independiente con este número.")
    else:
        st.info("Versiculo no encontrado.")
        return

    if st.button("Leer en contexto", key='_vt_read_ctx'):
        navigate_to_chapter(selected_book_id, selected_ch)
        st.rerun()

    with st.expander("Notas al pie", expanded=bool(footnotes)):
        if footnotes:
            display_footnotes(footnotes, book_info['abbrev'], selected_ch)
        else:
            st.caption("No hay notas para este versículo.")
    render_bibliotheca(book_info['osis'], selected_ch, selected_v, footnotes)
    if not verse_data:
        return

    st.divider()

    # ── Section 1: Similar verso a verso ──
    if _SEMANTIC_AVAILABLE:
        with st.expander("Similar: verso a verso", expanded=True):
            _render_similar_section(
                bible_id, selected_book_id, selected_ch, verse_data['verse'],
                use_context=False, exclude_same_chapter=True, prefix="v2v"
            )

        # ── Section 2: Similar contextual ──
        with st.expander("Similar: contextual", expanded=False):
            _render_similar_section(
                bible_id, selected_book_id, selected_ch, verse_data['verse'],
                use_context=True, exclude_same_chapter=True, prefix="ctx"
            )
    else:
        st.info("Busqueda semantica no disponible. Instala: `pip install -r requirements-embeddings.txt`")

    # ── Section 3: Referencias cruzadas ──
    with st.expander("Referencias cruzadas", expanded=True):
        top_k = st.session_state.get('top_k', 20)
        xrefs = get_cross_refs(selected_book_id, selected_ch, selected_v, limit=top_k)
        if xrefs:
            for i, xr in enumerate(xrefs):
                display_crossref_result(xr, i + 1, bible_id, "vt_xref")
        else:
            st.caption("No hay referencias cruzadas para este versiculo.")

    # ── Section 4: Comentarios ──
    with st.expander("Comentarios", expanded=False):
        st.caption("No hay comentarios aun.")


def _render_similar_section(bible_id, book_id, chapter, verse, use_context, exclude_same_chapter, prefix):
    """Render a similarity search section inside an expander."""
    top_k = st.session_state.get('top_k', 20)
    backend = st.session_state.get('backend', 'qdrant')

    # Use a cache key to avoid re-running on every rerun
    cache_key = f"_cache_{prefix}_{bible_id}_{book_id}_{chapter}_{verse}_{top_k}_{backend}"
    if cache_key not in st.session_state:
        try:
            results = ss.find_similar(
                book_id, chapter, verse, top_k=top_k, bible_id=bible_id,
                exclude_same_chapter=exclude_same_chapter,
                use_context=use_context, backend=backend,
            )
            st.session_state[cache_key] = results
        except Exception as e:
            st.error(f"Error: {e}")
            return

    results = st.session_state[cache_key]
    if not results:
        st.caption("No se encontraron resultados similares.")
        return

    for i, v in enumerate(results):
        display_verse_result(v, i + 1, bible_id, prefix)


# ─── Main ───

def main():
    init_state()
    open_reference()
    # Apply navigation before creating the keyed widgets, including for links
    # clicked inside the verse explorer itself.
    target = st.session_state.pop('_open_verse', None)
    if target:
        st.session_state['_vt_book'], st.session_state['_vt_chapter'], st.session_state['_vt_verse'] = target
    tab = st.session_state.pop('_open_tab', None)
    tab_options = {}
    if 'on_change' in inspect.signature(st.tabs).parameters:
        tab_options = dict(key='_active_tab', on_change='rerun')
        if tab:
            st.session_state['_active_tab'] = tab
    bible_id, books = render_sidebar()

    tab_leer, tab_busqueda, tab_versiculo = st.tabs(["Leer", "Busqueda", "Versiculo"], **tab_options)

    with tab_leer:
        render_tab_leer(bible_id, books)

    with tab_busqueda:
        render_tab_busqueda(bible_id)

    with tab_versiculo:
        render_tab_versiculo(bible_id, books)


if __name__ == '__main__':
    main()
