"""Read-only comparison of both local Straubinger editions with the January 2024 PDF.

Python 3.10+ and Poppler pdftohtml / pdftoppm. Use --out with a new folder.
The output contains copyrighted text from the local sources. Keep it private.
"""
from __future__ import annotations

import argparse
import base64
import csv
import hashlib
import html
import json
import re
import shutil
import sqlite3
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from array import array
from bisect import bisect_right
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import dataclass, replace
from difflib import SequenceMatcher
from pathlib import Path

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[1]
PDF_SHA = "f3868bbe2895e97e7e1f5e736b3553d053b250bdc409e5181f1e5843d61e1ba9"
# Uppercase NT section headings printed inside verses. No verse prose is removed.
HEADINGS = {
    3654: "PREDICCIÓNDELAPASIÓN.", 3683: "PERDÓNILIMITADODELASOFENSAS.",
    3732: "DISCUSIÓNSOBREELSÁBADO.", 3795: "JESÚSYBARRABÁS.",
    3796: "LACRUCIFIXIÓN.", 3845: "SAULOPREDICAENDAMASCO.", 3850: "PEDROENCESAREA.",
}
GROUPS = {
    ("Matt", 21, 25): 26, ("Luke", 1, 16): 17, ("Rev", 3, 14): 15,
}
J24 = ("John", 18, 24)
BAR = ("Bar", 5, 9)
BAR6 = ("Bar", 6, 1)
APPENDIX_PAGE = 2949
GLYPHS = {("1Kgs", 8, 42): 919, ("2Kgs", 10, 14): 1001}
OPENING_DASHES = {
    ("Gen", 28, 19), ("Deut", 16, 3), ("Judg", 20, 27), ("1Kgs", 2, 17),
    ("1Chr", 26, 10), ("2Chr", 12, 2), ("Jer", 51, 48), ("Bar", 1, 20),
    ("John", 15, 19), ("Rom", 11, 13), ("1Tim", 2, 7), ("Rev", 2, 9),
}
MINUSES = {("Isa", 22, 25): 2560, ("Ezek", 20, 16): 3024}
AMOS = ("Amos", 5, 14)
AMOS_PRINT = "Buscad el bien, y no el mal, para que tengáis y así Yahvé de los ejércitos [vida; estará con vosotros, como lo decís."
AMOS_READING = "Buscad el bien, y no el mal, para que tengáis vida; y así Yahvé de los ejércitos estará con vosotros, como lo decís."
# SHA-256 over [OSIS book, chapter, verse, exact text] rows from the original audit.
SWORD_SHA = "85706db6a60e60ead027471b9708de6a8c4d94be03aa3da2d3029bfe94908b71"
ORIGINAL_SHA = "aba85cea3ab60949a04d18f57bdf880ebc4c294c95b3e300b32850e913d5d08b"
# Reverse only the approved edits for the original snapshot check. Poppler derives
# the readings independently below, including which of two Bet-Meló joins to use.
NAMES = {
    ("Gen", 31, 47): "Jegar-Sahaduta", ("Gen", 50, 11): "Abel-Misraim",
    ("Num", 33, 32): "Hor-Hagadgad", ("Josh", 15, 7): "En-Rogel",
    ("Judg", 9, 20): "Bet-Meló, que", ("Judg", 21, 8): "Jabés-Galaad",
    ("1Kgs", 22, 3): "Ramot-Galaad", ("1Kgs", 22, 29): "Ramot-Galaad",
    ("2Chr", 18, 11): "Ramot-Galaad", ("2Chr", 18, 19): "Ramot-Galaad",
    ("Neh", 7, 11): "Fáhat-Moab", ("Neh", 7, 59): "Poquéret-Hasebaim",
    ("Jer", 48, 22): "Bet-Diblataim", ("Hos", 1, 8): "Lo-Ruhama",
}
RESTORE = {
    **{k: (name, name.replace("-", "- ")) for k, name in NAMES.items()},
    ("Num", 17, 5): ('vosotros."', 'vosotros. "'),
    ("2Chr", 7, 9): ("días.", "días ."),
    ("1Kgs", 8, 42): ("extendido—,", "extendido¾,"),
    ("2Kgs", 10, 14): ("—eran", "¾eran"),
    ("Acts", 27, 34): ("(necesario) para", "(necesario)para"),
    ("1Cor", 13, 9): ("(sólo) en", "(sólo)en"),
    ("2Cor", 9, 2): ("(diciéndoles), que", "(diciéndoles),que"),
    ("Col", 3, 14): ("(vestíos) del", "(vestíos)del"),
    ("1Pet", 5, 3): ("(de Dios), sino", "(de Dios),sino"),
}
BRACKET = {("John", 5, 4), J24, ("Rom", 16, 24)}
OMITTED = {("Mark", 9, 44), ("Mark", 9, 46), ("Acts", 8, 37)}
KEEP_WORD = str.maketrans("áéíóúü", "aeiouu")  # ñ and ª remain distinct


def check(ok, context):
    if not ok:
        raise ValueError(f"Unresolved audit difference at {context}")


def tight(s):
    return "".join(s.split())


def letters(s):
    return "".join(c for c in s if c.isalnum())


def folded(s):
    return letters(s).lower().translate(KEEP_WORD)


def label(k):
    return f"{k[0]} {k[1]}:{k[2]}"


@dataclass
class Verse:
    text: str
    first: int | None
    last: int | None
    number: str | None
    seq: int | None
    end: int | None
    editorial: str | None


@dataclass(frozen=True)
class Introduction:
    heading: str
    title: str
    text: str
    page: int


def fingerprint(verses):
    rows = [[*k, r.text] for k, r in sorted(verses.items())]
    return hashlib.sha256(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode()).hexdigest()


def has_dash_edits(b):
    return any("−" in b[k].text for k in MINUSES)


def original_snapshot(b, intro):
    original = b.copy()
    if intro:
        for k, (new, old) in RESTORE.items():
            check(b[k].text.count(new) == 1, ("approved correction", k))
            original[k] = replace(b[k], text=b[k].text.replace(new, old))
        if has_dash_edits(b):
            if b[AMOS].text == AMOS_READING:
                # Restore the printed line order only in the in-memory Poppler comparison.
                original[AMOS] = replace(b[AMOS], text=AMOS_PRINT)
            for k in MINUSES:
                check(b[k].text.count("−") == 1, ("approved U+2212", k))
                original[k] = replace(b[k], text=b[k].text.replace("−", "-"))
            for k in OPENING_DASHES:
                text, count = re.subn(r" ([-—–])(?=[a-záéíóú])", r" \1 ", b[k].text)
                check(count == 1, ("approved opening dash", k))
                original[k] = replace(b[k], text=text)
        check(b[BAR].text.endswith("de Él viene.") and b[BAR].last == intro.page == APPENDIX_PAGE,
              "Baruch boundary")
        original[BAR] = replace(b[BAR], text=b[BAR].text + " " + intro.text)
    check(fingerprint(original) == ORIGINAL_SHA, "unexpected Corrección 28 change")
    return original


def read_introduction(db):
    if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='chapter_introduction'").fetchone():
        return None
    rows = db.execute("""
        SELECT e.name, b.osis_id, c.number, i.heading, i.title, i.text, i.page
        FROM chapter_introduction i LEFT JOIN bible e ON e.id=i.bible_id
        LEFT JOIN chapter c ON c.id=i.chapter_id LEFT JOIN book b ON b.id=c.book_id
    """).fetchall()
    if not rows:
        return None
    check(len(rows) == 1 and rows[0][:3] == ("Straubinger (Corrección 28)", "Bar", 6),
          "introduction placement")
    return Introduction(*rows[0][3:])


def load_data(project):
    with closing(sqlite3.connect((project / "bible.db").resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        intro = read_introduction(db)
        names = {code: (i, es, en, short) for code, i, es, en, short in db.execute(
            "SELECT osis_id,id,name_es,name_en,abbrev_es FROM book ORDER BY id")}
        data = []
        for edition, expected in [("SWORD", 35791), ("Corrección 28", 35816)]:
            verses = {}
            rows = db.execute("""
                SELECT b.osis_id,v.chapter_number,v.verse_number,v.text_clean,
                       s.page_start,s.page_end,s.printed_label,s.sequence,s.verse_end,s.editorial
                FROM verse v JOIN book b ON b.id=v.book_id JOIN bible e ON e.id=v.bible_id
                LEFT JOIN verse_source s ON s.verse_id=v.id WHERE e.name=?
                ORDER BY s.sequence,v.book_id,v.chapter_number,v.verse_number
            """, (f"Straubinger ({edition})",))
            for *keys, t, first, last, n, seq, end, ed in rows:
                k = tuple(keys)
                check(k not in verses and t, k)
                verses[k] = Verse(t, first, last, n, seq, end, ed)
            check(len(verses) == expected, edition)
            data.append(verses)
    a, b = data
    check(fingerprint(a) == SWORD_SHA, "original SWORD text")
    check([r.seq for r in b.values()] == list(range(1, len(b)+1)), "print order")
    check({k[:2] for k in a} == {k[:2] for k in b}, "chapter coverage")
    check(len({k[:2] for k in b}) == 1334 and len({k[0] for k in b}) == 73, "canon")
    return a, b, names, intro


def xml_pages(path):
    fonts = {}
    for _, node in ET.iterparse(path):
        if node.tag == "fontspec":
            fonts[node.get("id")] = (int(node.get("size")), node.get("family").split("+")[-1], node.get("color"))
        if node.tag == "page":
            runs = []
            for item in node.findall("text"):
                t = "".join(item.itertext())
                if t.strip():
                    y, x, w = (float(item.get(s)) for s in ("top", "left", "width"))
                    runs.append((y, x, w, *fonts[item.get("font")], t))
            yield int(node.get("number")), runs
            node.clear()


def page_stream(page, runs):
    """Keep words, punctuation AND verse numerals. Use geometry for spaces.
    No PyMuPDF code, importer output or SWORD text is used to build this stream.
    """
    raw, offsets, heights = [], array("I"), array("H")
    edge, last = 0, -50
    for y, x, width, size, face, color, t in runs:
        if t.strip() in ("*", "•") and size < 14:
            edge = x + width  # note mark occupies space, even inside a word
            continue
        if face in ("Tahoma", "Cambria") or color not in ("#000000", "#ff0000"):
            continue
        if not 10 <= size <= 20 or (face == "SymbolMT" and size != 18):
            continue
        if raw and (abs(y-last) > 8 or x-edge > 2.8):
            # A line break in a hyphenated word or after an opening dash.
            if not (abs(y-last) > 8 and raw[-1] in "-—–" and t[0].isalpha()):
                raw.append(" ")
        for c in t:
            if not c.isspace():
                offsets.append(len(raw))
                heights.append(round(y))
            raw.append(c)
        edge, last = x + width, y
    text = tight("".join(raw))
    if page in HEADINGS:
        h = HEADINGS[page]
        check(text.count(h) == 1, page)
        i = text.index(h)
        # Keep the heading's position in the physical page but skip its letters.
        raw[offsets[i]:offsets[i+len(h)-1]+1] = [" "] * (offsets[i+len(h)-1]-offsets[i]+1)
        del offsets[i:i+len(h)]
        del heights[i:i+len(h)]
        text = text.replace(h, "")
    return text, "".join(raw), offsets, heights


def signal(k, b):
    """Reinsert printed labels exactly where the PDF puts them, including brackets."""
    book, ch, v = k
    r = b[k]
    prefix, t, tail = r.number or "", r.text, r.editorial or ""
    if prefix == "16–18":
        prefix = "16,17,18"
    if book == "Ps" and ((ch == 118 and v % 8 == 1) or (ch in (14, 15) and v == 1)):
        heading, t = t.split(".", 1)
        prefix = heading + "." + prefix
    if k in BRACKET:
        check(t[0] == "[", k)
        prefix, t = "[" + prefix, t[1:]
    if k == J24:
        tail = ""
    if k == ("John", 18, 23):
        tail = "24" + b[J24].editorial
    return tight(prefix), t.strip(), tight(tail)


def check_appendix(runs, b, intro):
    """Read the colored headings and prose directly from page 2949, in print order."""
    titles = [(i, s, font, t.strip()) for i, (_, _, _, s, font, color, t) in enumerate(runs)
              if color == "#244061"]
    check([(s, f, t) for _, s, f, t in titles] == [
        (24, "MaiandraGD", "Apéndice"), (18, "Cambria", "Carta de jeremías a los desterrados"),
    ], "appendix headings on PDF page 2949")
    (start, _, _, heading), (title_at, _, _, title) = titles
    check(title_at == start + 1 and runs[start-1][-1].strip() == "que de Él viene.",
          "printed end of Baruch 5:9")
    end = next(i for i, run in enumerate(runs) if run[-1].strip() == "Baruc 6")
    check(runs[end-1][-1].strip() == "Volver al Indice" and runs[end+1][-1].strip() == "1",
          "Baruch 6 heading and first verse")
    para = runs[title_at+1:end-1]
    check(para and all(run[3:6] == (18, "MaiandraGD", "#000000") for run in para),
          "appendix paragraph")
    text = " ".join(" ".join(run[-1] for run in para).split())
    check(b[BAR].text.endswith("de Él viene. " + text) and b[BAR6].seq == b[BAR].seq+1
          and b[BAR6].first == APPENDIX_PAGE, "Baruch 5:9 and 6:1 sequence")
    if intro:
        check(intro == Introduction(heading, title, text, APPENDIX_PAGE), "stored Baruch 6 introduction")


def verify_pdf(b, xml, intro):
    """Require one ordered, non-overlapping match in each verse's recorded pages.
    Check intervening material too, so a dropped line cannot simply be skipped.
    """
    pages, raw, offsets, heights = [], [], array("I"), array("H")
    limits = [0]
    rawpos = 0
    for page, runs in xml_pages(xml):
        check(page == len(limits), page)
        if page == APPENDIX_PAGE:
            check_appendix(runs, b, intro)
        if page in GLYPHS.values():
            # Poppler decodes U+00BE. Both reviewed SymbolMT glyphs are a full em wide.
            glyphs = [(w, size, face, color, t) for _, _, w, size, face, color, t in runs if "¾" in t]
            check(glyphs == [(18, 18, "SymbolMT", "#000000", "¾")], ("dash glyph", page))
        if page in MINUSES.values():
            # The 18 pt SymbolMT minus is 0.549 em wide. Poppler emits U+002D.
            glyphs = [(w, size, color, t) for _, _, w, size, face, color, t in runs
                      if face == "SymbolMT" and size == 18]
            check(glyphs == [(9.882, 18, "#000000", "-")], ("minus glyph", page))
        text, spaced, ix, yy = page_stream(page, runs)
        pages.append(text)
        raw.append(spaced)
        offsets.extend(rawpos+j for j in ix)
        heights.extend(yy)
        rawpos += len(spaced)+1
        limits.append(limits[-1] + len(text))
    stream = "".join(pages)
    raw = "\n".join(raw)
    check(len(pages) == 4381 and len(stream) == len(offsets) == len(heights), "page assembly")
    cursor, gaps, issues, crops = 0, [], {}, {}
    for k, r in b.items():
        pre, body, post = signal(k, b)
        target = pre + tight(body) + post
        start = stream.find(target, max(cursor, limits[r.first-1]), limits[r.last])
        check(start >= 0, (k, r.first, r.last))
        stop = start + len(target)
        if cursor < start:
            gap = stream[cursor:start]
            if k[1:] == (1, 1):
                kind = "Book opening"
            else:
                check(r.first >= 3461 and len(gap) <= 120 and gap.upper() == gap, (k, gap))
                kind = "Section heading or reference"
            gaps.append((label(k), kind, len(gap), gap[:100], gap[-60:]))
        begin, end = start+len(pre), stop-len(post)
        reconstructed = " ".join(raw[offsets[begin]:offsets[end-1]+1].split())
        if k == ("Rom", 11, 13):  # opening dash is the final character on p. 3960
            check("–\n" in raw[offsets[begin]:offsets[end-1]+1], k)
            reconstructed = reconstructed.replace("– en tanto", "–en tanto")
        if reconstructed != body:
            check(tight(reconstructed) == tight(body) and body == r.text, k)
            issues[k] = reconstructed
        boxes = []
        for n in range(r.first, r.last+1):
            ys = heights[max(limits[n-1], start):min(limits[n], stop)]
            if ys:
                boxes.append((n, max(0, min(ys)-5), min(841, max(ys)+29)))
        check(boxes[0][0] == r.first and boxes[-1][0] == r.last, ("page span", k))
        crops[k] = boxes
        cursor = stop
    check(cursor == len(stream), "unread page tail")
    print(f"{len(b):,} passages. {len(gaps)} gaps between passages. {len(issues)} original spacing flags.")
    return issues, gaps, crops


def alignment(a, b):
    reasons, anchors = {}, {}
    def group(keys, note):
        for k in keys:
            reasons[k] = note
            anchors[k] = keys[0] if k not in b else k
    # SWORD occasionally stores several verses as a single string.
    for book, ch, v in sorted(b.keys() - a.keys()):
        if (book, ch, v) in reasons:
            continue
        base = (book, ch, v-1)
        keys = [base]
        while (book, ch, v) in b and (book, ch, v) not in a:
            keys.append((book, ch, v))
            v += 1
        check(folded(a[base].text) == folded("".join(b[k].text for k in keys)), base)
        group(keys, f"SWORD {label(base)} includes the text through verse {v-1}. Combined wording checked.")
    for start, end in GROUPS.items():
        keys = [start, (*start[:2], end)]
        s, t = (folded("".join(d[k].text for k in keys)) for d in (a, b))
        check(s == t, start)
        group(keys, f"The boundary moves within {label(start)}–{end}. Combined wording checked.")
    j13 = ("John", 18, 13)
    check(folded(a[j13].text) == folded(b[j13].text+b[J24].text), J24)
    check(a[J24].text == b[J24].editorial, J24)
    group([j13, J24], "The PDF places 18:24 after 13 on p. 3792. The pointer after 23 is on p. 3793. SWORD stores the words in 13.")
    sir = [("Sir", 29, n) for n in (16, 17, 18)]
    check(all(a[k].text == b[sir[0]].text for k in sir), sir)
    group(sir, "One printed passage for Sirach 29:16–18. SWORD repeats the same sentence three times.")
    if a[BAR].text != b[BAR].text:
        reasons[BAR] = "SWORD includes the introduction to chapter 6 in 5:9."
    for k in sorted(OMITTED):
        prev = (*k[:2], k[2]-1)
        check(k not in b and b[prev].editorial.startswith(f"[{k[2]}]"), k)
        if k[0] == "Mark":
            check(a[k].text == "].", k)
        group([prev, k], f"The PDF has a bracketed number for {label(k)} with no verse text. See also p. 3449.")
    for k in a.keys() & b.keys():
        if k[0] in ("Ps", "Lam") and folded(a[k].text) != folded(b[k].text):
            if folded(a[k].text) == folded(b[k].text.partition(".")[2]):
                reasons[k] = "Corrección 28 retains a printed superscription or acrostic letter before the wording in SWORD."
    check((a.keys() ^ b.keys()) <= reasons.keys(), "one-sided references")
    return reasons, anchors


def category(left, right, reason):
    if not left:
        return "C28 only"
    if not right:
        return "SWORD only"
    if left == right:
        return "Exact"
    if tight(left) == tight(right):
        return "Spacing"
    if letters(left) == letters(right):
        return "Punctuation"
    if letters(left).lower() == letters(right).lower():
        return "Case"
    if folded(left) == folded(right):
        return "Accents"
    return "Structure" if reason else "Wording"


def review_table(project, b):
    with (project / "db/straubinger_c28_verses.csv").open(encoding="utf-8", newline="") as f:
        review = {}
        for page, _, action, arg, addr in list(csv.reader(f))[1:]:
            code, ch, v = addr.split(".")
            k = code, int(ch), int(v)
            check(int(page) == b[k].first and k not in review, addr)
            if action == "split":
                check(b[k].number is None, k)
                review[k] = "No printed number. The verse starts at the reviewed split in the PDF."
            else:
                check(action == "number" and b[k].number == arg, k)
                review[k] = f"The PDF prints {arg}. The reviewed address is {label(k)}."
        check(len(review) == 74, "boundary table")
    return review


def observations(a, b, issues):
    findings = {}
    for k, wanted in issues.items():
        t = b[k].text
        if len(t) < len(wanted):
            kind, note = "Lost space", "The PDF leaves a word space between two font runs on one line."
        elif k in {("Num", 17, 5), ("2Chr", 7, 9)}:
            kind, note = "Raised punctuation", "The final punctuation was raised on the same line. The extraction added a space."
        elif re.search(r"\w- [A-ZÁÉÍÓÚ]", t):
            kind, note = "Split name", "A physical line ending split a hyphenated name. Keep the hyphen and remove the space."
        else:
            check(re.search(r" [-—–] [a-záéíóú]", t), k)
            kind, note = "Opening dash", "A line or page ends at a dash. Joining it to the next word is a reading convention."
        priority = "Likely" if kind == "Opening dash" else "Clear"
        findings[k] = priority, kind, note, wanted, ""
    for k, r in b.items():
        if "¾" in r.text:
            check(k in GLYPHS and r.first == r.last == GLYPHS[k] and r.text.count("¾") == 1, k)
            findings[k] = ("Clear", "Dash glyph", "Both editions and both PDF text decoders show ¾. The printed SymbolMT glyph is a horizontal line one em wide.", r.text.replace("¾", "—"), "")
    main, intro = b[BAR].text.split(" Copia de la carta ", 1)
    findings[BAR] = ("Boundary", "Letter of Jeremiah", "An appendix heading separates the following introduction from the end of Baruch 5:9. Preserve the introduction before chapter 6.", main, "Copia de la carta " + intro)
    for k, page in MINUSES.items():
        check(b[k].first <= page <= b[k].last and b[k].text.count("-") == 1, ("minus location", k))
        findings[k] = ("Review", "Dash style", "The PDF uses the SymbolMT minus glyph as a dash. Both decoders yield a hyphen. The choice of Unicode dash is editorial.", "", "")
    check(b[AMOS].text == AMOS_PRINT and b[AMOS].first == b[AMOS].last == 3294, "printed Amos 5:14")
    findings[AMOS] = ("Review", "Poetic line order", "The page places “[vida;” after “ejércitos”. The current text follows the printed lines. SWORD puts “vida” after “tengáis”. Flattening this layout may obscure the intended reading.", "", "")
    check(Counter(r[0] for r in findings.values()) == {"Clear": 23, "Likely": 12, "Boundary": 1, "Review": 3}, "findings")
    check({k for k, f in findings.items() if f[0] == "Clear"} == RESTORE.keys(), "approved references")
    check({k for k, f in findings.items() if f[0] == "Likely"} == OPENING_DASHES, "opening dash references")
    return findings


def verify_changes(b, original, intro, findings):
    """Compare every stored text to the independent Poppler result or its unchanged original."""
    fixed = {}
    dashes = has_dash_edits(b)
    editorial = dashes and b[AMOS].text == AMOS_READING
    for k, r in b.items():
        status, kind, note, wanted, paragraph = findings.get(k, ("",)*5)
        if editorial and k == AMOS:
            check(original[k].text == AMOS_PRINT and
                  original[k].text.replace(" [vida;", "").replace("tengáis", "tengáis vida;") == r.text,
                  "approved reading of Amos 5:14")
            fixed[k] = ("Editorial", kind, "Page 3294 prints “[vida;” after “ejércitos”. The approved C28 reading moves “vida;” after “tengáis” and removes the unmatched bracket. SWORD retains its original punctuation.", "", "")
            continue
        if dashes and k in MINUSES:
            wanted = original[k].text.replace("-", "−")
            note = "The printed SymbolMT minus is stored as U+2212 in C28. SWORD and the PDF text layer retain U+002D."
        elif dashes and k in OPENING_DASHES:
            note = "The approved reading joins the opening dash to the next word across a line or page break. The original dash character is preserved."
        approved = status in ("Clear", "Boundary") or (dashes and (k in MINUSES or k in OPENING_DASHES))
        check(r.text == (wanted if approved else original[k].text), ("correction scope", k))
        if approved and status != "Boundary":
            if kind == "Dash glyph":
                note = "The printed SymbolMT dash is stored as U+2014 in C28. SWORD and the PDF text layer retain U+00BE."
            elif kind == "Split name":
                note = "The line break no longer interrupts the hyphenated name."
            elif kind == "Raised punctuation":
                note = "The raised punctuation now follows the text without an extra space."
            fixed[k] = ("Verified", kind, note, "", "")
        elif status == "Boundary":
            check(k == BAR and intro.text == paragraph and b[BAR].text + " " + intro.text == original[BAR].text,
                  "introduction preservation")
            fixed[k] = ("Separated", kind, "The appendix heading, title and introduction match page 2949 before Baruch 6.", "", intro.text)
        elif status:
            fixed[k] = findings[k]
    expected = ({"Verified": 37, "Separated": 1, "Editorial" if editorial else "Review": 1} if dashes else
                {"Verified": 23, "Separated": 1, "Likely": 12, "Review": 3})
    check(Counter(f[0] for f in fixed.values()) == expected, "post-correction results")
    if editorial:
        print("Approved editorial reading of Amos 5:14 confirmed. No open cases.")
    elif dashes:
        check({k for k, f in fixed.items() if f[0] == "Review"} == {AMOS} and b[AMOS] == original[AMOS],
              "unchanged Amos 5:14")
        print("Amos 5:14 remains unchanged and is the only open case.")
    print(f"Verified {expected['Verified']} corrections and the Baruch split. All other C28 and SWORD texts are unchanged.")
    return fixed


def source_note(k, left, right):
    if k[0] == "Josh" and left != right:
        changes = [(left[i:j], right[m:n]) for tag, i, j, m, n in
                   SequenceMatcher(None, left, right, autojunk=False).get_opcodes() if tag != "equal"]
        if (" ", "") in changes or ("", " ") in changes or k == ("Josh", 7, 13):
            return "The unusual spacing is present in the PDF itself."
    return {
        ("1Sam", 1, 19): "The PDF starts with ª instead of A.",
        ("2Kgs", 18, 29): "The page actually reads “maño”. SWORD has “mano”.",
        ("1Chr", 6, 41): "The source has h¡jo, including the inverted exclamation mark.",
        ("Num", 29, 16): "The page actually begins this unnumbered phrase with “lay también”.",
        ("Josh", 15, 39): "The PDF has Caquis. SWORD has Laquis.",
        ("Isa", 55, 3): "The slash after Yo appears in print.",
        ("Isa", 63, 1): "The closing brace is in the source.",
        ("Nah", 1, 14): "The bullet is in the source.",
        ("Job", 7, 4): "The second glyph of S¡ is an inverted exclamation mark in the PDF.",
        ("Job", 31, 9): "The second glyph of S¡ is an inverted exclamation mark in the PDF.",
        ("Job", 34, 16): "The second glyph of S¡ is an inverted exclamation mark in the PDF.",
    }.get(k, "")


def highlight(a, b):
    def part(s, changed):
        if changed:
            return "<mark>" + html.escape(s).replace(" ", "·") + "</mark>" if s else ""
        return html.escape(s)
    chunks = [[], []]
    for op, i, j, m, n in SequenceMatcher(None, a, b, autojunk=False).get_opcodes():
        chunks[0].append(part(a[i:j], op != "equal"))
        chunks[1].append(part(b[m:n], op != "equal"))
    return ["".join(c) for c in chunks]


def csv_file(path, fields, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as f:
        w = csv.writer(f)
        w.writerow(fields)
        w.writerows(rows)


def clip(tool, pdf, box):
    page, top, bottom = box
    # Crop directly from the rendered PDF, independently of both text layers.
    cmd = [tool, "-f", str(page), "-l", str(page), "-singlefile", "-r", "108",
           "-x", "28", "-y", str(int(top*1.5)), "-W", "852", "-H", str(int((bottom-top)*1.5)),
           "-jpeg", "-jpegopt", "quality=86", str(pdf)]
    buf = subprocess.check_output(cmd)
    check(buf.startswith(b"\xff\xd8"), box)
    return base64.b64encode(buf).decode("ascii")


def report(args, xml, ppm):
    a, b, books, appendix = load_data(args.project)
    original = original_snapshot(b, appendix)
    issues, gaps, crops = verify_pdf(original, xml, appendix)
    findings = observations(a, original, issues)
    if appendix:
        verified = verify_changes(b, original, appendix, findings)
        if args.before:
            b, appendix = original, None
        else:
            findings = verified
    print("Reporting", "the corrected edition." if appendix else "the original edition.")
    reasons, anchors = alignment(a, b)
    reviews = review_table(args.project, b)
    totals, all_rows, cards, proofs = Counter(), [], [], {}
    ordered = sorted(a.keys() | b.keys(), key=lambda k: (books[k[0]][0], k[1], k[2]))
    for k in ordered:
        code, ch, number = k
        _, es, en, short = books[code]
        anchor = anchors.get(k, k)
        r = b[anchor]
        left, right = a[k].text if k in a else "", b[k].text if k in b else ""
        reason = reasons.get(k, "")
        cat = category(left, right, reason)
        totals[cat] += 1
        status, kind, note, wanted, intro = findings.get(k, ("",)*5)
        boundary = reviews.get(k, "")
        source = source_note(k, left, right)
        detail = " ".join(x for x in [note, reason, boundary, source] if x)
        printed = r.number if k in b else ""
        if printed and printed != str(number) and not boundary and code in ("Ps", "Sir") and not r.end:
            if (code, ch) in (("Ps", 9), ("Ps", 113), ("Ps", 115)):
                detail += f" Printed label {printed} uses the Psalm’s local numbering."
            else:
                detail += f" The source label {printed} is read as {number}."
        detail = detail.strip()
        row = [label(k), es, cat, status, kind, label(anchor), r.first, r.last,
                         printed, r.seq if k in b else "", r.end if k in b else "", r.editorial if k in b else "",
                         boundary, detail, left, right, wanted, intro]
        if appendix:
            row.extend((original[k].text if status in ("Verified", "Separated", "Editorial") else "",
                        appendix.heading if intro else "", appendix.title if intro else "", appendix.page if intro else ""))
        all_rows.append(row)
        if cat == "Exact" and not detail:
            continue
        boxes = []
        if status or cat in ("Wording", "C28 only", "SWORD only") or source or boundary or (reason and "acrostic" not in reason):
            for box in crops[anchor]:
                boxes.append([box[0], proofs.setdefault(box, len(proofs))])
        show = highlight(left, right) if left and right else [html.escape(left), html.escape(right)]
        proposed = highlight(right, wanted)[1] if wanted else ""
        before = highlight(original[k].text, right)[0] if status in ("Verified", "Editorial") else ""
        cards.append(dict(ref=label(k), code=code, title=f"{es} {ch}:{number}",
                          alias=f"{en} {ch}:{number} {short} {ch}:{number}", cat=cat, status=status,
                          kind=kind, first=r.first, last=r.last, detail=detail, lines=show, boxes=boxes,
                          review=bool(boundary), source=bool(source), proposed=proposed, intro=intro, before=before))
    check(sum(totals.values()) == 35820, "reference union")
    print(totals)
    print(f"Rendering {len(proofs)} PDF excerpts for the report.", flush=True)
    with ThreadPoolExecutor(max_workers=5) as pool:
        images = list(pool.map(lambda box: clip(ppm, args.pdf, box), proofs))
    args.out.mkdir(exist_ok=True, parents=True)
    fields = ("Reference", "Book", "Comparison", "Priority", "Finding", "PDF passage", "Page first",
              "Page last", "Printed number", "Print order", "Verse through", "Editorial",
              "Reviewed boundary", "Evidence", "SWORD", "Corrección 28", "Proposed C28", "Preserve separately")
    if appendix:
        fields += ("Original C28", "Introduction heading", "Introduction title", "Introduction page")
    csv_file(args.out / "all-verses.csv", fields, all_rows)
    csv_file(args.out / "findings.csv", fields, (r for r in all_rows if r[3]))
    csv_file(args.out / "pdf-gaps.csv", ("Before", "Content", "Characters", "Beginning", "End"), gaps)
    template = (HERE / "template.html").read_text(encoding="utf-8")
    payload = dict(rows=cards, images=images, counts=totals, pdf=args.pdf.resolve().as_uri(), sha=PDF_SHA,
                   appendix=vars(appendix) if appendix else None)
    data = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).replace("<", "\\u003c")
    (args.out / "index.html").write_text(template.replace("/*DATA*/null", data), encoding="utf-8")
    print(f"Report in {args.out}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pdf", type=Path, required=True)
    parser.add_argument("--project", type=Path, default=PROJECT)
    parser.add_argument("--out", type=Path, required=True, help="New or empty report destination")
    parser.add_argument("--before", action="store_true", help="Replay the original report with the pre-correction readings")
    parser.add_argument("--poppler", type=Path, help="Folder containing pdftohtml and pdftoppm")
    args = parser.parse_args()
    if args.out.exists() and (not args.out.is_dir() or any(args.out.iterdir())):
        parser.error("--out must be a new or empty directory. Existing reports are preserved.")
    check(hashlib.sha256(args.pdf.read_bytes()).hexdigest() == PDF_SHA, "PDF SHA-256")
    folder = str(args.poppler) if args.poppler else None
    xmltool, ppm = (shutil.which(tool, path=folder) for tool in ("pdftohtml", "pdftoppm"))
    check(xmltool and ppm, "Poppler installation")
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "proof.xml"
        subprocess.run([xmltool, "-q", "-xml", "-i", "-zoom", "1", "-nomerge",
                        "-noroundcoord", str(args.pdf), str(xml)], check=True)
        report(args, xml, ppm)


if __name__ == "__main__":
    main()
