"""Read the Scripture text of the January 2024 Corrección 28 PDF in print order."""
from __future__ import annotations

import csv
import hashlib
import re
from dataclasses import dataclass, field
from pathlib import Path

from straubinger_pdf import PDF_SHA, norm, roman, verify

REVIEW = Path(__file__).resolve().parents[1] / "db/straubinger_c28_verses.csv"
SINGLE_CHAPTER = {3309: "Obad", 4182: "Phlm", 4289: "2John", 4292: "3John", 4294: "Jude"}
ROMAN = {roman(n): n for n in range(1, 51)}


def pdf_pages(path):
    import pymupdf

    verify(hashlib.sha256(path.read_bytes()).hexdigest() == PDF_SHA,
           "Expected the January 2024 Corrección 28 PDF")
    with pymupdf.open(path) as doc:
        verify(len(doc) == 4381, "Unexpected page count")
        for page in doc:
            spans = [
                (s["font"], round(s["size"], 1), round(s["origin"][0], 1),
                 round(s["origin"][1], 1), s["text"])
                for block in page.get_text("dict", flags=0)["blocks"]
                for line in block.get("lines", []) for s in line["spans"] if s["text"].strip()
            ]
            yield page.number + 1, spans


def chapter_heading(titles, size, text):
    if size not in (22.1, 25.9) and text != "GÁLATAS V":
        return None
    match = re.match(r"(.+?) (\d+|[IVX]+)\b", text)
    if not match:
        return None
    name, number = match.groups()
    chapter = int(number) if number.isdigit() else ROMAN[number]
    offset = 21 if text.startswith("Salmo 9 b") else 8 if text.startswith("Salmo 113 b") else 0
    return titles[norm(name)], chapter, offset


@dataclass
class Passage:
    book: str
    chapter: int
    verse: int
    label: str | None
    page: int
    parts: list = field(default_factory=list)

    def append(self, page, y, text):
        if text.strip():
            self.parts.append((page, y, text))

    def text(self):
        # A note marker can interrupt a sentence or a word on the same line.
        lines = []
        last_page, last_y = None, None
        for page, y, text in self.parts:
            # The closing quote in Num 17:5 and period in 2 Chr 7:9
            # are raised by about five points on the same line.
            if page == last_page and abs(y - last_y) < 7:
                # Whitespace-only runs between fonts are omitted by pdf_pages.
                # Lamentations splits the initials of its acrostics.
                previous = lines[-1][-1]
                if (self.book != "Lam" and text[0].isalpha()
                        and (previous.isalpha() or previous in "),")):
                    lines[-1] += " "
                lines[-1] += text
            elif lines and re.search(r"[^\W\d_]-$", lines[-1]) and text[0].isupper():
                # A hyphenated name breaks across lines.
                lines[-1] += text
            elif lines and lines[-1].endswith((" -", " —", " –")) and text[0].isalpha():
                # An opening dash ends 12 lines, including a page break
                # in Rom 11:13. Preserve its length and the space before it.
                lines[-1] += text
            else:
                lines.append(text)
            last_page, last_y = page, y
        return " ".join(" ".join(lines).split())


def read_boundaries():
    with REVIEW.open(encoding="utf-8", newline="") as file:
        changes = {}
        for page, span, action, arg, address in list(csv.reader(file))[1:]:
            book, chapter, verse = address.split(".")
            verify(action in ("split", "number"), address)
            changes[int(page), int(span)] = action, int(arg), book, int(chapter), int(verse)
    verify(len(changes) == 74, "Expected 74 reviewed verse boundaries")
    return changes


def read_passages(pages, names, *, introductions=None):
    """Separate headings, verse labels, and body text. Never read a SWORD verse."""
    titles = {norm(title): key for key, title in names.items()}
    titles.update(salmo="Ps", capitulo="Phil")
    changes = read_boundaries()
    passages = []
    section = current = None
    in_heading = False
    prefix = []

    for page, spans in pages:
        if page < 26:
            continue
        if page in SINGLE_CHAPTER:
            section = SINGLE_CHAPTER[page], 1, 0
            current = None
        for index, (font, size, x, y, text) in enumerate(spans):
            label = text.strip()
            if page == 2949 and label == "Apéndice":
                # The letter's unnumbered preface appears after Bar 5:9,
                # before the index link and the Baruc 6 chapter heading.
                verify(section == ("Bar", 5, 0) and current.verse == 9, "Unexpected appendix")
                title = spans[index + 1][4].strip()
                verify(title == "Carta de jeremías a los desterrados"
                       and spans[index + 5][4].strip() == "Volver al Indice"
                       and spans[index + 6][4].strip() == "Baruc 6", "Unexpected Baruch layout")
                paragraph = " ".join(" ".join(s[4] for s in spans[index+2:index+5]).split())
                if introductions is not None:
                    introductions.append(("Bar", 6, label, title, paragraph, page))
                section = current = None
                continue
            heading = chapter_heading(titles, size, label)
            if heading:
                section = heading
                current = None
                in_heading = False
                continue
            if label == "Volver al Indice" or size >= 27:
                # The acrostic and the division inside Matthew 4 have internal index links.
                internal = (1988 <= page <= 2013 or (page, index) == (3469, 11))
                if not internal and page not in SINGLE_CHAPTER:
                    section = None
                current = None
                continue
            if section is None or font.startswith(("Tahoma", "Cambria")):
                continue
            book, chapter, offset = section
            change = changes.pop((page, index), None)
            if change:
                action, value, key, ch, corrected = change
                verify((book, chapter) == (key, ch), f"Chapter mismatch at {page}/{index}")
                if action == "split":
                    # The numeral was omitted. Split the actual PDF string without replacing it.
                    if value:
                        verify(text[value - 1].isspace(), f"Unexpected split at {page}/{index}")
                        current.append(page, y, text[:value])
                    current = Passage(book, chapter, corrected, None, page)
                    current.append(page, y, text[value:])
                    passages.append(current)
                    continue
                verify(label == str(value), f"Unexpected printed label at {page}/{index}")

            numeral = font == "MaiandraGD-Regular" and (
                (page < 3450 and size in (11, 9.6)) or (page >= 3450 and size == 10.9)
            )
            if numeral:
                if label == '"':  # Closing speech mark in Num 17:5
                    current.append(page, y, text)
                    continue
                if label == ", 17, 18":
                    verify((book, chapter, current.verse) == ("Sir", 29, 16), "Unexpected range")
                    current.label = "16–18"
                    continue
                if label == ". 10":
                    current.append(page, y, ".")
                    label = "10"
                # Psalm 115 gives the Hebrew number in parentheses. Two other
                # labels use an uppercase i or lowercase L in place of digit 1.
                number = re.sub(r"^\(\d+\)\s*", "", label).replace("I", "1").replace("l", "1")
                verse = corrected if change else int(number) + offset
                current = Passage(book, chapter, verse, label, page)
                passages.append(current)
                in_heading = False
                if prefix:
                    current.parts.extend(prefix)
                    prefix.clear()
                continue

            # NT headings use small capitals, with the initial in the body font.
            # Seven headings end mid-verse, sharing a span with the next sentence.
            if size == 14.4 and page > 3450:
                if not in_heading and current and current.parts:
                    initial = current.parts.pop()[2].strip()
                    verify(len(initial) <= 2 and initial[-1].isupper(), f"Unexpected heading on {page}")
                in_heading = True
            if in_heading:
                if not (size == 18 and text.startswith(". ") and len(label) > 6):
                    continue
                in_heading = False
                text = text[1:]
            if size not in (18, 16.1, 14.4) and (page, index) != (2167, 10):
                continue
            # SymbolMT uses ¾ for a long horizontal stroke and ASCII '-'
            # for the minus glyph in Isa 22:25 and Ezek 20:16.
            if font == "SymbolMT" and size == 18:
                text = text.translate(str.maketrans({"¾": "—", "-": "−"}))
            # 24 OT numerals were set on the baseline, sometimes within a line.
            if page < 3450 and re.search(r"\d", text):
                before, number, text = re.split(r"(\d+)", text)
                if before.strip():
                    current.append(page, y, before)
                current = Passage(book, chapter, int(number) + offset, number, page)
                passages.append(current)
            if current is not None:
                current.append(page, y, text)
            elif book == "Ps":
                # Preserve unnumbered superscriptions and acrostic letter names.
                prefix.append((page, y, text))
            elif page < 3450 or len(label) > 2:
                raise ValueError(f"Unassigned body fragment on page {page}, span {index}")
    verify(not changes and not prefix, "Unconsumed boundary or Psalm superscription")
    return passages


def finalize(passages):
    """Return one row per text, preserving the printed order, ranges and page spans."""
    result = {}
    for item in passages:
        key = item.book, item.chapter, item.verse
        text = item.text()
        if key == ("Amos", 5, 14):
            # Approved reading of the three poetic lines on p. 3294.
            # Move the word and its semicolon together, dropping the bracket.
            printed = "tengáis y así Yahvé de los ejércitos [vida;"
            verify(item.page == 3294 and text.count(printed) == 1, "Unexpected Amos 5:14 layout")
            text = text.replace(printed, "tengáis vida; y así Yahvé de los ejércitos")
        if key in (("Mark", 9, 44), ("Mark", 9, 46)):
            verify(text == "].", key)
            continue
        if key == ("John", 18, 24) and key in result:
            verify(text == "[Va después del 13].", key)
            result[key]["editorial"] = text
            continue
        editorial = None
        if key in (("Mark", 9, 43), ("Mark", 9, 45)):
            verify(text.endswith("["), key)
            text = text[:-1].rstrip()
            editorial = f"[{item.verse + 1}]."
        if key == ("Acts", 8, 36):
            verify(text.endswith("[37]"), key)
            text, editorial = text[:-4].rstrip(), "[37]"
        # Move the opening bracket across the following superscript numeral.
        if key in (("John", 5, 3), ("John", 18, 13), ("Rom", 16, 23)):
            verify(text.endswith("["), key)
            text = text[:-1].rstrip()
        if key in (("John", 5, 4), ("John", 18, 24), ("Rom", 16, 24)):
            text = "[" + text
        verify(key not in result and text and "*" not in text, (key, item.page))
        result[key] = dict(text=text, sequence=len(result) + 1,
                           page_start=min(item.page, item.parts[0][0]), page_end=item.parts[-1][0],
                           printed_label=item.label, verse_end=18 if item.label == "16–18" else None,
                           editorial=editorial)
    return result
