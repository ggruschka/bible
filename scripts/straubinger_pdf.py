"""Read the January 2024 Corrección 28 PDF in printed order with PyMuPDF."""
import hashlib
import re
import unicodedata

PDF_SHA = "f3868bbe2895e97e7e1f5e736b3553d053b250bdc409e5181f1e5843d61e1ba9"


def verify(test, message):
    if not test:
        raise ValueError(message)


def norm(text):
    # Only normalize headings. Preserve the wording of the notes.
    return "".join(c for c in unicodedata.normalize("NFKD", text).casefold() if c.isalnum())


def roman(n):
    result = ""
    for symbol, value in (("X", 10), ("IX", 9), ("V", 5), ("IV", 4), ("I", 1)):
        qty, n = divmod(n, value)
        result += symbol * qty
    return result


def extract(pdf, names):
    """Read body markers and note text in separate streams, in PDF content order."""
    import pymupdf

    verify(hashlib.sha256(pdf.read_bytes()).hexdigest() == PDF_SHA,
           "Expected the January 2024 Corrección 28 PDF")
    romans = {roman(n): n for n in range(1, 51)}
    one_chapter = {3308: "Obad", 4182: "Phlm", 4289: "2John", 4292: "3John", 4294: "Jude"}
    names = {norm(title): key for key, title in names.items()}
    names.update(salmo="Ps", capitulo="Phil")
    markers, notes = [], []
    book = chapter = verse = None
    with pymupdf.open(pdf) as doc:
        verify(len(doc) == 4381, "Unexpected PDF length")
        for page in doc:
            p = page.number + 1
            if p < 26:
                continue
            if p in one_chapter:
                book, chapter, verse = one_chapter[p], 1, None
            for block in page.get_text("dict", flags=0)["blocks"]:
                for line in block.get("lines", []):
                    for span in line["spans"]:
                        text, font = span["text"], span["font"]
                        if not text.strip():
                            continue
                        x, y = (round(t, 1) for t in span["origin"])
                        size = round(span["size"], 1)
                        # Two OT headers use larger type. Gal 5 is smaller.
                        if size in (22.1, 25.9) or text.strip() == "GÁLATAS V":
                            header = re.match(r"(.+?) (\d+|[IVX]+)\b", text.strip())
                            if header:
                                name, number = header.groups()
                                book = names[norm(name)]
                                chapter = int(number) if number.isdigit() else romans[number]
                                verse = None
                        if p == 1633 and font == "MaiandraGD-Regular" and size == 11:
                            markers.append((p, "Ps.intro"))
                        elif p == 2317 and font == "SymbolMT" and size == 14.4 and text == "*":
                            markers.append((p, "Sir.intro"))
                        elif font == "MaiandraGD-Regular" and (
                            (p < 3450 and size in (11, 9.6)) or (p >= 3450 and size == 10.9)
                        ):
                            label = re.fullmatch(r"(?:\(\d+\)\s*)?(\d+)", text.strip())
                            verse = int(label[1]) if label else None
                        elif (font == "SymbolMT" and size == 11.5) or (
                            p >= 3450 and size == 11 and text.strip() == "*"
                        ):
                            markers.append((p, f"{book}.{chapter}.{verse or '?'}"))

                        # Notes are set in Tahoma. OT asterisks are normally Symbol,
                        # including two bullets and one double asterisk. NT notes start
                        # at a fixed indent without a printed star. The heading at
                        # p. 1633 is the Latin quotation introducing the Psalms.
                        star = font == "SymbolMT" and (size == 9.1 or (size == 13.9 and text == "*"))
                        intro = font == "Tahoma" and x == 42.5 and size == 9.1
                        indent = font == "Tahoma" and x == 42.5 and size == 13.9
                        start = indent and p > 3448
                        # Reviewed unstarred OT paragraphs have no paired marker. On p. 2378
                        # the indented '9.' continues the quotation 'Isaías 3, 9.'
                        extra = (indent and p <= 3448 and p != 2378
                                 and re.match(r"^(\d+|II)[. s]", text))
                        if star or intro or start or extra:
                            notes.append(dict(page=p, end=p, marked=not extra, parts=[]))
                        if star or intro:
                            continue
                        if font == "Tahoma" or (font == "SymbolMT" and size == 13.9):
                            verify(bool(notes), f"Orphan fragment on {p}")
                            # Raised type within a line on pages 302, 617 and 2671.
                            if font == "Tahoma" and size == 9.1:
                                text = {"17": "¹⁷", "2": "²", "a": "ᵃ"}[text]
                            notes[-1]["parts"].append((p, y, text))
                            notes[-1]["end"] = p
    verify(len(markers) == sum(row["marked"] for row in notes) == 13041, "Marker count changed")
    verify(len(notes) == 13084, "Segmentation changed")
    stream = iter(markers)
    for row in notes:
        if row.pop("marked"):
            anchor_page, ref = next(stream)
            verify(row["page"] - anchor_page in (0, 1), f"Misalignment near {ref}")
        else:
            anchor_page, ref = None, None
        parts = row.pop("parts")
        lines = []
        for i, (p, y, text) in enumerate(parts):
            if i and p == parts[i-1][0] and abs(y-parts[i-1][1]) < 7:
                lines[-1] += text
            else:
                lines.append(text)
        row.update(anchor_page=anchor_page, ref=ref, text=" ".join(" ".join(lines).split()))
    return notes
