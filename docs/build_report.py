"""Render REPORT.md into a clean, styled REPORT.pdf.

A small, dependency-light Markdown-to-PDF converter using reportlab. It handles
the subset of Markdown used in REPORT.md: H1/H2 headings, paragraphs, bullet and
numbered lists, fenced code blocks, horizontal rules, and inline bold / `code`.

Usage:
    pip install reportlab
    python build_report.py
"""
import html
import os
import re

from reportlab.lib.enums import TA_LEFT
from reportlab.lib.pagesizes import LETTER
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.lib.colors import HexColor
from reportlab.platypus import (
    ListFlowable,
    ListItem,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    HRFlowable,
)

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, "REPORT.md")
OUT = os.path.join(HERE, "REPORT.pdf")

ACCENT = HexColor("#123f39")
CODE_BG = HexColor("#f4f5f7")


def styles():
    ss = getSampleStyleSheet()
    ss.add(ParagraphStyle("Body", parent=ss["Normal"], fontSize=10.5,
                          leading=15, spaceAfter=8, alignment=TA_LEFT))
    ss.add(ParagraphStyle("H1x", parent=ss["Title"], fontSize=22, leading=26,
                          textColor=ACCENT, spaceAfter=6))
    ss.add(ParagraphStyle("H2x", parent=ss["Heading2"], fontSize=14, leading=18,
                          textColor=ACCENT, spaceBefore=12, spaceAfter=6))
    ss.add(ParagraphStyle("CodeBlock", parent=ss["Code"], fontSize=8.5, leading=11,
                          backColor=CODE_BG, borderPadding=6, leftIndent=4))
    ss.add(ParagraphStyle("BulletItem", parent=ss["Normal"], fontSize=10.5,
                          leading=15))
    return ss


def inline(text):
    """Escape XML then re-apply bold and inline-code markup for reportlab."""
    text = html.escape(text)
    text = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", text)
    text = re.sub(r"`(.+?)`", r'<font face="Courier">\1</font>', text)
    return text


def parse(md, ss):
    flow = []
    lines = md.split("\n")
    i = 0
    while i < len(lines):
        line = lines[i]

        # fenced code block
        if line.strip().startswith("```"):
            i += 1
            buf = []
            while i < len(lines) and not lines[i].strip().startswith("```"):
                buf.append(lines[i])
                i += 1
            i += 1
            flow.append(Preformatted("\n".join(buf), ss["CodeBlock"]))
            flow.append(Spacer(1, 6))
            continue

        # horizontal rule
        if line.strip() == "---":
            flow.append(Spacer(1, 4))
            flow.append(HRFlowable(width="100%", color=HexColor("#cccccc")))
            flow.append(Spacer(1, 6))
            i += 1
            continue

        # headings
        if line.startswith("# "):
            flow.append(Paragraph(inline(line[2:]), ss["H1x"]))
            i += 1
            continue
        if line.startswith("## "):
            flow.append(Paragraph(inline(line[3:]), ss["H2x"]))
            i += 1
            continue

        # lists (collect a contiguous block)
        if re.match(r"^\s*[-*] ", line) or re.match(r"^\s*\d+\. ", line):
            items = []
            ordered = bool(re.match(r"^\s*\d+\. ", line))
            while i < len(lines) and (
                re.match(r"^\s*[-*] ", lines[i]) or re.match(r"^\s*\d+\. ", lines[i])
            ):
                content = re.sub(r"^\s*(?:[-*]|\d+\.)\s+", "", lines[i])
                items.append(ListItem(Paragraph(inline(content), ss["BulletItem"]),
                                      leftIndent=14))
                i += 1
            flow.append(ListFlowable(
                items,
                bulletType="1" if ordered else "bullet",
                start="1" if ordered else None,
            ))
            flow.append(Spacer(1, 6))
            continue

        # blank line
        if not line.strip():
            i += 1
            continue

        # paragraph (gather until blank / block boundary)
        buf = [line]
        i += 1
        while i < len(lines) and lines[i].strip() and not (
            lines[i].startswith("#")
            or lines[i].strip().startswith("```")
            or lines[i].strip() == "---"
            or re.match(r"^\s*[-*] ", lines[i])
            or re.match(r"^\s*\d+\. ", lines[i])
        ):
            buf.append(lines[i])
            i += 1
        flow.append(Paragraph(inline(" ".join(buf)), ss["Body"]))

    return flow


def main():
    with open(SRC, "r", encoding="utf-8") as fh:
        md = fh.read()
    ss = styles()
    doc = SimpleDocTemplate(
        OUT, pagesize=LETTER,
        leftMargin=0.9 * inch, rightMargin=0.9 * inch,
        topMargin=0.9 * inch, bottomMargin=0.9 * inch,
        title="StreamScope - Technical Report",
        author="Dmitri De Freitas",
    )
    doc.build(parse(md, ss))
    print(f"wrote {OUT}")


if __name__ == "__main__":
    main()
