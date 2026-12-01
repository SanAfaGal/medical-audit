"""Tests for Ghostscript compression safeguards."""

import subprocess
from pathlib import Path
from typing import Any

import fitz
import pytest

from app.core.processor import DocumentProcessor


# What Ghostscript writes when it cannot read any page of its input.
_EMPTY_PDF = (
    b"%PDF-1.4\n"
    b"1 0 obj\n<< /Type /Catalog /Pages 2 0 R >>\nendobj\n"
    b"2 0 obj\n<< /Type /Pages /Kids [] /Count 0 >>\nendobj\n"
    b"trailer\n<< /Root 1 0 R /Size 3 >>\n%%EOF\n"
)


def _make_pdf(path: Path, pages: int) -> None:
    doc = fitz.open()
    for n in range(pages):
        doc.new_page().insert_text((72, 72), f"page {n}")
    doc.save(str(path))
    doc.close()


def _make_blank_pdf(path: Path, pages: int) -> None:
    doc = fitz.open()
    for _ in range(pages):
        doc.new_page()
    doc.save(str(path))
    doc.close()


def _fake_gs(output_pages: int | str | None):
    """Build a ``subprocess.run`` stand-in that writes a PDF (or garbage) to ``-sOutputFile``."""

    def run(cmd: list[str], **_kwargs: Any) -> subprocess.CompletedProcess[bytes]:
        out = Path(next(a for a in cmd if a.startswith("-sOutputFile=")).split("=", 1)[1])
        if output_pages is None:
            out.write_bytes(b"not a pdf")
        elif output_pages == "blank":
            _make_blank_pdf(out, 3)
        elif output_pages == 0:
            out.write_bytes(_EMPTY_PDF)
        else:
            _make_pdf(out, output_pages)
        return subprocess.CompletedProcess(cmd, 0)

    return run


def test_valid_output_replaces_original(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    pdf = tmp_path / "a.pdf"
    _make_pdf(pdf, 3)
    monkeypatch.setattr(subprocess, "run", _fake_gs(3))

    assert DocumentProcessor.compress_with_ghostscript(pdf) is True
    assert fitz.open(pdf).page_count == 3
    assert not (tmp_path / "a.opt.tmp").exists()


@pytest.mark.parametrize(
    "output_pages", [None, 0, 1, "blank"], ids=["garbage", "zero-pages", "page-count-mismatch", "blank-pages"]
)
def test_bad_output_keeps_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, output_pages: int | str | None
) -> None:
    """Ghostscript exits 0 but writes an empty/short PDF when it cannot parse the input
    (e.g. HP Scan files with a circular reference): the original must survive."""
    pdf = tmp_path / "a.pdf"
    _make_pdf(pdf, 3)
    original = pdf.read_bytes()
    monkeypatch.setattr(subprocess, "run", _fake_gs(output_pages))

    assert DocumentProcessor.compress_with_ghostscript(pdf) is False
    assert pdf.read_bytes() == original
    assert not (tmp_path / "a.opt.tmp").exists()
