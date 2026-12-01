"""Batch Ghostscript compression for PDF documents."""

import logging
import os
import subprocess
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from app.core.reader import DocumentReader


logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Ghostscript constants
# ---------------------------------------------------------------------------

_GS_COMPAT_LEVEL: str = "1.4"
_GS_DEFAULT_QUALITY: str = "ebook"
_GHOSTSCRIPT_WIN: str = "gswin64c"
_GHOSTSCRIPT_UNIX: str = "gs"


class DocumentProcessor:
    """Orchestrates mass compression operations on PDF files."""

    @staticmethod
    def is_ghostscript_compressed(file_path: Path) -> bool:
        """Return True if the PDF was already processed by Ghostscript.

        Ghostscript always writes its name into the /Producer metadata field.
        Reading metadata with fitz is fast (~1 ms/file) and avoids re-compressing.
        """
        try:
            import fitz

            with fitz.open(file_path) as doc:
                producer = (doc.metadata.get("producer") or "").lower()
            return "ghostscript" in producer
        except Exception:  # noqa: BLE001 - best-effort metadata probe; unreadable means "not compressed"
            return False

    @staticmethod
    def _page_count(file_path: Path) -> int | None:
        """Pages of a PDF, or None if it cannot be opened as one."""
        import fitz

        try:
            with fitz.open(file_path) as doc:
                return doc.page_count if doc.is_pdf else None
        except Exception:  # noqa: BLE001 - fitz raises many types on corrupt files; any failure = unreadable
            return None

    @staticmethod
    def compress_with_ghostscript(file_path: Path, quality: str = _GS_DEFAULT_QUALITY) -> bool:
        """Compress a PDF using Ghostscript.

        Ghostscript exits 0 even when it cannot parse the input (e.g. HP Scan files with a circular
        indirect reference): it then writes an empty PDF (no pages, or blank pages). The output replaces
        the original only if it opens, keeps the page count, and is not blank when the original had
        content; otherwise the original is left untouched.
        """
        temp = file_path.with_suffix(".opt.tmp")
        gs = _GHOSTSCRIPT_WIN if os.name == "nt" else _GHOSTSCRIPT_UNIX
        cmd = [
            gs,
            "-sDEVICE=pdfwrite",
            f"-dCompatibilityLevel={_GS_COMPAT_LEVEL}",
            f"-dPDFSETTINGS=/{quality}",
            "-dNOPAUSE",
            "-dQUIET",
            "-dBATCH",
            f"-sOutputFile={temp}",
            str(file_path),
        ]
        try:
            expected_pages = DocumentProcessor._page_count(file_path)
            had_content = not DocumentReader.is_blank(file_path)
            subprocess.run(cmd, check=True, capture_output=True, timeout=120)
            if (
                expected_pages is None
                or DocumentProcessor._page_count(temp) != expected_pages
                or (had_content and DocumentReader.is_blank(temp))
            ):
                logger.error("Ghostscript produced an invalid output for %s; original kept", file_path.name)
                temp.unlink(missing_ok=True)
                return False
            temp.replace(file_path)
            return True
        except FileNotFoundError:
            logger.error(
                "Ghostscript (%s) not found in PATH — install it or add it to your system PATH",
                gs,
            )
            return False
        except subprocess.TimeoutExpired:
            logger.error("Ghostscript timed out for %s", file_path.name)
            if temp.exists():
                temp.unlink()
            return False
        except subprocess.CalledProcessError as exc:
            logger.error("Ghostscript compression failed for %s: %s", file_path.name, exc)
            if temp.exists():
                temp.unlink()
            return False

    @classmethod
    def batch_compress(
        cls,
        files: list[Path],
        quality: str = _GS_DEFAULT_QUALITY,
        max_workers: int | None = None,
    ) -> dict[str, int]:
        """Compress PDFs in parallel using Ghostscript.

        max_workers defaults to cpu_count (each GS call occupies ~1 core).
        Returns dict with keys: success, failed, bytes_before, bytes_after.
        """
        workers = max_workers or max(os.cpu_count() or 4, 4)
        results: dict[str, int] = {"success": 0, "failed": 0, "bytes_before": 0, "bytes_after": 0}

        def _compress_one(f: Path) -> tuple[str, int, int]:
            orig = f.stat().st_size
            ok = cls.compress_with_ghostscript(f, quality)
            if not ok:
                return "failed", orig, orig
            return "success", orig, f.stat().st_size

        with ThreadPoolExecutor(max_workers=workers) as pool:
            futures = {pool.submit(_compress_one, f): f for f in files}
            for future in as_completed(futures):
                status, before, after = future.result()
                results[status] += 1
                results["bytes_before"] += before
                results["bytes_after"] += after

        return results
