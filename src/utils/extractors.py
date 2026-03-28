import csv
import json
import logging
import pdfplumber
from pathlib import Path
from docx import Document as DocxDocument

logger = logging.getLogger(__name__)

class Extractor():
    def _extract_text(self, path: Path) -> str:
        """Route file to the correct text extractor based on extension."""
        ext = path.suffix.lower()

        extractors = {
            ".txt": self._extract_txt,
            ".md": self._extract_txt,
            ".log": self._extract_txt,
            ".pdf": self._extract_pdf,
            ".docx": self._extract_docx,
            ".json": self._extract_json,
            ".csv": self._extract_csv,
        }

        extractor = extractors.get(ext, self._extract_txt)  # fallback: try plain text
        logger.info(f"Using extractor for '{ext}': {extractor.__name__}")

        try:
            return extractor(path)
        except Exception as e:
            logger.error(f"Extraction failed for {path.name} using {extractor.__name__}: {e}")
            raise ValueError(f"Could not extract text from {path.name}: {e}")

    def _extract_txt(self, path: Path) -> str:
        """Plain text, markdown, logs — read directly."""
        for encoding in ("utf-8", "latin-1", "cp1252"):
            try:
                return path.read_text(encoding=encoding)
            except UnicodeDecodeError:
                continue
        raise ValueError(f"Could not decode {path.name} with any known encoding")

    def _extract_pdf(self, path: Path) -> str:
        """PDF → extract all page text via pdfplumber."""
        pages = []
        with pdfplumber.open(str(path)) as pdf:
            for i, page in enumerate(pdf.pages):
                text = page.extract_text()
                if text:
                    pages.append(f"[Page {i + 1}]\n{text}")
        return "\n\n".join(pages)

    def _extract_docx(self, path: Path) -> str:
        """DOCX → extract all paragraph text via python-docx."""
        doc = DocxDocument(str(path))
        paragraphs = [p.text for p in doc.paragraphs if p.text.strip()]
        # Also extract text from tables
        for table in doc.tables:
            for row in table.rows:
                row_text = " | ".join(cell.text.strip() for cell in row.cells if cell.text.strip())
                if row_text:
                    paragraphs.append(row_text)
        return "\n".join(paragraphs)

    def _extract_csv(self, path: Path) -> str:
        """CSV → join all rows as readable text."""
        rows = []
        with open(path, newline="", encoding="utf-8-sig") as f:
            reader = csv.DictReader(f)
            for i, row in enumerate(reader):
                row_text = " | ".join(f"{k}: {v}" for k, v in row.items() if v)
                rows.append(f"Row {i + 1}: {row_text}")
        return "\n".join(rows)

    def _extract_json(self, path: Path) -> str:
        """JSON → pretty-print as readable string for indexing."""
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        return json.dumps(data, indent=2, ensure_ascii=False)