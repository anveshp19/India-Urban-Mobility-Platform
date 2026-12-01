"""Static Python-cell validation for exported Databricks notebook source files.

This checks syntax only. It never imports or executes notebook code, SQL, Spark,
or Databricks APIs. The repository's 00/04 files have a plain Markdown preamble
before the first ``# COMMAND ----------`` marker; that documentation is retained
and excluded from Python compilation.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path


NOTEBOOK_HEADER = "# Databricks notebook source"
CELL_MARKER = "# COMMAND ----------"


@dataclass(frozen=True)
class NotebookSyntaxReport:
    path: str
    code_cells_checked: int
    preamble_lines_preserved: int


class NotebookSourceError(SyntaxError):
    pass


def validate_notebook_source(source: str, filename: str = "<notebook>") -> NotebookSyntaxReport:
    lines = source.splitlines()
    if not lines or lines[0].strip() != NOTEBOOK_HEADER:
        raise NotebookSourceError(f"{filename}: missing Databricks source header.")

    markers = [index for index, line in enumerate(lines) if line.strip() == CELL_MARKER]
    if not markers:
        raise NotebookSourceError(f"{filename}: no Databricks command cell markers found.")

    first_marker = markers[0]
    preamble = lines[1:first_marker]
    markdown_preamble = any(line.lstrip().startswith("##") for line in preamble)
    if not markdown_preamble:
        try:
            compile("\n".join(preamble) + "\n", filename, "exec")
        except SyntaxError as error:
            raise NotebookSourceError(
                f"{filename}:{(error.lineno or 1) + 1}: invalid unmarked first cell: "
                f"{error.msg}"
            ) from error

    cells = []
    start = first_marker + 1
    for marker in markers[1:]:
        cells.append((start + 1, lines[start:marker]))
        start = marker + 1
    cells.append((start + 1, lines[start:]))

    for cell_number, (start_line, cell_lines) in enumerate(cells, start=1):
        cell_source = "\n".join(cell_lines) + "\n"
        try:
            compile(cell_source, filename, "exec")
        except SyntaxError as error:
            error_line = start_line + (error.lineno or 1) - 1
            raise NotebookSourceError(
                f"{filename}:{error_line}: syntax error in code cell {cell_number}: "
                f"{error.msg}"
            ) from error

    return NotebookSyntaxReport(
        path=filename,
        code_cells_checked=len(cells) + (0 if markdown_preamble else 1),
        preamble_lines_preserved=len(preamble),
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("notebooks", nargs="+", type=Path)
    args = parser.parse_args()

    failed = False
    for path in args.notebooks:
        try:
            report = validate_notebook_source(
                path.read_text(encoding="utf-8"), str(path)
            )
            print(
                f"PASS {report.path}: checked {report.code_cells_checked} Python cells; "
                f"preserved {report.preamble_lines_preserved} Markdown preamble lines"
            )
        except (OSError, NotebookSourceError) as error:
            failed = True
            print(f"FAIL {path}: {error}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
