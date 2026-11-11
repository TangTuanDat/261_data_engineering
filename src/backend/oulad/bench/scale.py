"""Build the scaled copies of the raw CSVs for the batch benchmark (report result.tex).

Smaller scales keep a sample of students with all of their rows; a student is kept
when a hash of id_student falls under the percentage. Larger scales repeat every
student-level table k times, adding copy * ID_OFFSET to id_student so that keys stay
unique (checks C3, C4). courses, assessments, and vle are copied unchanged.

Values are read and written as text, so '?' markers reach Bronze as in the source.

Run: python3 -m oulad.bench.scale [10 25 50 2x 4x]
"""

import argparse
import shutil
from pathlib import Path

import duckdb

from oulad.config import settings
from oulad.schemas import SOURCES

BENCH_DIR = Path(settings.lakehouse_dir) / "_bench"
# Larger than the largest id_student in OULAD (2,716,795).
ID_OFFSET = 10_000_000
STUDENT_TABLES = ("studentInfo", "studentRegistration", "studentAssessment", "studentVle")


def raw_dir(scale: str) -> Path:
    """Directory holding the CSVs of a scale; 100 is the original dataset."""
    return Path(settings.raw_dir) if scale == "100" else BENCH_DIR / "raw" / scale


def build(scale: str) -> None:
    out = raw_dir(scale)
    out.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect()
    for name, columns in SOURCES.items():
        src = f"{settings.raw_dir}/{name}.csv"
        if name not in STUDENT_TABLES:
            shutil.copyfile(src, out / f"{name}.csv")
            continue
        rel = f"read_csv('{src}', header = true, all_varchar = true)"
        cols = ", ".join(columns)
        if scale.endswith("x"):
            copies = int(scale[:-1])
            shifted = ", ".join(
                f"CAST(CAST(id_student AS INTEGER) + k * {ID_OFFSET} AS VARCHAR) AS id_student" if c == "id_student" else c
                for c in columns
            )
            query = f"SELECT {shifted} FROM {rel}, range({copies}) AS r(k)"
        else:
            query = f"SELECT {cols} FROM {rel} WHERE hash(id_student) % 100 < {int(scale)}"
        con.execute(f"COPY ({query}) TO '{out / name}.csv' (HEADER, QUOTE '\"', FORCE_QUOTE *)")
        n = con.execute(f"SELECT count(*) FROM read_csv('{out / name}.csv', header = true, all_varchar = true)").fetchone()[0]
        print(f"{scale} {name}: {n} rows", flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("scales", nargs="*", default=["10", "25", "50", "2x", "4x"])
    for scale in parser.parse_args().scales:
        build(scale)


if __name__ == "__main__":
    main()
