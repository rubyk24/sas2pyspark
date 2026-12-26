"""Two real programs of the US government, on their real public files.

The Centers for Medicare & Medicaid Services publish invented claims for training (DE-SynPUF), together
with the SAS programs that read them. This script downloads both, follows the instructions written in the
programs (set the folder, keep only the calls for the files you have), converts them and compares every row.

About 11 MB from cms.gov. To keep it small, the beneficiary file for 2010 is replaced by an empty one.
"""

from __future__ import annotations

import argparse
import re
import time
import urllib.request
import zipfile
from pathlib import Path

from sas2pyspark.compiler import convert
from sas2pyspark.engine import Engine
from sas2pyspark.parser import parse
from sas2pyspark.prove import compare, load, sas_rows
from sas2pyspark.session import local_spark

SYNPUF = (
    "https://www.cms.gov/research-statistics-data-and-systems/downloadable-public-use-files/synpufs/downloads"
)
FILES = {
    "bene_sas.zip": f"{SYNPUF}/bene_sas.zip",
    "inpatient_sas.zip": "https://www.cms.gov/files/zip/de-10-inpatient-claims-sas-code.zip",
    "bene_2008.zip": f"{SYNPUF}/de1_0_2008_beneficiary_summary_file_sample_1.zip",
    "bene_2009.zip": f"{SYNPUF}/de1_0_2009_beneficiary_summary_file_sample_1.zip",
    "inpatient.zip": f"{SYNPUF}/de1_0_2008_to_2010_inpatient_claims_sample_1.zip",
}
YEAR = "DE1_0_{}_Beneficiary_Summary_File_Sample_1.csv"


def fetch(folder: Path) -> Path:
    files = folder / "files"
    files.mkdir(parents=True, exist_ok=True)
    for name, url in FILES.items():
        target = folder / name
        if not target.exists():
            print(f"downloading {name}")
            request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            with urllib.request.urlopen(request, timeout=120) as answer:
                target.write_bytes(answer.read())
        with zipfile.ZipFile(target) as z:
            z.extractall(files)
    header = (files / YEAR.format(2009)).read_text().split("\n")[0]
    (files / YEAR.format(2010)).write_text(header + "\n")
    return files


def as_instructed(source: str, files: Path) -> str:
    """What the comments in the programs ask for: the folder, and only the calls for sample 1."""
    source = source.replace("%let infilepath= ;", f"%let infilepath={files};")
    source = re.sub(r"(?im)^%desynpuf_\w+_readin\(filenumber=(?!1,)\d+,.*\)\s*$", "", source)
    return re.sub(r"(?im)^%desynpuf_\w+_combine\(.*\)\s*$", "", source)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--folder", type=Path, default=Path("data/cms"))
    files = fetch(parser.parse_args().folder).resolve()
    spark = local_spark(8)
    total = 0
    for path in sorted(files.glob("*READIN*.sas")):
        original = path.read_text(encoding="latin-1")
        whole = convert(original)
        source = as_instructed(original, files)
        converted = convert(source)
        print(
            f"\n{path.name}: {len(whole.pieces)} steps after its macros have run, {len(whole.open)} of them left open"
        )
        start = time.time()
        expected = Engine({}).run(parse(source))
        got = load(converted.code).run({})
        for name, columns in converted.tables.items():
            rows = sas_rows(expected[name], columns)
            missing, extra = compare(rows, [tuple(r) for r in got[name].collect()])
            total += len(rows)
            print(
                f"  {name}: {len(rows):,} rows, {len(columns)} columns, {len(missing) + len(extra)} differences"
            )
        print(f"  {time.time() - start:.0f} seconds")
    print(f"\n{total:,} rows compared")
    spark.stop()


if __name__ == "__main__":
    main()
