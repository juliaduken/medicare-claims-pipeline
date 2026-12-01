"""Download CMS DE-SynPUF zips for one or more samples and record SHA-256 checksums.

Databricks Free Edition blocks outbound internet, so run this on your own machine,
then upload the unzipped CSVs to /Volumes/medicare/bronze/raw/sample_<n>/unzipped.

    python scripts/download.py --samples 1 2 --out data/raw

Files already present are skipped (their checksums are still recorded), so reruns are cheap.
Writes <out>/SHA256SUMS.txt; compare it across machines to confirm identical inputs.

Known CMS issue: the Sample 1 page links its 2010 beneficiary file to Sample 20, so
that one file may 404. Download it manually from the CMS site if needed.
"""

from __future__ import annotations

import argparse
import hashlib
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

CMS = "https://www.cms.gov/Research-Statistics-Data-and-Systems/Downloadable-Public-Use-Files/SynPUFs/Downloads"
CMS_FILES = "https://downloads.cms.gov/files"
# The 2010 beneficiary files live under a different path on cms.gov.
CMS_ALT = "https://www.cms.gov/research-statistics-data-and-systems/statistics-trends-and-reports/synpufs/downloads"
# The 2010 beneficiary files live under a different path on cms.gov.
CMS_ALT = "https://www.cms.gov/research-statistics-data-and-systems/statistics-trends-and-reports/synpufs/downloads"


def urls(sample: int) -> list[str]:
    """The 8 zip URLs for one DE-SynPUF sample."""
    s = sample
    return [
        *(f"{CMS}/DE1_0_{y}_Beneficiary_Summary_File_Sample_{s}.zip" for y in (2008, 2009, 2010)),
        f"{CMS}/DE1_0_2008_to_2010_Inpatient_Claims_Sample_{s}.zip",
        f"{CMS}/DE1_0_2008_to_2010_Outpatient_Claims_Sample_{s}.zip",
        f"{CMS_FILES}/DE1_0_2008_to_2010_Carrier_Claims_Sample_{s}A.zip",
        f"{CMS_FILES}/DE1_0_2008_to_2010_Carrier_Claims_Sample_{s}B.zip",
        f"{CMS_FILES}/DE1_0_2008_to_2010_Prescription_Drug_Events_Sample_{s}.zip",
    ]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def fetch(url: str, dest: Path) -> None:
    """Download to dest via a .part file, so an interrupted download is never kept.

    CMS spreads the zips across several hosts and paths, so each file is tried on all of them.
    """
    if dest.exists():
        print(f"skip  {dest.name} (already downloaded)")
        return
    tmp = dest.with_suffix(".part")
    for candidate in (
        url,
        f"{CMS_FILES}/{dest.name}",
        f"{CMS}/{dest.name}",
        f"{CMS_ALT}/{dest.name.lower()}",
        f"{CMS.lower()}/{dest.name.lower()}",
    ):
        try:
            with urllib.request.urlopen(candidate, timeout=120) as r, open(tmp, "wb") as f:
                print(f"get   {dest.name}  <- {candidate.split('/')[2]}")
                while chunk := r.read(1 << 20):
                    f.write(chunk)
            tmp.rename(dest)
            return
        except urllib.error.HTTPError as e:
            if e.code != 404:
                raise
    raise FileNotFoundError(f"{dest.name} not found on any known CMS path")


def main() -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--samples", type=int, nargs="+", default=[1])
    p.add_argument("--out", type=Path, default=Path("data/raw"))
    p.add_argument("--no-unzip", action="store_true")
    args = p.parse_args()

    sums = []
    for s in args.samples:
        zips_dir = args.out / f"sample_{s}" / "zips"
        csv_dir = args.out / f"sample_{s}" / "unzipped"
        zips_dir.mkdir(parents=True, exist_ok=True)
        for url in urls(s):
            dest = zips_dir / url.rsplit("/", 1)[1]
            fetch(url, dest)
            sums.append(f"{sha256(dest)}  sample_{s}/zips/{dest.name}")
            if not args.no_unzip:
                with zipfile.ZipFile(dest) as z:
                    z.extractall(csv_dir)

    manifest = args.out / "SHA256SUMS.txt"
    manifest.write_text("\n".join(sums) + "\n")
    print(f"wrote {manifest} ({len(sums)} files)")


if __name__ == "__main__":
    main()
