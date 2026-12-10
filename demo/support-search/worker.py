import argparse
import tempfile
from pathlib import Path

from pipeline import Index
from remote import ObjectStore
from sources import REGIONS, TERMS, DuckSource


def run(store, batch, region, jar, root):
    prefix = f"runs/{batch}/{region}"
    cases = store.read(f"{prefix}/input.json")
    if not cases or any(row[0] != batch or row[2] != region for row in cases):
        raise ValueError("Input rows do not match the requested partition.")
    source = DuckSource(root)
    source.initialize()
    source.land(cases)
    parquet = root / "parquet"
    parquet.mkdir()
    source.export(batch, region, parquet)
    store.upload(f"{prefix}/parquet/cases.parquet", parquet / "cases.parquet")
    index = Index(jar)
    index_path = root / "index"
    index.build(parquet, index_path)
    rows, counts = index.query(index_path, TERMS, parity=True)
    files = []
    for path in sorted(index_path.rglob("*")):
        if path.is_file():
            name = path.relative_to(index_path).as_posix()
            store.upload(f"{prefix}/index/{name}", path)
            files.append(name)
    store.write(f"{prefix}/result.json", {
        "batch": batch, "region": region, "files": files, "ids": [list(row) for row in rows], "counts": counts,
    })
    print(f"Partition {region}: exported {len(cases)} rows, {len(rows)} parity matches; result uploaded.")


def main():
    parser = argparse.ArgumentParser(description="Build one regional support-case index and upload the result.")
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--prefix", required=True)
    parser.add_argument("--batch", required=True)
    parser.add_argument("--region", choices=REGIONS, required=True)
    parser.add_argument("--jar", type=Path, required=True)
    args = parser.parse_args()
    if len(args.batch) != 12 or not all(char in "0123456789abcdef" for char in args.batch):
        parser.error("Expected a 12-character batch ID.")
    with tempfile.TemporaryDirectory() as temporary:
        run(ObjectStore(args.bucket, args.prefix), args.batch, args.region, args.jar.resolve(), Path(temporary))


if __name__ == "__main__":
    main()
