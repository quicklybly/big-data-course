import hashlib
import urllib.request
from pathlib import Path

URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-01.parquet"
SHA256 = "c4d59da7bbc8abaeeeb1727947ee93d9891a71acb42854bd80db1571b2030510"
RAW = Path(__file__).parent / "data" / "yellow_tripdata_2024-01.parquet"


def sha256(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def main() -> None:
    if not RAW.exists():
        RAW.parent.mkdir(parents=True, exist_ok=True)
        tmp = RAW.with_suffix(".part")
        print(f"Downloading {URL}")
        urllib.request.urlretrieve(URL, tmp)
        tmp.rename(RAW)
    actual = sha256(RAW)
    if actual != SHA256:
        raise SystemExit(f"Checksum mismatch for {RAW}: {actual}, expected {SHA256}")
    print(f"OK: {RAW} ({RAW.stat().st_size / 1e6:.1f} MB)")


if __name__ == "__main__":
    main()
