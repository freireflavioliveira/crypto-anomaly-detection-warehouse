"""Download Binance spot klines (monthly files) into the landing zone.

Idempotent: files already downloaded and verified are skipped.
"""
import argparse
import hashlib
import urllib.request
import zipfile
from pathlib import Path

BASE_URL = "https://data.binance.vision/data/spot/monthly/klines"
LANDING = Path("/home/jovyan/work/data/landing/binance/klines")


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def download(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    urllib.request.urlretrieve(url, tmp)
    tmp.replace(dest)  # only becomes the final file once fully downloaded


def extract(zip_path: Path) -> None:
    with zipfile.ZipFile(zip_path) as z:
        for member in z.namelist():
            if not (zip_path.parent / member).exists():
                z.extract(member, zip_path.parent)


def fetch_month(symbol: str, interval: str, month: str) -> None:
    name = f"{symbol}-{interval}-{month}.zip"
    url = f"{BASE_URL}/{symbol}/{interval}/{name}"
    dest = LANDING / f"symbol={symbol}" / f"interval={interval}" / name

    expected = urllib.request.urlopen(url + ".CHECKSUM").read().decode().split()[0]

    if dest.exists() and sha256(dest) == expected:
        print(f"skip  {name} (already downloaded and verified)")
    else:
        download(url, dest)
        if sha256(dest) != expected:
            dest.unlink()
            raise ValueError(f"Checksum mismatch for {name}")
        print(f"ok    {name} ({dest.stat().st_size / 1e6:.1f} MB)")

    extract(dest)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--symbol", default="BTCUSDT")
    parser.add_argument("--interval", default="1m")
    parser.add_argument("--months", nargs="+", required=True, help="e.g. 2026-09 2026-10")
    args = parser.parse_args()

    for month in args.months:
        fetch_month(args.symbol, args.interval, month)


if __name__ == "__main__":
    main()