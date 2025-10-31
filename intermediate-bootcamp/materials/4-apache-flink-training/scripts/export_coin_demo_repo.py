#!/usr/bin/env python3
"""Export the local CoinGecko Kafka/Flink demo into a standalone repository.

This helper copies the minimal set of files that back the offline-friendly
CoinGecko pipeline into a destination directory so you can initialise a fresh
Git repository (for example, a private repo in another hosting provider).
"""

from __future__ import annotations

import argparse
import shutil
import sys
from pathlib import Path
import textwrap

REPO_README = """\
# Kafka / Flink CoinGecko Tutorial

This repository was generated from the DataExpert.io data engineering bootcamp
materials. It contains a self-contained demo that simulates a Kafka producer and
Flink-like aggregation job locally. The pipeline can fetch live cryptocurrency
prices from the free CoinGecko API or fall back to deterministic sample data
when offline.

## Getting started

```bash
python -m venv .venv
source .venv/bin/activate  # On Windows use `.venv\\Scripts\\activate`
pip install -r requirements.txt
python src/job/run_local_coin_pipeline.py
```

By default the script tracks Bitcoin, Ethereum, and Solana in USD. You can pass
any CoinGecko asset identifiers and a fiat currency at runtime:

```bash
python src/job/run_local_coin_pipeline.py cardano polkadot --currency eur
```

Refer to `kafka/coin_gecko_producer.py` for additional configuration options and
`flink/local_coin_gecko_job.py` for the aggregation logic.
"""

FILE_MAP = {
    "flink/local_coin_gecko_job.py": "flink/local_coin_gecko_job.py",
    "kafka/coin_gecko_producer.py": "kafka/coin_gecko_producer.py",
    "kafka/local_broker.py": "kafka/local_broker.py",
    "requirements.txt": "requirements.txt",
    "src/job/run_local_coin_pipeline.py": "src/job/run_local_coin_pipeline.py",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Copy the local CoinGecko Kafka/Flink demo into a destination folder "
            "so you can create a dedicated repository."
        )
    )
    parser.add_argument(
        "destination",
        type=Path,
        help=(
            "Directory to populate with the tutorial files. The directory is "
            "created if it does not exist."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help=(
            "Allow exporting into a non-empty directory by overwriting files. "
            "By default the destination must be empty."
        ),
    )
    return parser.parse_args()


def ensure_destination(destination: Path, force: bool) -> None:
    if destination.exists():
        if not destination.is_dir():
            raise SystemExit(f"Destination {destination} exists and is not a directory")
        if not force and any(destination.iterdir()):
            raise SystemExit(
                "Destination directory is not empty. Use --force to overwrite existing files."
            )
    else:
        destination.mkdir(parents=True, exist_ok=True)


def repository_root() -> Path:
    return Path(__file__).resolve().parents[1]


def copy_files(dest_root: Path) -> None:
    source_root = repository_root()
    for source_rel, dest_rel in FILE_MAP.items():
        source_path = source_root / source_rel
        if not source_path.exists():
            raise SystemExit(f"Missing source file: {source_path}")
        destination_path = dest_root / dest_rel
        destination_path.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(source_path, destination_path)


def write_readme(dest_root: Path) -> None:
    readme_path = dest_root / "README.md"
    readme_path.write_text(textwrap.dedent(REPO_README).strip() + "\n", encoding="utf-8")


def main() -> None:
    args = parse_args()
    ensure_destination(args.destination, args.force)
    copy_files(args.destination)
    write_readme(args.destination)
    print(
        "Export complete. Initialise a git repository in"
        f" {args.destination.resolve()} and push it to your preferred remote."
    )


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(130)
