"""Minimal incremental consumer: pulls everything newer than a saved watermark.

Mimics what your Databricks ingestion job will do (stdlib only, no installs):

    python client_example.py --base-url http://localhost:8000 --api-key dev-key-change-me

Each run appends new/changed rows to pulled/party_alternate_name.jsonl and moves the
watermark forward in watermark.json only after the rows were written.
"""
import argparse
import json
import urllib.request
from pathlib import Path


def fetch(url: str, api_key: str) -> dict:
    req = urllib.request.Request(url, headers={"X-API-Key": api_key, "X-Client-Name": "client_example"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.load(resp)


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-url", default="http://localhost:8000")
    ap.add_argument("--api-key", default="dev-key-change-me")
    ap.add_argument("--page-size", type=int, default=10)
    args = ap.parse_args()

    wm_file = Path("watermark.json")
    out_file = Path("pulled/party_alternate_name.jsonl")
    out_file.parent.mkdir(exist_ok=True)

    watermark = json.loads(wm_file.read_text())["since_seq"] if wm_file.exists() else 0
    print(f"starting from watermark since_seq={watermark}")

    total = 0
    while True:
        page = fetch(f"{args.base_url}/api/v1/party-alternate-names?since_seq={watermark}&limit={args.page_size}",
                     args.api_key)
        with out_file.open("a", encoding="utf-8") as f:
            for row in page["data"]:
                f.write(json.dumps(row) + "\n")
        total += page["count"]
        watermark = page["next_since_seq"]
        wm_file.write_text(json.dumps({"since_seq": watermark}))  # advance only after the write above
        print(f"  page: {page['count']} rows, next_since_seq={watermark}, has_more={page['has_more']}")
        if not page["has_more"]:
            break
    print(f"done: {total} new/changed rows, watermark={watermark}")


if __name__ == "__main__":
    main()
