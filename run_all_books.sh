#!/bin/sh
# Sequential: one download, one import, receipt, then next. No overlap.
# Smallest first; idx 16 (aarecords__10) already done. Each shard's
# compressed input is deleted by ingest_book_shard.py only after verification.
set -u
cd "$(dirname "$0")"
for idx in 22 58 64 70 28 34 10 52 46 40 4; do
  echo "=== SHARD $idx ==="
  python3 -B -u ingest_book_shard.py "$idx" --max-db-gib 8 --reserve-gib 20 || {
    echo "STOP: shard idx $idx failed"; exit 1; }
done
echo "ALL BOOK SHARDS DONE"
