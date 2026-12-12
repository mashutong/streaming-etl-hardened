# Hardened Streaming Python ETL Daemon

![Architecture & Benchmark Preview](docs/preview.png)


Production reference architecture for refactoring memory-hungry, fragile ETL scripts into O(1)-memory daemons that run 24/7 on a `$5` 1 GB RAM Linux VPS.

## What This Solves
- **Eliminates OOM kills**: Streams rows lazily via Python generators and defers URL/string allocation strictly to passing candidates.
- **Kills silent "HTTP 200" data corruption**: Raises typed `FeedBlockedError` on Cloudflare/PerimeterX/DataDome HTML challenge pages or suspiciously tiny stubs instead of silently writing 0-row outputs.
- **Zero duplicate alerts**: SQLite-backed idempotency ledger ensures retries and process restarts never double-fire webhooks or notifications.

## Quick Verification
```bash
python3 -m unittest discover -s tests -v
python3 benchmark.py
```
