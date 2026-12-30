# Apache NiFi 1.28 Flows (VM Deployment Guide)

All 4 process groups (`ingest-ais`, `ingest-portcalls`, `ingest-weather`, `load-reference`) can be created automatically against the course VM's open NiFi REST API (`http://localhost:9443/nifi-api`).

## Quick Deploy on VM (Mateusz)

1. Ensure services are up and HDFS/Kafka/HBase are initialized:
   ```bash
   sudo bigdata-start
   bash infra/setup.sh
   ```
2. Preview topology without touching NiFi:
   ```bash
   python3 scripts/deploy_nifi.py --dry-run
   ```
3. Deploy all 4 groups and export Flow Definition JSONs:
   ```bash
   python3 scripts/deploy_nifi.py --nifi-url http://localhost:9443/nifi-api --export-dir nifi
   ```
4. Open `http://localhost:9443/nifi` (or `http://vlNN.mini.pw.edu.pl:9443/nifi`):
   - Verify Controller Services inside each group are enabled (⚡).
   - Right-click `Trigger` processors → **Run Once** to verify records flow cleanly into Kafka / HDFS with zero bulletins.
   - Start `ingest-ais` and `load-reference` first (Phase 1), then `ingest-weather` and `ingest-portcalls` (Phase 2).
   - Commit the exported `nifi/*.json` files and capture canvas screenshots for `docs/FUNCTIONAL_TESTS.md`.

## Notes on OpenSanctions CSV (`load-reference`)

OpenSanctions `maritime.csv` uses `schema` (`Vessel`) or `type` (`VESSEL`) depending on export format; `QueryRecord` in `load-reference` handles both and strips the `IMO` prefix before writing Parquet to `/lake/reference/sanctions`.
