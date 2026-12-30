#!/usr/bin/env bash
# Verifies that the project's data sources are reachable and prints basic counts.
# Usage: bash scripts/check_sources.sh
set -u
UA="Digitraffic-User: pw-mini-bigdata-project"
DT="https://meri.digitraffic.fi"
YESTERDAY=$(python3 -c "import datetime as d;print((d.date.today()-d.timedelta(days=1)).isoformat())")

probe() { # name url [header]
  local name=$1 url=$2 hdr=${3:-}
  local code
  if [[ -n $hdr ]]; then code=$(curl -s -m 30 --compressed -H "$hdr" -o /tmp/probe.$$ -w '%{http_code}' "$url")
  else code=$(curl -s -m 30 --compressed -L -o /tmp/probe.$$ -w '%{http_code}' "$url"); fi
  printf '%-34s HTTP %s  %s\n' "$name" "$code" "$(du -h /tmp/probe.$$ | cut -f1)"
}

probe "S1 AIS locations" "$DT/api/ais/v1/locations" "$UA"
python3 -I -c "
import json;f=json.load(open('/tmp/probe.$$'))['features']
g=[x for x in f if 59<x['geometry']['coordinates'][1]<61 and 22<x['geometry']['coordinates'][0]<30.5]
print('   vessels', len(f), '| Gulf of Finland', len(g), '| moving', sum(1 for x in g if (x['properties'].get('sog') or 0) > 0.5))"

probe "S1 AIS vessels" "$DT/api/ais/v1/vessels" "$UA"
python3 -I -c "import json;print('   vessel records', len(json.load(open('/tmp/probe.$$'))))"

probe "S2 port calls ($YESTERDAY)" "$DT/api/port-call/v1/port-calls?date=$YESTERDAY" "$UA"
python3 -I -c "import json;print('   port calls', len(json.load(open('/tmp/probe.$$'))['portCalls']))"

probe "S3 winter navigation" "$DT/api/winter-navigation/v2/locations" "$UA"

probe "W1 Open-Meteo forecast" "https://api.open-meteo.com/v1/forecast?latitude=60.15&longitude=24.95&hourly=wind_speed_10m,wind_gusts_10m,precipitation,rain,snowfall,visibility&forecast_days=1"
probe "W1 Open-Meteo archive" "https://archive-api.open-meteo.com/v1/archive?latitude=60.15&longitude=24.95&start_date=2025-01-01&end_date=2025-12-31&hourly=wind_speed_10m,precipitation"
python3 -I -c "import json;print('   archive hours', len(json.load(open('/tmp/probe.$$'))['hourly']['time']))"
probe "W1 Open-Meteo marine" "https://marine-api.open-meteo.com/v1/marine?latitude=59.9&longitude=24.9&hourly=wave_height&forecast_days=1"

probe "R1 OpenSanctions maritime" "https://data.opensanctions.org/datasets/latest/maritime/maritime.csv"
python3 -I -c "
import csv;r=list(csv.DictReader(open('/tmp/probe.$$')))
print('   rows', len(r), '| vessels', sum(1 for x in r if x['type']=='VESSEL'))"

rm -f /tmp/probe.$$
echo "S4 aisstream.io: run 'uv run --no-project --with websockets python scripts/test_aisstream.py' (needs AISSTREAM_API_KEY in .env)"
