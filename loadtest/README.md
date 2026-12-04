# Load test

k6 sends `POST /v1/notifications` at a constant rate; every notification goes
to the fake receiver in `mode=ok`. Results for each run are recorded in
`loadtest/results/`.

```sh
docker compose up -d --build
docker compose --profile loadtest run --rm -e RUN_ID=r1 -e RATE=200 -e DURATION=2m k6 run /loadtest/script.js
```

k6 reports the API side (request rate, `http_req_duration` p50/p99, failures).
End-to-end delivery latency (accepted → delivered) comes from Postgres, for the
notifications of that run only:

```powershell
Get-Content loadtest/report.sql | docker compose exec -T postgres psql -U notif -v run=r1
```

Use a new `RUN_ID` for every run. Numbers depend on the machine and on the
Docker Desktop resource limits, so each results file records both.
