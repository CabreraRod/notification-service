# Demo recordings

Both clips are recorded against the real `docker compose up` stack: every request,
status and number on screen comes from the running services.

| Clip | What it shows |
|---|---|
| `out/demo.gif` / `out/demo.mp4` (terminal, ~100 s) | Idempotent submit (202 → 200 replay → 422), a retry through the 10 s tier, a permanent 400 going dead, the worker killed with SIGKILL while 300 notifications are accepted (all delivered after restart, 0 lost), an email |
| `out/dashboards.gif` / `out/dashboards.mp4` (browser, ~43 s) | The Grafana dashboard under mixed traffic, the Jaeger trace of a notification delivered on its second attempt, the Mailpit inbox |

## Re-record

```sh
docker compose down -v && docker compose up -d --build      # fresh stack: the demo reuses idempotency keys

# Terminal clip (VHS). Needs the Docker socket to kill/start the worker.
docker build -t notif-demo-vhs docs/demo
docker run --rm -w /demo --network notificationservice_default \
  -v "$PWD/docs/demo:/demo" -v /var/run/docker.sock:/var/run/docker.sock \
  notif-demo-vhs demo.tape

# Browser clip (Playwright). Sends ~45 s of traffic first, then records.
docker build -t notif-demo-browser docs/demo/browser
docker run --rm --network notificationservice_default \
  -v "$PWD/docs/demo/browser:/app" -v "$PWD/docs/demo/out:/out" \
  notif-demo-browser python /app/record.py
# Convert the recorded .webm (out/raw/) with ffmpeg, e.g. inside notif-demo-vhs.
```

`demo.tape` drives the terminal; `helpers.sh` holds the small curl/jq functions it
types (`notify`, `status`, `follow`, `burst`, `settle`, `stats`, `email`).
The network name assumes the project folder is named `NotificationService`.
