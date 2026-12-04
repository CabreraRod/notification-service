"""Record the browser half of the README demo against the running stack.

Sends a mix of traffic through the API, then films the Grafana dashboard,
the Jaeger trace of a notification that needed a retry, and the email in
Mailpit. Runs inside docker/compose's network; see docs/demo/README.md.
"""

import json
import random
import time
import urllib.parse
import urllib.request

from playwright.sync_api import sync_playwright

API = "http://api:8080"
AUTH = {"Authorization": "Bearer dev-api-key"}
RUN = str(int(time.time()))


def post(key, body):
    req = urllib.request.Request(
        f"{API}/v1/notifications", data=json.dumps(body).encode(), method="POST",
        headers={**AUTH, "Idempotency-Key": key, "Content-Type": "application/json"})
    with urllib.request.urlopen(req) as resp:
        return json.load(resp)["id"]


def webhook(mode):
    return {"channel": "webhook", "recipient": f"http://fakereceiver:8090/hook?mode={mode}",
            "payload": {"demo": RUN}}


def send_traffic(seconds=45, per_second=4):
    """A steady mix: mostly successes, some fail-once retries, a few permanent 400s."""
    n = 0
    end = time.time() + seconds
    while time.time() < end:
        for _ in range(per_second):
            p = random.random()
            mode = "400" if p < 0.05 else "fail_first%26n=1" if p < 0.20 else "ok"
            post(f"browser-demo-{RUN}-{n}", webhook(mode.replace("%26", "&")))
            n += 1
        time.sleep(1)
    post(f"browser-demo-{RUN}-email", {
        "channel": "email", "recipient": "user@example.com",
        "payload": {"subject": "Your order has shipped", "body": "Tracking number: 1Z999"}})
    print(f"sent {n} webhooks + 1 email")


def retried_trace_id():
    """The trace of a notification delivered on its second attempt (most spans)."""
    now = time.time()
    fmt = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))  # noqa: E731
    query = urllib.parse.urlencode({
        "query.service_name": "worker",
        "query.start_time_min": fmt(now - 1800),
        "query.start_time_max": fmt(now),
        "query.num_traces": 200,
    })
    with urllib.request.urlopen(f"http://jaeger:16686/api/v3/traces?{query}") as resp:
        data = json.load(resp)["result"]["resourceSpans"]
    # Search returns whole traces; count each trace's spans across services.
    spans = {}
    for rs in data:
        for ss in rs["scopeSpans"]:
            for s in ss["spans"]:
                spans[s["traceId"]] = spans.get(s["traceId"], 0) + 1
    trace_id = max(spans, key=spans.get)
    return trace_id, spans[trace_id]


def caption(page, text):
    page.evaluate("""text => {
        let el = document.getElementById('demo-caption');
        if (!el) {
            el = document.createElement('div');
            el.id = 'demo-caption';
            el.style.cssText = 'position:fixed;left:16px;bottom:16px;z-index:99999;padding:10px 16px;' +
              'background:rgba(15,23,42,.92);color:#fff;font:600 16px system-ui,sans-serif;' +
              'border-radius:8px;box-shadow:0 4px 16px rgba(0,0,0,.4);max-width:80%';
            document.body.appendChild(el);
        }
        el.textContent = text;
    }""", text)


def main():
    send_traffic()
    time.sleep(20)  # let the 10s retry tier finish and Prometheus scrape a few times
    trace_id, spans = retried_trace_id()
    print(f"trace {trace_id} with {spans} spans")

    with sync_playwright() as p:
        browser = p.chromium.launch()
        ctx = browser.new_context(viewport={"width": 1280, "height": 760},
                                  record_video_dir="/out/raw", record_video_size={"width": 1280, "height": 760})
        page = ctx.new_page()

        page.goto("http://grafana:3000/d/notification-service?orgId=1&from=now-15m&to=now&kiosk")
        page.wait_for_timeout(7000)
        caption(page, "Grafana: accepted, attempts by result, delivered vs dead, latency, backlog (live)")
        page.wait_for_timeout(9000)

        page.goto(f"http://jaeger:16686/trace/{trace_id}")
        page.wait_for_timeout(4000)
        caption(page, f"Jaeger: one notification, one trace ({spans} spans): "
                      "API → outbox relay → worker attempt 1 (500) → retry tier → attempt 2 (200)")
        page.wait_for_timeout(10000)

        page.goto("http://mailpit:8025/")
        page.wait_for_timeout(2500)
        caption(page, "Mailpit: the email channel delivered over SMTP")
        page.wait_for_timeout(2000)
        page.get_by_text("Your order has shipped").first.click()
        page.wait_for_timeout(5000)

        ctx.close()
        browser.close()


if __name__ == "__main__":
    main()
