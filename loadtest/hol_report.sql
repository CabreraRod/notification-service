-- Head-of-line benchmark results for one run (see loadtest/hol.sh).
--   docker compose exec -T postgres psql -U notif -v run=<RUN_ID> < loadtest/hol_report.sql
-- e2e = updated_at (attempt completed) - created_at (accepted by the API).
\set ON_ERROR_STOP on
\pset footer off

\echo '== status by kind'
SELECT payload->>'kind' AS kind, status, count(*)
FROM notifications
WHERE payload->>'run_id' = :'run'
GROUP BY 1, 2
ORDER BY 1, 2;

\echo '== healthy traffic: accepted -> delivered'
SELECT
    count(*) AS delivered,
    round((percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1) AS e2e_p50_ms,
    round((percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1) AS e2e_p95_ms,
    round((percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1) AS e2e_p99_ms,
    round((max(extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1)                                         AS e2e_max_ms,
    -- Delivered per second, from the first acceptance to the last delivery.
    round((count(*) / nullif(extract(epoch FROM max(updated_at) - min(created_at)), 0))::numeric, 1)                     AS delivered_per_sec,
    -- Share delivered within 1 s of acceptance.
    round(100.0 * count(*) FILTER (WHERE updated_at - created_at <= interval '1 second') / nullif(count(*), 0), 1)        AS within_1s_pct
FROM notifications
WHERE payload->>'run_id' = :'run' AND payload->>'kind' = 'healthy' AND status = 'delivered';
