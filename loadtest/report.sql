-- End-to-end results for one k6 run. Usage (PowerShell or bash):
--   Get-Content loadtest/report.sql | docker compose exec -T postgres psql -U notif -v run=r1
-- e2e latency = updated_at (set when the attempt completed) - created_at (accepted).
\set ON_ERROR_STOP on
\pset footer off

\echo '== status counts'
SELECT status, count(*)
FROM notifications
WHERE payload->>'run_id' = :'run'
GROUP BY status
ORDER BY status;

\echo '== end-to-end delivery (accepted -> delivered)'
SELECT
    count(*)                                                                  AS delivered,
    round((percentile_cont(0.50) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1) AS e2e_p50_ms,
    round((percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1) AS e2e_p99_ms,
    round((max(extract(epoch FROM updated_at - created_at)) * 1000)::numeric, 1)                                         AS e2e_max_ms,
    round((count(*) / nullif(extract(epoch FROM max(updated_at) - min(created_at)), 0))::numeric, 1)                     AS delivered_per_sec
FROM notifications
WHERE payload->>'run_id' = :'run' AND status = 'delivered';
