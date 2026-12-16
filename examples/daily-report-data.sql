-- Synthetic metrics for the daily report tutorial.
INSERT INTO report_daily_metrics (report_date, order_count, http_requests, http_errors)
VALUES ('2026-12-14', 110, 210, 1),
       ('2026-12-15', 120, 200, 3)
ON CONFLICT (report_date) DO NOTHING;
