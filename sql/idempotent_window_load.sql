-- The write pattern that turns at-least-once execution into exactly-once
-- results: delete the chunk's window, insert the chunk's window, one
-- transaction. Re-running a crashed chunk produces identical data.
-- Mirrors bfc/demo_task.py; MERGE or partition overwrite work equally.
BEGIN;

DELETE FROM fct_events
WHERE event_date >= :window_start AND event_date < :window_end;

INSERT INTO fct_events (event_date, event_id, value)
SELECT :window_start, r.range, (hash(:window_start, r.range) % 10000) / 100.0
FROM range(1, :rows_per_day + 1) r;

COMMIT;
