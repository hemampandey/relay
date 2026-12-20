# Stale statistics: a benchmark flaw, kept for the record

These files come from overhead-scenario runs made BEFORE `loadtest/run.sh`
ran `ANALYZE jobs` after preloading. They are not valid before/after
numbers; they show why the benchmark had to change.

- `baseline-overhead-without-analyze.txt`: worker before the HTTP pool fix, ~7,700 jobs/s.
- `after-overhead-without-analyze.txt`: worker after the fix, ~3,400 jobs/s.
- `ab-experiment.txt`: a 2x2 experiment (worker before/after x statistics
  stale/analyzed, 3 rounds). The slow mode (~3,300 jobs/s) appeared with
  stale statistics regardless of which worker ran, and never after ANALYZE.

Cause: the benchmark empties the table with TRUNCATE, so Postgres's planner
statistics describe an empty table until autovacuum re-analyzes it, at an
unpredictable moment. Queries planned in that window are slow. Running
ANALYZE after preloading gives every run the same, accurate statistics.
