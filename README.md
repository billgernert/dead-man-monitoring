# Dead-man monitoring

Exported from AutomationLab on 2026-08-27

[Read the matching project story](https://billgernert.com/dead-man-monitoring/).

AutomationLab records when scheduled work really completes, then sends the age of that completion to
a separate monitoring system. This curated repository publishes the fail-soft producer boundary, age
calculation, missing-heartbeat sentinel, source isolation, and receiver-side alert distinction. The
live database, scheduler, mailer, monitoring endpoint, and credentials remain private. This generated
repository is overwritten by the next reviewed export.

## Why two alarms matter

A high completion age means the scheduled work stopped finishing. A missing monitoring sample means
the sender that reports completion age stopped running. Treating those as separate states keeps a
broken observer from looking like healthy work.

The producer writes its heartbeat only after the primary delivery succeeds. A heartbeat write failure
is reported, but it does not turn a delivered report into a failed delivery. The sender handles each
source independently, publishes a deliberately stale sentinel when no completion exists, refuses a
future timestamp, and exits unhealthy after any read or publish failure. Healthy sources still publish
when another source cannot be read.

## Code map

- `src/dead_man_monitoring/heartbeat.py` contains the producer boundary, sender loop, completion-age
  states, and receiver alert decision.
- `examples/policy.json` shows sanitized daily-work and sender-silence thresholds.
- `tests/test_heartbeat.py` covers fresh, stale, absent, future, read-failure, publish-failure,
  fail-soft producer, and distinct receiver alarms.

## Run the tests

```text
PYTHONPATH=src python -m unittest discover -s tests -v
```

## Limits

This slice stops at interfaces for durable storage and monitoring publication. It does not include the
live Jenkins schedule, PostgreSQL schema, Zabbix transport, alert delivery, or an external observer for
a complete site outage. The monitoring machine still needs an observer outside the site.

Licensed under the Apache License, Version 2.0. See `LICENSE`.
