# Relay

A distributed task queue for LLM workloads, written in Go. **Work in progress.**

Relay queues slow, failure-prone AI jobs, runs them on a pool of workers and makes sure they complete despite rate limits, transient errors, worker crashes and duplicate submissions.

## Quickstart (development)

Requires Go and Docker.

```bash
make up        # start Postgres + Redis, apply migrations
make test      # unit tests with the race detector
make run-api   # run the API, then: curl localhost:8080/healthz
make help      # list all targets
```

Full documentation arrives in the final phase.
