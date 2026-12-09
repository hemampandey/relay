# Relay

A distributed task queue for LLM workloads, written in Go. **Work in progress.**

Relay queues slow, failure-prone AI jobs, runs them on a pool of workers and makes sure they complete despite rate limits, transient errors, worker crashes and duplicate submissions.

## Quickstart (development)

Requires Go and Docker.

```bash
make up            # build and start everything (Postgres, Redis, API, 2 workers, mock LLM)
make test          # unit tests with the race detector
make integration   # end-to-end tests against real Postgres + Redis containers
make help          # list all targets
```

Submit a job and check on it:

```bash
curl -s -X POST localhost:8080/v1/jobs \
  -H 'X-API-Key: dev-secret-key' -H 'Content-Type: application/json' \
  -d '{"type":"llm.completion","provider":"mock","payload":{"model":"small","prompt":"Generate 5 MCQs about photosynthesis"}}'

curl -s localhost:8080/v1/jobs/<id> -H 'X-API-Key: dev-secret-key'
```

Full documentation arrives in the final phase.
