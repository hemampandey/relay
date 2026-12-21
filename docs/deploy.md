# Deploying Relay

Relay deploys as a set of containers on **any Linux server with Docker**. No
cloud-specific services are needed, so it runs the same on a free-tier VM, a
student-credit VM, a university server or a machine at home.

## How it works

```mermaid
flowchart LR
    dev[Push to main] --> ci[CI: lint, unit and integration tests]
    ci --> img[Build 4 images, push to ghcr.io tagged with the commit SHA]
    img --> dep{DEPLOY_HOST secret set?}
    dep -- no --> skip[Skip deploy, pipeline stays green]
    dep -- yes --> ssh[SSH to server: copy Compose file, configs and migrations]
    ssh --> roll[docker compose pull, migrate up, up -d]
    roll --> smoke[Smoke test: GET /readyz]
```

- **Images** are built by [`.github/workflows/ci.yml`](../.github/workflows/ci.yml)
  on every push and pull request. On `main` they are pushed to GitHub Container
  Registry as `ghcr.io/<owner>/relay-{api,worker,scheduler,mockllm}`, tagged
  with the commit SHA and `latest`. GHCR is free for public repositories.
- **The server** runs [`deploy/docker-compose.prod.yml`](../deploy/docker-compose.prod.yml),
  which pulls those images (it builds nothing) and reads secrets from
  `deploy/.env` on the server.
- **Deploying** is automatic after you add four repository secrets (below).
  Until then the deploy job just prints a notice and succeeds.

### Production vs development Compose

| | `docker-compose.yml` (dev) | `docker-compose.prod.yml` |
|---|---|---|
| Images | built from source | pulled from GHCR, pinned to a commit SHA |
| Secrets | defaults like `relay` / `dev-secret-key` | required; Compose refuses to start without them |
| Reachable from outside | everything (Postgres, Redis, Prometheus, mock) | only the API (8080) and Grafana (3000) |
| Grafana | anonymous viewing | login required |
| Restarts | none | `restart: unless-stopped` |

## One-time server setup

Any Ubuntu/Debian server with about 2 GB of RAM is enough for a demo.

1. **Install Docker** (Engine and the Compose plugin), following Docker's
   official instructions for your distribution, and add the deploy user to
   the `docker` group.
2. **Create the secrets file** at `~/relay/deploy/.env`, based on
   [`deploy/.env.prod.example`](../deploy/.env.prod.example). Use long random
   values, e.g. `openssl rand -base64 24`. Never commit this file.
3. **Let the server pull images.** New GHCR packages are private by default.
   Either make the four `relay-*` packages public (GitHub → your profile →
   Packages → package settings → visibility), or log the server in once with
   a personal access token that has only the `read:packages` scope:
   `docker login ghcr.io -u <github-user>`.
4. **Open the firewall** for ports 8080 (API) and 3000 (Grafana) only.
   Never expose 5432 (Postgres) or 6379 (Redis).

## Repository secrets

Add these in GitHub → repository Settings → Secrets and variables → Actions:

| Secret | Value |
|---|---|
| `DEPLOY_HOST` | the server's public IP or hostname |
| `DEPLOY_USER` | the SSH user (must be in the `docker` group) |
| `DEPLOY_SSH_KEY` | a private key whose public half is in that user's `~/.ssh/authorized_keys`. Create a dedicated key for deploys only: `ssh-keygen -t ed25519 -f relay-deploy` |
| `DEPLOY_KNOWN_HOSTS` | output of `ssh-keyscan <host>`, run once from a machine you trust. Pinning the host key stops an attacker from impersonating the server |

The next push to `main` deploys. To deploy by hand from the server instead:

```bash
cd ~/relay && RELAY_VERSION=<commit-sha> docker compose -f deploy/docker-compose.prod.yml pull
```

```bash
cd ~/relay && docker compose -f deploy/docker-compose.prod.yml run --rm migrate up
```

```bash
cd ~/relay && RELAY_VERSION=<commit-sha> docker compose -f deploy/docker-compose.prod.yml up -d
```

**Rolling back** is the same command with an older commit SHA, since every
image stays in GHCR under its SHA. (Migrations only move forward, so a
rollback across a migration needs `migrate down` first.)

## Without a server: a temporary public URL

To show the stack from your own laptop during a demo, run it locally
(`make up`) and expose only the API through a tunnelling tool such as
Cloudflare Tunnel or ngrok. Stop the tunnel when the demo ends. Use
production-style secrets for anything reachable from the internet.

## Costs and teardown

The pipeline itself costs nothing for a public repository (GitHub Actions
minutes and GHCR storage are free for public repos). The only cost is the
server you choose. To tear everything down:

```bash
cd ~/relay && docker compose -f deploy/docker-compose.prod.yml down -v
```

Then delete the VM in your provider's console, so it stops billing, and
remove the `DEPLOY_*` repository secrets.

## Not implemented: managed cloud services

The original plan included an optional Terraform setup for AWS (ECS Fargate,
ElastiCache, RDS). It was not built: there was no AWS account available, and
those services have no lasting free tier. The architecture doesn't depend on
them: swapping the Compose Postgres and Redis for managed ones only changes
`RELAY_DATABASE_URL` and `RELAY_REDIS_ADDR`.
