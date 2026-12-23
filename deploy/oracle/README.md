# Public demo on Oracle Cloud (Always Free)

The whole platform runs on one free `VM.Standard.A1.Flex` instance (Arm, 2 OCPU, 12 GB)
with Docker Compose. Caddy in front gets HTTPS certificates from Let's Encrypt for
`<ip-with-dashes>.sslip.io`, a wildcard DNS name that resolves to the VM's own IP, so no
domain purchase is needed.

| Public URL | What |
|---|---|
| `https://<ip>.sslip.io` | Dashboard (and the APIs under `/api/<service>/`) |
| `https://grafana.<ip>.sslip.io` | Grafana, read-only |
| `https://jaeger.<ip>.sslip.io` | Jaeger |

Postgres, RabbitMQ and the services are not published; only ports 80 and 443 are open.
The dashboard's nginx publishes only the API routes the dashboard uses (no `/docs`,
`/metrics`, health checks or admin routes), rate-limits writes and live connections per
visitor, and sends security headers. Every container has a memory limit and rotated logs,
Jaeger keeps at most 20,000 traces, and the order service deletes orders older than three
days. A small `janitor` container resets fault injection and restocks the catalogue every
15 minutes, because visitors are invited to break things.

## One-time setup

1. Create an instance: Ubuntu 24.04 (aarch64), shape `VM.Standard.A1.Flex` with 2 OCPU and
   12 GB, a public IP, the deploy SSH public key, and [`cloud-init.yaml`](cloud-init.yaml)
   as the initialization script (installs Docker, opens ports 80/443 in iptables).
2. In the VCN's security list, allow ingress TCP 80 and 443 from `0.0.0.0/0`.
3. In GitHub, add the repository secret `DEMO_SSH_KEY` (private key) and put the VM's public
   IP in `HOST` at the top of [`deploy.yml`](../../.github/workflows/deploy.yml).

## Deploy

Run the **Deploy demo** workflow (Actions tab). It refuses a commit whose CI run did not
pass, checks the VM's SSH host key against [`known_hosts`](known_hosts) when that file
exists, copies the commit to the VM, creates `GRAFANA_ADMIN_PASSWORD` and `ADMIN_API_KEY`
in `/opt/orders-platform/.env` on the first run (never overwritten, never in git), builds
the images there, starts everything with `--wait`, checks the API over HTTPS and checks
that internal routes answer 404.
