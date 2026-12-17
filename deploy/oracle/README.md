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
A small `janitor` container resets fault injection and restocks the catalogue every 15
minutes, because visitors are invited to break things.

## One-time setup

1. Create an instance: Ubuntu 24.04 (aarch64), shape `VM.Standard.A1.Flex` with 2 OCPU and
   12 GB, a public IP, the deploy SSH public key, and [`cloud-init.yaml`](cloud-init.yaml)
   as the initialization script (installs Docker, opens ports 80/443 in iptables).
2. In the VCN's security list, allow ingress TCP 80 and 443 from `0.0.0.0/0`.
3. In GitHub, add the repository secret `DEMO_SSH_KEY` (private key) and put the VM's public
   IP in `HOST` at the top of [`deploy.yml`](../../.github/workflows/deploy.yml).

## Deploy

Run the **Deploy demo** workflow (Actions tab). It copies the commit to the VM, builds the
Arm images there, starts everything with `--wait` and checks the API over HTTPS.
