# Deploying DurableQ for $0

Two ways, both free:

| | **A. Neon + Render + Vercel** (no card) | **B. One VM** (Oracle Cloud Always Free) |
|---|---|---|
| Database | Neon free Postgres | Postgres in Docker on the VM |
| API, worker, scheduler | One Render free web service, worker and scheduler embedded in the API process | Separate containers: API, 2 workers, scheduler, Caddy |
| Always on? | No: sleeps after ~15 min idle, wakes in ~1 min on the next request | Yes |
| Card needed | No | Yes (verification) |

Free-tier limits and policies change. **Check the current numbers in each provider's console before you start.**

---

## A. Neon + Render + Vercel (no card)

Tested under the same limits as Render's free instance (512 MB RAM, 0.1 CPU): the demo, including the NYC taxi ETL, finishes in about 35 s and peaks around 190 MB.

### A1. Database: Neon
1. Sign up at https://neon.tech (GitHub login works) and create a project. Region: **AWS Asia Pacific (Singapore)**, next to the Render region below.
2. Open **Connect**, turn **Connection pooling off**, and copy the connection string. It looks like `postgresql://user:password@ep-....ap-southeast-1.aws.neon.tech/neondb?sslmode=require`.
   The direct (non-pooled) string matters: workers use `LISTEN/NOTIFY`, which a transaction pooler doesn't support.
3. Don't paste it anywhere public. It goes into Render in the next step.

### A2. API: Render
1. Sign up at https://render.com with GitHub and allow access to the `durableq` repo.
2. **New → Blueprint**, pick the repo. Render reads `render.yaml` and proposes the `durableq-api` web service (free plan, Singapore).
3. Fill the two secret values it asks for:
   - `DATABASE_URL`: the Neon string from A1.
   - `CORS_ORIGINS`: your Vercel URL (A3). If you don't know it yet, use `https://durableq.vercel.app` and fix it later under **Environment**.
   `ADMIN_TOKEN` is generated for you: find it under **Environment** when you need it (DLQ replay, backfill).
4. **Apply**. The first build takes a few minutes. Migrations run on every start (`deploy/render-start.sh`).
5. Check: `https://<your-service>.onrender.com/healthz` returns `{"ok":true}`, and `/docs` shows the API.

### A3. Dashboard: Vercel
1. https://vercel.com → sign up with GitHub → **Add New → Project** → import `durableq`.
2. **Root Directory:** `dashboard`. Framework: Vite.
3. **Environment variables:** `VITE_API_URL` = `https://<your-service>.onrender.com`, and optionally `VITE_REPO_URL` = `https://github.com/Raj-9033/durableq`.
4. **Deploy.** Put the resulting URL into Render's `CORS_ORIGINS` if it differs from what you entered; Render redeploys on save.
5. Open the dashboard and press **Run demo**. After an idle period the first load waits for the API to wake (about a minute); the page says so and keeps retrying.

### Notes for this setup
- **Sleep:** while anyone has the dashboard open it polls every 2 s, so the API stays awake and jobs and cron run. When nobody is looking, everything sleeps, including the 10-minute demo DAG.
- **Disk is ephemeral:** ETL output is lost on restart and the ETL downloads the month again next time.
- **Metrics:** `/metrics` is served by the API itself; there is no Caddy in front to hide it. It exposes counters only.

---

# B. One VM (Oracle Cloud Always Free)

Target layout:

- **API + 2 workers + scheduler + Postgres + Caddy (HTTPS)** on one free VM, run by `deploy/docker-compose.prod.yml`.
- **Dashboard** as a static site on Vercel's free (Hobby) plan.
- **Metrics** (optional) to Grafana Cloud's free tier via Grafana Alloy.

You'll need: a GitHub repo with this code, and an SSH key (`ssh-keygen -t ed25519` if you don't have one).

---

## 1. The VM: Oracle Cloud Always Free (primary)

1. Create an Oracle Cloud account, then **Compute → Instances → Create instance**:
   - Image: **Ubuntu 22.04 or 24.04** (aarch64).
   - Shape: **Ampere (VM.Standard.A1.Flex)**. Pick OCPUs/RAM within what the console labels "Always Free-eligible" (2 OCPU / 12 GB is plenty).
   - Paste your SSH **public** key. Create it, then note the **public IP**.
   - "Out of host capacity"? Try another availability domain, try later, or use the fallback in section 6.
2. **Open ports 80 and 443** in the cloud firewall: Instance → Subnet → Security List → *Add Ingress Rules*: source `0.0.0.0/0`, TCP, destination ports `80` and `443`.
3. SSH in (`ssh ubuntu@<public-ip>`) and open the same ports in the OS firewall. Oracle's Ubuntu images ship iptables rules that block them:
   ```bash
   sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 80 -j ACCEPT
   sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 443 -j ACCEPT
   sudo netfilter-persistent save
   ```
4. Install Docker (official convenience script; read it first if you like):
   ```bash
   curl -fsSL https://get.docker.com -o get-docker.sh && sudo sh get-docker.sh
   sudo usermod -aG docker $USER && exit      # log in again so the group applies
   ```
5. **Idle reclamation:** Oracle may reclaim Always Free instances it considers idle (it has used CPU, network and memory utilisation thresholds over 7 days). The always-on `llm_digest` DAG (every 10 minutes) keeps the stack doing real work, but check Oracle's current idle policy. Upgrading the account to Pay As You Go keeps Always Free resources free and exempts them from idle reclamation, but it requires a card. Your call.

## 2. A domain: DuckDNS (free)

1. Sign in at https://www.duckdns.org and create a subdomain, e.g. `durableq-api`. Set its IP to the VM's public IP.
2. Check from your laptop: `dig +short durableq-api.duckdns.org` should print the VM's IP.

(Your own domain works too: an `A` record pointing at the VM.)

## 3. Run the stack

On the VM:

```bash
git clone https://github.com/Raj-9033/durableq.git && cd durableq/deploy
cp .env.example .env
openssl rand -hex 24      # run twice: one value for POSTGRES_PASSWORD, one for ADMIN_TOKEN
nano .env                 # set POSTGRES_PASSWORD, ADMIN_TOKEN, DOMAIN, CORS_ORIGINS
docker compose -f docker-compose.prod.yml up -d --build
docker compose -f docker-compose.prod.yml ps
```

`CORS_ORIGINS` must be the dashboard's final URL (section 4). If you don't know it yet, deploy the dashboard first, then update `.env` and run `docker compose -f docker-compose.prod.yml up -d` again.

Caddy gets a Let's Encrypt certificate on the first request (ports 80/443 must be reachable). Check:

```bash
curl https://durableq-api.duckdns.org/healthz          # {"ok":true}
curl -X POST https://durableq-api.duckdns.org/demo/run
curl https://durableq-api.duckdns.org/stats
curl -o /dev/null -w "%{http_code}\n" https://durableq-api.duckdns.org/metrics   # 404 (not public)
```

Logs: `docker compose -f docker-compose.prod.yml logs -f worker`.
Updates: `git pull && docker compose -f docker-compose.prod.yml up -d --build`. Migrations run automatically.

## 4. The dashboard: Vercel

1. https://vercel.com → *Add New → Project* → import the GitHub repo.
2. **Root Directory:** `dashboard`. Framework preset: **Vite** (build `npm run build`, output `dist`).
3. **Environment variables:**
   - `VITE_API_URL` = `https://durableq-api.duckdns.org`
   - `VITE_REPO_URL` = `https://github.com/Raj-9033/durableq` (optional footer link)
4. Deploy, then put the resulting URL (e.g. `https://durableq.vercel.app`) into `CORS_ORIGINS` on the VM and restart the stack (section 3).
5. Open the dashboard and press **Run demo**. To use DLQ replay, paste your `ADMIN_TOKEN` into the token field (it stays in your browser only).

## 5. Monitoring: Grafana Cloud (optional)

1. Create a free Grafana Cloud stack. Under *Connections → Prometheus* (or *Stack → Prometheus → Details*), copy the **remote-write URL**, the **username/instance ID**, and create an **API token** with metrics-write scope.
2. Fill `GRAFANA_CLOUD_PROM_URL`, `GRAFANA_CLOUD_PROM_USER` and `GRAFANA_CLOUD_API_KEY` in `deploy/.env`, then:
   ```bash
   docker compose -f docker-compose.prod.yml --profile monitoring up -d
   ```
   Alloy scrapes the API and every worker replica inside the Docker network (`deploy/config.alloy`).
3. In Grafana: *Dashboards → New → Import*, upload `deploy/grafana/durableq-dashboard.json`, and pick your Prometheus data source.

## 6. Fallback: Fly.io + Neon

If Oracle has no capacity:

- **Database:** create a free Neon Postgres project and copy its connection string (keep `sslmode=require`). Run the migrations once from your laptop: `DATABASE_URL='<neon url>' uv run python -m durableq.migrate` (the Render start script also runs it on every boot).
- **App:** Fly.io requires a card for its free allowance. Install `flyctl`, then from the repo root `fly launch --no-deploy` (it detects the Dockerfile). Set secrets with `fly secrets set DATABASE_URL=... ADMIN_TOKEN=... CORS_ORIGINS=...`. In `fly.toml`, define processes:
  ```toml
  [processes]
    app = "uvicorn api.main:app --host 0.0.0.0 --port 8000 --proxy-headers --forwarded-allow-ips=*"
    worker = "python -m durableq.worker --handlers examples.app --concurrency 4"
    scheduler = "python -m durableq.scheduler --app examples.app run"
  ```
  and `fly deploy`. Fly terminates HTTPS for you, so there's no Caddy. Point `VITE_API_URL` at the Fly URL.
- Neon's free tier suspends idle compute; the first request after a pause is slower. `LISTEN/NOTIFY` needs a direct (non-pooled) connection string.

## Security checklist

- [ ] `.env` is not committed (`git status` shows nothing under `deploy/`).
- [ ] `ADMIN_TOKEN` and `POSTGRES_PASSWORD` are long and random.
- [ ] Postgres has no published port (it doesn't in `docker-compose.prod.yml`).
- [ ] `/metrics` returns 404 publicly.
- [ ] `CORS_ORIGINS` is exactly the dashboard URL.
