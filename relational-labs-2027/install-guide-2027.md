# Install PostgreSQL for the ISEP relational labs (2027)

> Do this **before** Lab 1 (15–30 min at home, mostly downloads). At the end, `tools/check_env.py` must print `READY for Lab 1`.
> Two paths: **A. Docker (recommended)**: same PostgreSQL 19.0 for everybody, one-command reset, nothing installed on your system besides Docker. **B. Native install**: if Docker cannot run on your laptop.

You get the lab folder (`labs-2027/`) from the course page. All commands below run **from inside that folder**.

---

## A. Docker path (recommended)

### A.1 Install Docker
| System | What to install | Notes |
|---|---|---|
| **Windows 10/11** | Docker Desktop (<https://docs.docker.com/desktop/>) with the **WSL 2** backend | Needs hardware virtualization enabled in the BIOS/UEFI (Intel VT-x / AMD-V; Task Manager → Performance → CPU shows "Virtualization: Enabled"). The installer enables WSL 2; reboot when asked. |
| **macOS** (Apple silicon or Intel) | Docker Desktop (<https://docs.docker.com/desktop/>) | Pick the right chip in the download. Start it once from Applications and wait for "Engine running". |
| **Linux** | Docker Engine + the Compose plugin, from Docker's documentation for your distribution | Add yourself to the `docker` group (`sudo usermod -aG docker $USER`, then log out and in) or prefix the commands with `sudo`. |

Check that both answer (Compose **v2**: `docker compose`, with a space):

```bash
docker --version
docker compose version
```

### A.2 Start the database
```bash
docker compose up -d --wait          # first time: downloads the image (about 500 MB on disk), then starts it
docker compose ps                    # STATUS must say "(healthy)"
docker compose exec db psql -U isep -d isep
```
You are in `psql` (prompt `isep=#`). Try `SELECT version();` (✅ `PostgreSQL 19.0 …`) and leave with `\q`.

What you got (see `docker-compose.yml`):
- user `isep`, password `isep`, database `isep` (local practice values: never reuse them for anything real);
- the server on **`127.0.0.1:5432`** of your laptop (only your laptop can reach it);
- the lab folder mounted read-only at `/labs` in the container, so `\i /labs/scripts/hospital-data.sql` (Lab 1, Part 2) works from `psql`;
- the extension `pg_stat_statements` (used in Lab 2);
- your data in a Docker **volume**: it survives `docker compose stop` / `start` and reboots.

### A.3 Daily commands
| Want to… | Command |
|---|---|
| start / stop | `docker compose up -d --wait` / `docker compose stop` |
| open `psql` | `docker compose exec db psql -U isep -d isep` |
| run a script of the folder | `docker compose exec db psql -U isep -d isep -f /labs/scripts/hospital-reload.sql` |
| **reset everything** (empty database) | `docker compose down -v` then `docker compose up -d --wait` |
| see the server log | `docker compose logs db` |
| create (or reset) the Pebble Bank database of Lecture 3 | `docker compose exec db psql -U isep -d isep -f /labs/scripts/bank-setup.sql` (section D) |
| build (or rebuild) the bigger Pebble Bank database of Lab 2 | `docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-bank.sql` (section E) |

### A.4 A graphical client (optional)
- **pgAdmin in Docker** (nothing to install): start it, then open <http://127.0.0.1:5050>, the server "ISEP labs (Docker)" is already registered (password `isep`).
  ```bash
  docker compose --profile pgadmin up -d --wait
  ```
- Or any desktop client (pgAdmin desktop <https://www.pgadmin.org/download/>, DBeaver, DataGrip, the VS Code PostgreSQL extension): host `127.0.0.1`, port `5432`, database `isep`, user `isep`, password `isep`.
- The labs are written for `psql`: learn it, it is available on every server you will ever meet.

---

## B. Native path (if Docker is impossible)

Install **PostgreSQL 19** (18 works too; 17 also works for Labs 1–2 except the *skip scan* of Lab 2, question 2.6):
| System | How |
|---|---|
| **Windows** | The EDB installer from <https://www.postgresql.org/download/> → Windows. Keep port 5432, **write down the password you choose for `postgres`**, untick Stack Builder. `psql` is in the start menu ("SQL Shell (psql)") and in `C:\Program Files\PostgreSQL\19\bin`. |
| **macOS** | Postgres.app (<https://postgresapp.com/>): drag to Applications, start, "Initialize"; then add its `bin` folder to your `PATH` as explained on its page. |
| **Linux** | The PGDG (PostgreSQL Global Development Group) repository for your distribution, from <https://www.postgresql.org/download/> (e.g. Debian/Ubuntu: `apt install postgresql-19` after adding the repository). |

Then create the same user and database as the Docker path (as the `postgres` superuser):
```sql
CREATE ROLE isep LOGIN PASSWORD 'isep';
CREATE DATABASE isep OWNER isep;
\c isep
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;   -- Lab 2 also needs it in shared_preload_libraries (below)
CREATE ROLE student LOGIN PASSWORD 'student';        -- ordinary role with no privilege, used in Lab 1 step 5.7 ★
```
> **Authentication: lab vs real life.** Some installs let local connections in **without a password** (`trust` in `pg_hba.conf`; the Docker image does it for connections from inside the container). That is acceptable only on your own laptop with the server listening on localhost. A real server never uses `trust`: applications connect over the network with **SCRAM** (`scram-sha-256`, the default password method since PostgreSQL 14) as a **non-superuser role** that has only the privileges it needs (Lab 1, step 5.7 ★).
Differences from Docker:
- the scripts are **not** under `/labs`: use your own path, e.g. `\i 'C:/Users/me/labs-2027/scripts/hospital-data.sql'` (forward slashes work on Windows too);
- for Lab 2, add `shared_preload_libraries = 'pg_stat_statements'` to `postgresql.conf` (`SHOW config_file;` tells you where it is) and restart the server; if you cannot, use `\timing on` and `EXPLAIN (ANALYZE, BUFFERS)` instead of `pg_stat_statements`;
- check:
  ```bash
  python3 tools/check_env.py --native
  ```

**No admin rights on your laptop?** Docker and the installers need them. Use a school machine with Docker, or the zip binaries of PostgreSQL ("zip archive" on the EDB download page, not verified for this lab), or work in pairs on a laptop that has the stack. Tell the teacher **before** Lab 1.

---

## C. The 5 classic failures and their fixes

| # | Symptom | Cause | Fix |
|---|---|---|---|
| 1 | `Bind for 127.0.0.1:5432 failed: port is already allocated` (or `address already in use`) | Another PostgreSQL already listens on 5432 (a native install, another container) | Stop it, **or** use another port: `PG_PORT=5433 docker compose up -d --wait` (PowerShell: `$env:PG_PORT=5433; docker compose up -d --wait`); desktop clients then use port 5433. `psql` through `docker compose exec` is not affected. |
| 2 | The `db` container exits at once; `docker compose logs db` starts with `Error: in 18+, these Docker images are configured to store database data in a format which is compatible with "pg_ctlcluster"` and names `/var/lib/postgresql/data (unused mount/volume)` | A compose file written for PostgreSQL ≤ 17 mounts a volume on `/var/lib/postgresql/data`; from version 18 the image stores its data in `/var/lib/postgresql/<major>/docker` (`19/docker` with our image) and refuses that mount (even an empty one) | Use our `docker-compose.yml` unchanged: it mounts the volume on `/var/lib/postgresql`. If the volume holds data of an older major version, delete it (`docker compose down -v`); upgrading it would need `pg_upgrade` (not needed for the labs). |
| 3 | You changed a file in `db/init/` (or the password in `docker-compose.yml`) and nothing changed | Init scripts and `POSTGRES_*` variables are applied **only when the volume is empty** (first start) | `docker compose down -v` then `docker compose up -d --wait` (this deletes your data). |
| 4 | `password authentication failed for user …` / `role "…" does not exist` / `database "…" does not exist` | Wrong user, database or password; or your client reached **another** server on the same port (see 1) | Docker: user `isep`, password `isep`, database `isep`, host `127.0.0.1`. Native Windows: the superuser is `postgres` with the password chosen at install. On macOS/Linux `psql` without `-U` uses your OS user name: always give `-U isep -d isep`. |
| 5 | `Cannot connect to the Docker daemon` / `error during connect … pipe/docker_engine` / Docker Desktop says WSL 2 or virtualization is missing | Docker Desktop is not running, or WSL 2 / virtualization is off | Start Docker Desktop and wait for "Engine running". Windows: run `wsl --update` in an admin PowerShell, enable virtualization in the BIOS/UEFI, reboot. Linux: `sudo systemctl start docker`; `permission denied … docker.sock` → join the `docker` group (A.1). |

Other Docker stacks still running (another lab, an old project)? `check_env.py` lists them with their memory and asks `Stop these N other containers to free memory for this lab? [y/N]`: `y` stops them (only stopped, nothing deleted; it prints the `docker start …` line that brings them back), Enter keeps them; `--yes` stops them without asking.

Still stuck: send the output of these two commands to the teacher:

```bash
python3 tools/check_env.py
docker compose logs db
```

---

## D. Lecture 3 (transactions): the Pebble Bank database for the pair race

In the transactions lecture you race your neighbour: two terminals try to pay with the same last 20 € of an account. Both terminals need the same small database, `bank`, of a fictional bank (invented customers and account numbers, no real data). It sits next to the lab database and does not touch your Lab 1 tables.

From the lab folder, with the database started (`docker compose up -d --wait`), create it with one command:

```bash
docker compose exec db psql -U isep -d isep -f /labs/scripts/bank-setup.sql
```

You should see `CREATE DATABASE`, `You are now connected to database "bank"`, then `INSERT 0 4`, `INSERT 0 5`, `INSERT 0 3` and `VACUUM`. On the first run, five `NOTICE: … does not exist, skipping` lines are normal.

In the lecture, open the database in each of the two terminals:

```bash
docker compose exec db psql -U isep -d bank
```

Run the same setup command again whenever you want to start from the same rows: it deletes and rebuilds `bank` (your open sessions on `bank` are disconnected). Native PostgreSQL (path B): from the lab folder, `psql -U <your user> -d postgres -f scripts/bank-setup.sql`, then `psql -U <your user> -d bank`.

---

## E. Lab 2: the grown Pebble Bank database

Lab 2 works in the same database `bank`, grown to 20,000 customers and 2 million card payments of 2026 (all invented). Part 0 of `LAB-2-2027.md` builds it in class with one command (≈ 10–30 s, ≈ 200–300 MB on Docker's disk); nothing to do at home. The command:

```bash
docker compose exec db psql -U isep -d isep -f /labs/scripts/lab2-bank.sql
```

It starts with `bank-setup.sql`, so it **replaces** the small database of section D (the five lecture accounts are kept, with the same balances). The other way round too: after the setup of section D, run `lab2-bank.sql` again to get the Lab 2 database back. Native PostgreSQL (path B): `psql -U <your user> -d postgres -f scripts/lab2-bank.sql`; step 2.2 of Lab 2 also needs `shared_preload_libraries = 'pg_stat_statements'` in your `postgresql.conf` and a restart (the Docker route has it already).

