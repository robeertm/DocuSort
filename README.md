> # 🔴 If your DocuSort stopped on the evening of 4 October 2026 — read this first
>
> **Version 0.90.0 could not start on an existing database.** It was published
> on the evening of 4 October 2026 and Watchtower distributed it within the
> hour. Affected containers crash-loop with
> `sqlite3.OperationalError: no such column: besonders`.
>
> **It does not repair itself.** Watchtower skips containers that are
> restarting (`scanned=0`), so the fix is not picked up on the next run. One
> command on the host fixes it:
>
> ```
> docker compose pull docusort && docker compose up -d docusort
> ```
>
> (Not using compose? `docker pull ghcr.io/robeertm/docusort:latest` and
> recreate the container.) Then check `docker logs docusort` and open the page.
>
> **No data was lost.** The crash happened before any migration ran — nothing
> had been written. **0.90.1** fixes it, and every release since has gone
> out through the gate below — `:latest` always points at a tested image.
>
> **I am sorry.** This should never have reached anyone. `:latest` moved the
> moment a commit landed on `main` — before anything had looked at the image
> that users actually pull. That is fixed, not patched: the build now publishes
> only `:<version>` and `:edge`, a separate manual step
> ([`promote.yml`](.github/workflows/promote.yml)) moves `:latest`, and it only
> does so after the **published** image has been started on a database written
> by the previous release. Watchtower now also gets `--include-restarting`, so
> a broken release can heal itself on the next run. Details in the
> [changelog](CHANGELOG.md#0902---2026-10-04).

---

# DocuSort

[![Licence: source-available](https://img.shields.io/badge/licence-source--available-blue.svg)](LICENSE)
[![Latest release](https://img.shields.io/github/v/release/robeertm/DocuSort?logo=github)](https://github.com/robeertm/DocuSort/releases/latest)
[![Container image](https://img.shields.io/badge/ghcr.io-docusort-2496ED?logo=docker&logoColor=white)](https://github.com/robeertm/DocuSort/pkgs/container/docusort)
[![Python](https://img.shields.io/badge/python-3.11%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Languages](https://img.shields.io/badge/i18n-5%20languages-brightgreen)](#everything-else)

**Self-hosted document organiser and household finance tracker.** Drop a scan
in — it is read, renamed, dated, filed and searchable seconds later. Feed it
your bank exports or statement PDFs and the same documents line up with the
bookings that paid them: invoices marked as settled, receipts matched to card
payments, fixed costs found on their own, and a monthly picture of where the
money actually went.

Runs in Docker on a NAS, a Raspberry Pi, a small VM or your laptop. Your
documents stay on your machine; the only thing that leaves is the text you
choose to send to an AI model — and you can point that at a local model too.

![Activity dashboard](docs/screenshots/01-dashboard.png)

> ⚠️ **Written with AI.** This application was designed and written almost
> entirely by an AI assistant (Claude), working from the author's requirements
> and reviewed by a human before each release. Treat it accordingly: read the
> code before you trust it with anything important, keep backups, and check
> any number that matters to you against your own bank statement. It handles
> real money data — please verify, don't assume.

---

## What it does

### Documents
- **Watches a folder.** Anything dropped into `inbox/` (or uploaded through the
  web UI, or scanned from a phone) is picked up automatically.
- **Reads it.** OCR for scans and photos, text extraction for digital PDFs.
- **Files it.** An AI model assigns a category, a subcategory, a date, a sender
  and a subject, and explains *why* in one sentence. Files land in
  `library/<year>/<category>/<subcategory>/` with a readable name.
- **Remembers deadlines.** Payment and cancellation dates are pulled out of the
  text and land on a "due soon" list.
- **Full-text search** across everything, with a year tree, tag filters and a
  review queue for anything the model was unsure about.
- **Learns from what you file by hand — only if you ask.** When you correct a
  document you can tick *Remember this for similar documents*; the box is never
  ticked for you. DocuSort proposes a marker phrase from the document's header,
  shows how many documents it would match *before* anything is saved, and the
  rule only ever applies to documents that arrive afterwards — nothing already
  filed is touched. *Settings → Learned assignments* lists every rule; each one
  can be switched off (and on again) or deleted, and either way the documents
  it already filed stay where they are.

### Receipts
- Till receipts are broken down **line by line** — every item, quantity, unit
  price and category.
- The receipts page shows what you buy, where, how often and for how much.
- **Every receipt says how it was paid**: found as a booking on one of your
  accounts, paid in cash, or still open because the statement for that day has
  not been imported yet. Cash receipts can be put into a category — that money
  appears nowhere in your bank data otherwise.

### Money
- **Import bank data**: CSV exports (Sparkasse, DKB, ING, Volksbank, comdirect,
  Commerzbank, Deutsche Bank, N26, Consorsbank) *and* statement PDFs
  (Sparkasse, ING — Girokonto, savings and annual statements), which are
  read deterministically and checked against the statement's own opening and
  closing balance.
- **One way in:** documents, statements and CSVs all go through the same upload
  page. DocuSort decides from the file type what belongs where.
- **Categories that learn.** Assign a category once and DocuSort remembers the
  payee. Every booking shows a badge saying where its category came from
  (by hand, learned rule, transfer, AI suggestion, built-in detection).
- **Transfers between your own accounts are recognised** and counted as neither
  income nor spending.
- **Fixed costs found automatically** — same payee, steady amount, steady
  rhythm — with a monthly and a yearly figure.
- **Salary month** instead of calendar month: the period runs from one salary
  to the next, which is how a household actually budgets. It is the default —
  and beside it the same page cuts **the last 3, 6, 12 or 24 months, a
  calendar year, or any from–to you type**. Each of those carries a previous
  period of the *same length*, so the comparison means something: a year
  against the year before, a free range against the equally long one before
  it.
- **Special pots can be counted back in.** Categories you have marked as a
  special pot (a kitchen, a roof, a wedding) are left out of the monthly
  figures, because one of those months would otherwise bury every other.
  The badge that tells you how much was left out is the switch that puts it
  back: one click and the view recalculates with them included. It is a
  property of the view and lives in the address, so a link still shows what
  it says — the setting for which categories *are* special pots is not
  touched.
- **Any period as a PDF, on one sheet.** Totals, the comparison with the
  period before, every category with its bar and share, income by category,
  fixed against variable. Drawn from the same calculation the page uses, and
  it never runs onto a second page: what does not fit is summarised rather
  than cut off.
- **Invoices are matched to the bookings that paid them** (amount to the cent,
  payee tokens, date window, assigned one-to-one closest-first).
- **Pick the accounts that count.** On the spending and the fixed-costs page
  a tick per account decides which ones every figure covers — one account on
  its own, or all but one. A line then names what is included, so a filtered
  total never reads as the full one.

![Fixed costs with the account picker open](docs/screenshots/19-fixed-costs-accounts.png)

### The budget planner
A tab that asks the question none of the other pages do: **what would happen
if.** Everything else looks backwards at money already spent; this one looks
forward.

It starts from what is measured, not from what you guess:

- **Income is the median of your regular earnings** over the last 6, 12 or 24
  full months — and only the regular ones. An inheritance, a tax refund, a
  closed savings account are real money, but nothing a monthly commitment may
  stand on. They are listed, with their total, and deliberately left out of
  every figure. The current month is never counted either: on its third day it
  would make you look frugal.
- **Median, not average.** One kitchen paid for in cash would otherwise set
  the level for every month of the year.
- **A contract is not a habit.** Both repeat, and the fixed-costs detector
  sees both. But rent is the same amount on the same day — the weekly
  supermarket is not. Only the amount that truly repeats becomes the **floor**
  of a pot: the slider cannot go below it, because that part needs a
  cancellation, not a decision. Tick the contract and the floor drops.
- **A yearly premium still counts monthly.** An insurance paid once a year
  shows nothing in eleven months; its monthly share is budgeted all the same.

Then you set a goal — three blocks that add up, and you use only the ones you
need: simply *more left over each month*, a *housing cost that is known to
change* (moving, a mortgage instead of rent), or *a sum by a date* (a deposit,
a car), which becomes a monthly rate. A bar that stays in view says how much
is still missing.

And then you move the sliders. What you take from one pot lands in what is
left over, live. Beside them a list of where something can be found: proposals
measured straight out of your own bookings, each naming the figures it rests
on — "in the cheapest month it was 186 €, usually 540 €". If a local model is
configured you can ask it for ideas too; it suggests *where* and *how*, in one
concrete sentence, and **every amount it names is capped at the measured room
of that pot**. DocuSort does the arithmetic, never the model. Without a model
the planner is complete — the measured half is the half that cannot be wrong.

![The budget planner with a goal set](docs/screenshots/26-budget-planner.png)

### The day view
The spending page draws **every day of the salary month** from its first
day: a bar per day with its amount on top, days without spending as what
they are, the days still to come as faint dots. One outlier runs off the
top instead of flattening everything else, a dashed line marks the average
and a second one how much a day may still cost.

![Spending per day](docs/screenshots/14-daily-chart.png)

Point at a day and it says what it was; a day with no booking yet says so
rather than pretending you spent nothing.

![A day under the pointer](docs/screenshots/15-daily-hover.png)

In the light theme:

![Daily chart, light theme](docs/screenshots/18-daily-light.png)

### The saving game
A gentle bit of gamification right below the chart: every day scores
points — a day without spending scores most, a day below your own
benchmark scores some — plus a bonus of up to 20 % when the period ends in
the black. Streaks, badges, five ranks, and a leaderboard across all
months so you can see which one actually went best.

![Saving game](docs/screenshots/16-saving-game.png)

![Leaderboard of all months](docs/screenshots/17-leaderboard.png)

### The tax year
One page per calendar year with the documents from the tax-relevant
categories, as a checklist: tick each one off, see how many are still open,
and hand the lot over as a CSV overview or as a ZIP with the originals sorted
by category. Which categories count is yours to choose.

The sums count claims and credit notes only, read the same way as on the
invoices page. Contract balances, salary and refunds are listed but marked
"not in the sum", net amounts are marked "net", and a document without a read
amount is counted as such rather than added as zero. It is built from what
DocuSort already knows and it is not tax advice.

![Tax year](docs/screenshots/28-tax-year.png)

### On a phone

The phone view is built for the phone, not squeezed down from the desktop:
a tab bar within thumb reach, tables turned into readable rows, filters that
fold away instead of standing in front of your data, and cards that lead with
the document's name.

Controls are not all stretched to thumb size — a checkbox stays a checkbox.
Each one carries an invisible 44 × 44 field instead, so the eye sees a square
and the thumb still hits it. Measured on an iPhone Air, 420 × 912 points.

<p><img src="docs/screenshots/12-mobile-dashboard.png" width="170" alt="Dashboard on a phone">
<img src="docs/screenshots/25-mobile-menu.png" width="170" alt="The More sheet with every section">
<img src="docs/screenshots/22-mobile-bookings.png" width="170" alt="Bookings as rows instead of a table">
<img src="docs/screenshots/20-mobile-daily.png" width="170" alt="Daily chart on a phone">
<img src="docs/screenshots/21-mobile-game.png" width="170" alt="Saving game on a phone">
<img src="docs/screenshots/23-mobile-fixed.png" width="170" alt="Fixed costs on a phone"></p>

<details>
<summary>2 more pictures</summary>

<p><img src="docs/screenshots/24-mobile-library.png" width="170" alt="Library on a phone: each card leads with the document name">
<img src="docs/screenshots/13-mobile-spending.png" width="170" alt="Monthly spending on a phone"></p>

</details>


<p><img src="docs/screenshots/03-spending.png" width="170" alt="Monthly spending, daily chart, saving game and leaderboard">
<img src="docs/screenshots/05-receipts.png" width="170" alt="Receipts: how each one was paid, line items, cash by category">
<img src="docs/screenshots/04-finance.png" width="170" alt="Finance: net worth, budget alarm, cashflow, accounts"></p>

<p><img src="docs/screenshots/06-fixed-costs.png" width="100%" alt="Fixed costs per month and per year"></p>

<p><img src="docs/screenshots/02-library.png" width="170" alt="Library with year tree, search and tag filters"></p>

<p><img src="docs/screenshots/07-transactions.png" width="100%" alt="Bookings explorer with per-booking reasoning"></p>


*(Every screenshot on this page comes from a demo instance filled with invented
data — fictional shops, fictional employer, fictional bank.)*

### Everything else
- **Multi-user** with logins: admins may do everything, ordinary users may add
  documents but not delete them and cannot reach the settings.
- **Five languages** — English, German, French, Spanish, Italian — including
  numbers and dates in the local format.
- **Light and dark**, and the whole thing works on a phone.
- **Backups** to any rclone remote (iCloud, Google Drive, Dropbox, OneDrive,
  S3, …), scheduled or on demand.
- **Your choice of AI**: Anthropic Claude, OpenAI, Google Gemini, or anything
  that speaks the OpenAI API — including Ollama or LM Studio on your own
  machine, in which case nothing leaves your network at all. Setting that up
  is **one click**: DocuSort finds a local model by itself, and downloads a
  setup for the machine that hasn't got one. See below.

---

## Works with Postwache

<table>
<tr><td width="62%">

[**Postwache**](https://github.com/robeertm/Postwache) is the other half of the
same idea. It watches your **mailbox**: it sorts the noise out — newsletters,
adverts, delivery notices — and leaves what matters where you already look.

Most paper does not arrive on paper any more, it arrives as an attachment. So
the Postwache hands those straight to DocuSort: when mail comes in with a PDF,
the attachment goes through the ordinary `POST /upload` — the same front door a
browser uses, with its own service account you can switch off at any time.
Photos, calendar invitations and signature images stay out; anything that looks
like phishing is never handed on.

It can also search **backwards** through years of filed mail — *"every message
with a PDF from the tax office"* — and send the lot over in one go. Documents
already handed over are marked, so the same paper is never sent twice.

</td><td>

**Together**

```
  mailbox
     │
     ▼
 Postwache   ← noise out,
     │         documents found
     ▼
 DocuSort    ← filed, amount read,
     │         booking matched
     ▼
  answered
```

</td></tr>
</table>

## Install

### One command

```bash
curl -fsSL https://raw.githubusercontent.com/robeertm/DocuSort/main/deploy/install.sh | bash
```

The script checks that Docker is present, asks where your documents should
live, writes a `docker-compose.yml` and an `.env` next to it, pulls the image
and starts DocuSort on port 9876. Open `http://<host>:9876`, create the admin
account, add your AI key in Settings, and drop the first scan into the inbox.

### Docker Compose by hand

```yaml
services:
  docusort:
    image: ghcr.io/robeertm/docusort:latest
    container_name: docusort
    restart: unless-stopped
    ports:
      - "9876:9876"
    volumes:
      - ./data:/data            # inbox, library, database
      - ./config:/app/config    # config.yaml, categories.yaml
    environment:
      - TZ=Europe/Berlin
```

```bash
mkdir -p data/inbox data/library config logs ollama && docker compose up -d
```

Make the directories first. Most Docker daemons would create a missing mount
source themselves, but Synology's stops with `Bind mount failed: '…/logs' does
not exist` — and the same five cover the repository's own
`docker-compose.yml`, which mounts inbox, library, config and logs separately,
plus `ollama` for the optional local model. `deploy/install.sh` does not need
the list: it reads every `./…` mount out of the compose file that is about to be
used and creates whatever is missing, so adding a service never costs an
install.

### Over Tailscale — one command

A private network beats a forwarded port. Paste a Tailscale auth key and you
are done:

```bash
./deploy/tailscale.sh tskey-auth-xxxxxxxxxxxx
```

That is the whole setup. DocuSort is then at
`https://docusort.<your-tailnet>.ts.net` — HTTPS with a certificate Tailscale
fetches and renews by itself, no port open anywhere, no reverse proxy, and
nobody outside your tailnet can even knock.

Get the key from the Tailscale admin console → *Settings → Keys*. That page has
two buttons: use the upper one, **Generate auth key…** under *Auth keys*, and
switch on **Reusable**. The lower one, *Generate access token…*, is a key for
the Tailscale API and cannot log a machine in — the right key starts with
`tskey-auth-`. And once, in *Settings → DNS*,
turn on **MagicDNS** and **HTTPS Certificates** — that is the only thing the
script cannot do for you, and it will tell you if it is still missing.

<details><summary>What the script does, if you would rather do it by hand</summary>

It writes two lines into `.env` and starts the stack:

```
TS_AUTHKEY=tskey-auth-xxxxxxxxxxxx
COMPOSE_FILE=docker-compose.yml:docker-compose.tailscale.yml
```

`COMPOSE_FILE` is the part worth knowing: with it in `.env`, a plain
`docker compose up -d` uses the Tailscale overlay from then on — you never
have to remember `-f docker-compose.yml -f docker-compose.tailscale.yml`
again. The overlay changes only what must change: DocuSort gives up its
published port and runs inside the `tailscale` container's network, which is
what lets `tailscale serve` reach it on `127.0.0.1` without opening anything.

The auth key is needed once, to join. Afterwards this machine's identity sits
in `./tailscale/state` (git-ignored), so the key can be revoked and the
container keeps running.

</details>

### With the Postwache — nothing to connect

If you also run the [Postwache](https://github.com/robeertm/Postwache), it
hands attachments from your mail straight in: PDFs into the archive, bank CSVs
into the finances. Install the two together and **the connection is already
made**:

```bash
curl -fsSL https://raw.githubusercontent.com/robeertm/DocuSort/main/deploy/install-both.sh | bash
```

One secret in one `.env` is read by both sides — DocuSort creates the account,
the Postwache writes it down. Nobody types anything.

Already running both, separately? Then it is one click each side: *Settings →
Postwache* here shows a **pairing line**; paste it on the Postwache page under
*Pairing line from DocuSort*. The `Postwache` account may do exactly two
things — hand a file in and ask what became of it. It cannot read the library,
the finances or the settings.

### From source

```bash
git clone https://github.com/robeertm/DocuSort.git && cd REPO
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
python -m docusort            # http://localhost:9876
```

`requirements.txt` is a hash-locked file built from `requirements.in`
(`scripts/relock.sh`). Python 3.11+ is required. For OCR install Tesseract (`apt install
tesseract-ocr tesseract-ocr-deu poppler-utils` or `brew install tesseract
poppler`).

---

## Updating

**Docker never re-pulls a running container.** `:latest` is a label, not a
subscription — pointing at it does not mean your container follows it. Until
you say so, DocuSort stays on the image you pulled.

```bash
cd <your docusort directory>
docker compose pull && docker compose up -d
```

Your documents, database and config live in the mounted volumes, so replacing
the image leaves them untouched.

### It is already done for you

Both the repository's `docker-compose.yml` and the one-command installer ship
**Watchtower switched on**. New images are pulled once an hour and the
container is recreated — you do not have to do anything.

```
WATCHTOWER_SCHEDULE=0 0 4 * * *      # in .env, e.g. once a night at 04:00
```

What that costs, stated plainly:

* Watchtower needs the **Docker socket**, which is effectively root on the
  host. It is mounted read-only, but it is still a privilege you are handing
  to a container. Not willing? Delete the `watchtower` service and update by
  hand with the two lines above.
* It updates on *its* schedule, not on yours. The shipped one runs **on the
  hour**, so a fix is on your machine within the hour rather than the following
  night. The cost of that is a restart you did not ask for, at a minute you did
  not pick; the line above moves it, for instance to a single nightly run.

**Already running a Watchtower of your own?** Then check whether it names the
containers it watches. A Watchtower started with a list of names —
`watchtower app1 app2` — updates only those, so it will *not* pick DocuSort up;
one started with no names watches everything and will. Ours names only
`docusort`, so the two never fight over the same container. If yours already
covers everything, delete our `watchtower` service and let yours do the work.

### Running from source

There the in-app updater applies: when a release is out, a banner offers
**Update now**, which fetches the release, swaps the code in place and
restarts the systemd service if one is installed.

🔴 **In a container that same button is refused, on purpose.** The code is part
of the image, so swapping files inside the container would be undone by the
next restart — you would see "updated", restart, and silently be back on the
old version. In a container the banner therefore shows the `docker compose`
command instead of a button.

### Health check

The image ships a Docker `HEALTHCHECK`: `docker ps` shows `(healthy)` once the
web server and the database answer. The check calls `GET /healthz` inside the
container; the same address works for an external uptime monitor and returns
only `{"status":"ok"}` (HTTP 200) or `{"status":"error"}` (HTTP 503) - no
version, paths or settings, and no login needed. Nothing else becomes
reachable without a login.

```bash
curl -fsS http://<host>:9876/healthz
docker ps --format '{{.Names}} {{.Status}}' | grep docusort
```

## First run

1. **Create the admin account** — the first visit asks for it; nothing is
   reachable before that.
2. **Choose an AI provider** in *Settings*. Anthropic, OpenAI and Gemini need
   an API key; a local Ollama needs nothing at all — press *Find a model* and
   DocuSort looks for one (see *A local model, in one click* below).
3. **Check the categories.** `config/categories.yaml` is a plain list — rename,
   add and remove as you like. The descriptions are what the model reads, so
   write them in your own words. An English and a German taxonomy ship with the
   repository (`categories.yaml`, `categories.de.yaml`).
4. **Drop documents in.** Either into `data/inbox/` or through *Upload* — a
   whole folder at once is fine, mixed types included.
5. **Add your bank data** through the same upload page: a CSV export, a
   statement PDF, or both.

---

## A local model, in one click

A local model is the only setting where **nothing at all** leaves your house,
so DocuSort makes it the easy one. Two ways in, and both end in the same place.

**If you already run Ollama** — open *Settings* and press **Find a model**.
DocuSort looks where it can actually reach one: its own machine, its container
host, and the computer you have the settings page open on. Then it offers what
it found, with a usable model already picked — it skips embedding and vision
models, which cannot classify a document.

🔴 **It looks from the server's side, not from your browser's.** Your browser
sits on the machine where Ollama is installed; it would happily report
"reachable" while DocuSort — on a VM, in a container, on a NAS — cannot get
there at all. The question is never whether *you* can reach it.

There is no network scan here, and there never will be. Only addresses that
are already known get asked.

**If you haven't got Ollama yet** — download the setup for your system and
double-click it **on the machine the model should run on**, not on the one
running DocuSort. It installs Ollama (Homebrew / the official script /
winget), makes it listen where DocuSort can reach it, pulls a model, writes
the setting — and then asks **DocuSort** whether it works, rather than
reporting success from the machine it runs on. Finally it offers to restart
DocuSort so the classifier picks the model up.

The setup carries a **ticket** that is good for thirty minutes and for exactly
two things: writing that one setting and restarting the service. It is held in
memory, so it does not outlive the setup it belongs to.

⚠️ If the model ends up on a different machine than DocuSort, Ollama has to
listen on the network — and Ollama has no password, so anyone on that network
can then use it. The setup says so in plain words and asks first. On a single
machine none of this comes up.

A bench runs the whole path against a throwaway config and refuses to pass if
the ticket-guarded routes are anything other than exactly three, if a missing
or spent ticket is accepted, or if the generated launcher is wrong.

---

## Configuration

`config/config.yaml` carries the paths, the web settings, OCR, the AI provider
and the backup remote. Everything has a sensible default; the file is
commented throughout. The settings page writes the same values, so you rarely
need to edit it by hand.

Notable options:

| Key | What it does |
|---|---|
| `web.default_language` | `en`, `de`, `fr`, `es`, `it` — the browser's preference wins when it matches one of them |
| `web.ssl_cert` / `web.ssl_key` | serve HTTPS directly (a Tailscale certificate works nicely) |
| `ai.provider` | `anthropic`, `openai`, `gemini`, `openai_compat` (Ollama, LM Studio, …) |
| `ai.min_confidence` | below this confidence a document goes to the review queue instead of being filed (a slider in *Settings*, 5–99 %, default 65 %) |
| `ocr.enabled` | run OCR on scans and photos |
| `sync.remote` | an rclone remote for backups, e.g. `gdrive:DocuSort` |
| `finance.salary_match` | text that identifies your salary booking, for the salary month |

### Notifications

DocuSort can tell you when something needs attention — a document waiting for
review, a failed classification, an upcoming deadline, a compute target that
stopped answering, a finished bulk job. Each event can be switched on or off
under **Settings → Notifications**, and there are three channels: Telegram,
email and a generic **webhook**.

The webhook sends every event as JSON in a `POST` to the address you enter
(`http` or `https`):

```json
{
  "source": "docusort",
  "version": "1.9.0",
  "event": "deadline",
  "title": "...",
  "body": "...",
  "doc_id": null,
  "url": null,
  "data": {"count": 1, "items": [{"doc_id": 42, "due_date": "2026-11-20",
           "due_kind": "zahlung", "sender": "...", "subject": "..."}]},
  "sent_at": "2026-11-08T09:30:00+01:00"
}
```

- `event` is one of `doc_review`, `doc_failed`, `doc_filed`, `bulk_done`,
  `sync_failed`, `deadline`, `ai_down`, `password_reset` and `test`.
- `data` is empty for most events; `ai_down` carries `target`, `state` and
  `previous`, `deadline` carries `count` and up to 25 `items`.
- With a token set, the request carries `Authorization: Bearer <token>`. The
  token lives in `config/secrets.yaml`, never in `config.yaml`, and the
  settings page only shows whether one is stored.
- Anything other than a 2xx answer counts as a failed delivery (10-second
  timeout). The **Test** button reports the reason; logs name only the host.
- A one-time password requested on the login page is sent to every channel,
  the webhook included — so the receiver should be one you trust and, ideally,
  reachable only inside your own network.

### Read-only API

For an assistant or a script that should see what came in — and nothing more —
there is one read-only JSON endpoint with its own token. It is **off** until a
token exists:

```bash
docker exec docusort python3 -m docusort.readonly_token new     # prints the token once
docker exec docusort python3 -m docusort.readonly_token status  # on / off
docker exec docusort python3 -m docusort.readonly_token off     # disable it again
```

```
GET /api/readonly/documents?limit=10&days=30&q=<term>
Authorization: Bearer <token>
```

| Parameter | Meaning |
|---|---|
| `limit` | 1–50, default 10 |
| `days` | 1–365 — only documents added within the last N days |
| `q` | up to 80 characters; subject, sender, category, subcategory, file name and the full-text index |

Each document comes with `id`, `title`, `date`, `added`, `category`,
`subcategory`, `sender`, `amount`, `currency`, `due_date`, `due_done`, `paid`
and a short `summary`, newest first. The extracted text, files, storage paths
and costs are never part of the answer; deleted documents and the trash are
never listed.

To open one document the reader found there, two more paths take the same
token:

```
GET /api/readonly/document?id=<id>             # metadata + "seiten", "vorschau_verfuegbar"
GET /api/readonly/preview?id=<id>&seite=<n>    # one page as image/png
```

`document` carries the same fields as the listing, plus `seiten` (pages that
can be shown, `0` without a preview) and `vorschau_verfuegbar`. `preview`
renders one page as a PNG; `seite` is clamped to the pages that exist, and a
document without a preview answers `404`. Neither ever returns the file
itself or where it is stored.

- Only the token's SHA-256 is stored (`readonly_token.json` in the
  configuration directory, mode `0600`). `new` replaces the old token at once.
- No token set up → `404`; missing or wrong token → `401`; 10 failures within
  a minute → `429`.
- **The token is the protection.** Behind Docker's port mapping every request
  looks as if it came from the Docker bridge, so the sender's address proves
  nothing there. `DOCUSORT_READONLY_ALLOW` is an extra hurdle where the real
  address does arrive: by default private networks, `100.64.0.0/10` and
  loopback; a comma-separated list of networks replaces that, `any` switches
  the check off.

### Read-only content API

For a trusted assistant that has to answer questions *from* the documents
("when does my car insurance end?"), there is a second, separate door with
**its own token**. The listing token above never opens it, and this token
never opens the listing. It is **off** until you create its token:

```bash
docker exec docusort python3 -m docusort.content_token new     # prints the token once
docker exec docusort python3 -m docusort.content_token status  # on / off
docker exec docusort python3 -m docusort.content_token off     # disable it again
```

```
GET /api/content/search?q=<words>&limit=<1-20>   # hits with snippet and page
GET /api/content/text?id=<id>[&seite=<n>]         # the text, page by page
```

- `search` uses the same search ladder as the library (exact, partial word,
  any word) and returns the listing's fields plus `snippet` (the hit in
  `[ ]`) and `page` (where the words stand, for the first hits).
- `text` returns `pages` as `[{"seite": n, "text": …}]` from the PDF's text
  layer, so answers can cite a page. A PDF without a readable text layer
  falls back to the stored text as one block with `"seite": null`.
- **Page texts are read ahead.** While the door is on, a background job
  stores every PDF's page texts in the database — new documents right after
  they are filed, the existing library bit by bit. It reads in a separate
  process at the lowest priority, with a time limit per file and a pause
  after each document. A file that changes on disk is read again, so answers
  come from the database instead of re-reading the PDF. Switch the job off
  with `DOCUSORT_PAGE_TEXTS=0`.
- **IBANs and card numbers are masked** (only the last four characters stay),
  number plates completely, and numbers after a keyword (contract, customer,
  account, meter, invoice …) down to their last three characters, before
  anything leaves, in texts and in snippets.
- Limits: at most 60 000 characters per answer (`truncated: true` says when
  it was cut), 60 pages read, 120 valid requests per minute (`429` with
  `Retry-After` beyond that), the same failure brake and network hurdle as the
  listing. No file and no path ever leave; deleted documents and duplicates
  stay invisible. The token's SHA-256 is stored in `content_token.json`.

---

## Privacy

- **Documents never leave the machine.** Only extracted text goes to the AI
  provider you configured — and with a local model, not even that.
- **Bank data is processed locally.** Statement PDFs are parsed with a
  deterministic reader, not an AI, and checked against the statement's own
  balances.
- **Statements can be pseudonymised** before anything is stored.
- **No telemetry, no analytics, no account.** Nothing about you, your
  documents or your usage is ever sent to the project.

### Network connections

The browser only talks to your own DocuSort server: all scripts and styles
(htmx, Alpine.js, the Tailwind stylesheet) are served locally, nothing is
loaded from a third-party host. The server itself makes these outbound
connections, and only these:

- **The AI provider you chose** (Anthropic, OpenAI, Gemini, or an
  OpenAI-compatible endpoint such as a local Ollama) — extracted text only. A
  local endpoint keeps it on your network.
- **The rclone remote you configured**, if you sync the library.
- **The update check:** the interface asks GitHub's release API once per page
  load whether a newer release exists. Nothing but the DocuSort version number (in the
  request's client name) is sent. Switch it off with `DOCUSORT_UPDATE_CHECK=off` (environment or
  `.env`; the shipped compose files pass it through). The check is the only
  thing that is automatic — installing an update always needs your click, or
  your own Watchtower in the container setup.
- **Optional, only if you configure them:** Telegram, e-mail (SMTP) and
  webhook notifications to the target you entered, and the Tailscale
  connection built into the container.

---

## How it works

```
inbox/  →  watcher  →  OCR / text  →  AI classification  →  library/<year>/<category>/
                                           │
                            receipts → line items → Receipts page
                          statements → bookings  → Finance, Spending, Fixed costs
```

- **FastAPI + SQLite.** One file holds everything; back it up and you are done.
- **No build step for the frontend** — server-rendered HTML with Alpine.js and
  a precompiled Tailwind stylesheet.
- **Deterministic where it matters.** Balances, matching and the finance
  figures are plain code with tests, not model output. The AI is used for
  classification and for reading receipts.

---

## Contributing

Bug reports and feature requests are welcome in the issue tracker. Please keep
in mind that this is a personal project built for one household first;
features that only make sense for a specific bank or country may be declined.
Contributions of code are not accepted under the [LICENSE](LICENSE) (section 3);
pull requests are closed unless a separate agreement covers them.

Anything that touches the interface must add its new strings to all five
language files (`docusort/locales/*.json`) — the key sets are identical by
design and a test checks that.

Commits pushed to this repository are checked by
`scripts/check_commit_identity.py` (in CI, and locally after
`git config core.hooksPath .githooks`); it refuses the maintainer's own
identities and machine placeholders such as `agent@host`.

## Licence

**Source-available, not open source.** Read the code and run it for yourself,
free of charge, for personal, non-commercial use. What is not allowed is
modifying it, selling it, offering it as a service, or shipping it as part of
someone else's product. All rights stay with the copyright holder; the full
terms are in [LICENSE](LICENSE). Third-party components and their licences are
listed in [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).

GitHub does not recognise this as one of its standard licences, so the
sidebar shows none.

All product and company names mentioned in this project are trademarks or
registered trademarks of their respective owners. Their use here is for
identification only and does not imply any affiliation, endorsement or
sponsorship.
