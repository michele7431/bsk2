# Bluesky Poster — Mega JSON database

This repository runs the Bluesky poster against a JSON database stored on Mega. It does not call the Google Sheets API at runtime.

## Data on Mega

The workflow stores this layout on one designated **state remote** (default `mega1`). Media files are searched across all numbered media remotes (`mega1`, `mega2`, `mega3`, ...):

```text
BlueskyPoster/
  database.json
  bsky_poster.py
  dashboard.html
  dashboard-data.json
  sessions/
    <handle>.session.enc
  backups/
    database-<UTC timestamp>.json
```

The workflow uses the existing JSON database as the source of truth. It deliberately **fails closed** if it cannot list the Mega folder, cannot download `database.json`, or finds no Credentials rows. It never silently replaces a missing live database with the starter example.

Your uploaded database format is supported: `schemaVersion` plus `tables`, with headers and row arrays. Auxiliary tables are retained during normalization.

## Dashboard storage

The dashboard API uses **SQLite-backed Cloudflare Durable Objects** as its primary live store, with one Durable Object per table and a small registry object. This is not D1. Each table update stores its snapshot and dirty version in one SQLite transaction, avoiding KV's 1,000-write-per-day Free allowance as the primary dashboard write bottleneck.

MEGA `database.json` remains the canonical backup and posting source of truth:

1. Posting runs restore MEGA, process isolated account batches, merge results, and upload the merged database back to MEGA.
2. The posting workflow then calls the Worker sync API to publish the merged MEGA tables into Durable Objects. Tables with unacknowledged dashboard edits are protected from being overwritten.
3. Dashboard edits are written to the table's Durable Object, marked dirty atomically, and sent to the dashboard-save workflow. That workflow backs up the existing MEGA database before applying the snapshot and acknowledges the saved table versions.
4. On first access after deployment, a missing Durable Object table can be bootstrapped from the existing KV snapshot. The existing `SETTINGS` binding is retained for this one-way compatibility migration; Durable Objects are the primary store once populated.

The deployment workflow seeds and verifies the Durable Object tables from the canonical MEGA copy. The **Restore MEGA database to dashboard storage** workflow also runs automatically every day at 00:15 UTC (after the daily quota reset) and can be started manually from Actions. It does not publish posts or modify MEGA. It refuses to report success if dirty dashboard tables cause the imported snapshot to differ, and it can rebuild the dashboard store if needed.

Cloudflare's published Workers Free Durable Objects allowance includes 100,000 requests/day, 100,000 SQL rows written/day, and 5 GB total SQLite storage. These are finite daily/account limits, not unlimited capacity. The Worker also remains subject to its own Free request limit. SQLite-backed Durable Objects provide transactional, strongly consistent storage and support point-in-time recovery. The former D1 database remains unbound; this design does not require D1 or a paid Workers plan.

If a Durable Object SQL write/storage limit is reached while KV still has capacity, the Worker automatically stores the affected table snapshot in a separate KV overflow key, serves that newer snapshot to the dashboard, and includes it in the MEGA backup workflow. After MEGA acknowledges the version, the Worker promotes the snapshot back into Durable Objects when possible; otherwise it keeps the clean overflow copy available until promotion succeeds. The dashboard status line identifies when this overflow path is active. If both storage services exhaust their allowances, writes are rejected clearly rather than reported as saved.

## GitHub repository secrets

Open **Settings → Secrets and variables → Actions** and create:

1. `RCLONE_CONF`: the complete rclone configuration text containing **every Mega account remote**. Keep each account as its own rclone section, for example `[mega1]`, `[mega2]`, ... `[mega10]`. Do not replace the file with a single remote when adding accounts. The workflow auto-discovers numbered media remotes using the `media_remote_base` input (default `mega`). The `state_remote_name` input (default `mega1`) selects which one holds `BlueskyPoster/database.json`, backups, dashboard and sessions. That state remote can also be searched for media if it has the account media folder.
2. `SESSION_ENCRYPTION_KEY`: a stable Fernet key used only for encrypted Bluesky session files. Generate it once on your own machine:

   ```bash
   python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
   ```

   Keep the key private and back it up securely. Do not change it after sessions have been encrypted unless you are prepared to log in again and create new sessions.

Never commit `rclone.conf`, `database.json`, app passwords, session files, or encryption keys to GitHub. The database contains Bluesky app passwords, so keep the repository private and treat the Mega database as sensitive.

## Album-based image posting

The dashboard includes an **Images** tab. Import TSV/CSV rows with these columns:

```text
File Name    Caption    Folder    Hashtags
0024_00.jpg  Seaside Sunset ...  amakooo/Seaside Sunset ...  #Sasha #sunset #seaside
0024_04.jpg  Seaside Sunset ...  amakooo/Seaside Sunset ...  #Sasha #sunset #seaside
```

The source files are expected under each configured MEGA upload folder at:

```text
<MEGA_UPLOAD_FOLDER>/images/<Folder>/<File Name>
```

For example, a Folder value of `amakooo/Album Name` resolves to `<MEGA_UPLOAD_FOLDER>/images/amakooo/Album Name/`. The same relative album structure is searched across the numbered MEGA media remotes. Successfully posted images are moved to the matching path under `MEGA_PROCESSED_FOLDER`.

Before creating parallel account batches, the workflow assigns each complete Folder group to exactly one selected Bluesky handle. All rows in that album receive the same `Assigned To` owner. The owner remains attached until every image row is marked `posted`; only then can that handle receive another unassigned album on a later workflow run. Albums are never reassigned to another handle just because one account has no pending image in its current album. Assignment is persisted in the MEGA JSON database and merged with the normal batch checkpoints.

Settings:
- `IMAGES_ROOT_FOLDER`: defaults to `images`.
- `IMAGES_PER_POST`: defaults to `1`; accepts 1–4 images in one Bluesky post. The setting consumes that many pending image rows from the same assigned album per post. If fewer than the selected number remain, the final post uses the remaining images.

When the Images table contains imported album rows, image posts come only from the account's assigned album. Existing PostPlan media remains the source for videos; its images are not used as a fallback, preventing an image from another album from leaking onto a different profile. The existing `IMAGE_RATIO`, `VIDEO_RATIO`, and `LINK_RATIO` settings continue to choose the post type. If Images is empty, legacy PostPlan image behavior remains unchanged.

The Images tab supports bulk TSV/CSV import, inline edits, search, pagination, and bulk row deletion. Deleting an Images row removes only its database record; it does not delete the original MEGA file.

## Workflow

The workflow is at **Actions → Bluesky Poster (Mega JSON)**.

- A push to `main` runs offline validation only. It does not connect to Mega and does not publish posts.
- Manual run with `migration_only = true` restores the canonical database, checks its structure, makes a timestamped backup on Mega, generates the Mega-backed poster, and uploads the database, poster, dashboard, and encrypted sessions. It does not log in to Bluesky or publish posts.
- Manual run with `migration_only = false` processes **one batch per GitHub Actions run**. The default batch size is 10 accounts, and `auto_continue = true` queues the next batch as a separate run after the current batch has saved its database and sessions. Twenty batches are therefore twenty separate workflow runs for 200 rows, never one 200-account job.
- The workflow automatically skips blank rows and any Credentials row whose `ACCOUNT_STATUS` contains banned, suspended, taken down, auth failed, disabled, or paused. If Bluesky reports an account taken down during login, the poster records the status and returns a skip result instead of failing the entire batch.
- To pause accounts without deleting or shifting row numbers, set `account_action = disable` and enter data-row numbers in `account_rows`, such as `3,8,14`. To re-enable rows disabled by you, choose `enable` with the same row numbers. A banned/suspended row is not re-enabled by this control; it requires manual review.
- The dashboard's Account control list shows Credentials row numbers and current statuses. Use those row numbers in the workflow inputs above.

Use `state_remote_name = mega1`, `media_remote_base = mega`, and `mega_folder = BlueskyPoster` for the current naming convention. Add future accounts as `[mega7]`, `[mega8]`, `[mega9]`, `[mega10]`, etc. in the same `RCLONE_CONF` secret; the poster will discover them automatically on the next run. Keep the Credentials rows’ `MEGA_UPLOAD_FOLDER` and `MEGA_PROCESSED_FOLDER` values aligned with the folder names used on each media account, because the current poster expects the same folder names across the discovered remotes. Start with a small row range (for example, 1–2) after the migration-only run succeeds. Posting mode publishes real posts; do not use it as a dry run.

The serial runner is intentional: two rows with the same Bluesky handle share one encrypted session filename. Processing them in parallel can recreate a conflicting-session merge. Sequential processing avoids that race and retains both rows and their independent settings.

## Storage and sessions

- `mega_storage.py` provides the sheet-compatible JSON adapter used by the poster.
- `poster_migrate.py` generates `bsky_poster_mega.py` from the maintained source `bsky_poster.py`.
- Bluesky sessions are encrypted with Fernet before being written under `sessions/`.
- The JSON database itself is not Fernet-encrypted; it is stored on Mega and is never uploaded as a GitHub Actions artifact.
- Each manual run creates a timestamped pre-run database backup in `BlueskyPoster/backups/`.
- The dashboard is exported from the `Report` and `PostAnalytics` tables. Public Bluesky feeds do not provide bookmark/save counts.

## Other maintenance scripts

`firstrun.py` and `profile_cleaner.py` are separate Google Sheets utilities and are not invoked by this Mega JSON workflow. Do not run them against the Mega database without first porting their read/write operations to the JSON adapter. `bsky_set_avatar.py` is a standalone Bluesky avatar utility and is not run automatically by Actions.

## Security recovery

If an rclone configuration or Bluesky app password has been pasted into a chat, rotate the Mega password and revoke/regenerate the affected Bluesky app passwords. Then update `RCLONE_CONF` with the new configuration and update the `Credentials` table on Mega with the replacement Bluesky app passwords. Do not send replacement credentials in chat.
