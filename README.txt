BLUESKY DATABASE MANAGER - LOCAL CLEANUP VERSION

Files
- dashboard.html / index.html: dashboard plus Database Manager

HOW DATABASE STORAGE WORKS
1. Mega stores the canonical working database at: <state remote>:<MEGA_FOLDER>/database.json
2. GitHub Actions downloads that file before processing accounts, normalizes it, runs posting/report jobs, then uploads the updated database back to the same Mega location.
3. Vercel serves dashboard.html and dashboard-data.json. dashboard-data.json is a public analytics export, not the full database and not the file to upload back to Mega. It intentionally excludes app passwords and session secrets.

CLEAN INVALID ACCOUNTS
1. Open the dashboard and expand Database Manager.
2. Choose the database.json file you downloaded from Mega.
3. Click Find matching accounts. The tool checks Credentials.ACCOUNT_STATUS for taken down/banned, suspended, and wrong-password/authentication-failed markers.
4. Review the matches; untick any account you want to keep. Click Remove selected from Credentials.
5. Click Download cleaned database.json.
6. Keep a private backup of the original. Upload the cleaned download to the SAME Mega state folder, replacing database.json only after verifying the cleaned file.
7. Run GitHub Actions afterwards.

IMPORTANT SAFETY / DATA BEHAVIOR
- The file is read and modified only in your browser tab; it is not sent to Vercel or any server.
- The tool removes rows only from the Credentials table. Report, PostAnalytics, Settings, PostPlan, LinkPlan, Proxies and all other tables remain unchanged. Historical analytics are preserved.
- The database includes app passwords and other private values. Keep the downloaded database private; never commit it to GitHub or place it in a public Vercel deployment.
- Do not upload dashboard-data.json to Mega as database.json. It is only a dashboard snapshot.
- This first version does not write directly to Mega. A public static Vercel page cannot safely hold your Mega credentials.
