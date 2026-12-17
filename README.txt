BLUESKY ANALYTICS DASHBOARD - CLEAN VERSION

Files
- dashboard.html: redesigned dashboard page.
- index.html: identical entry page for Vercel's / route.
- dashboard_export.py: exports dashboard-data.json from the Mega JSON database.
- dashboard-data.json: sample/current snapshot generated from the supplied database.json.

WHAT CHANGED
1. Latest account report is shown first, sorted newest-first, with one latest report per account.
2. The exporter removes duplicate report rows using (account handle, report timestamp).
3. Post snapshots are de-duplicated by Post URI, retaining the newest snapshot.
4. Hashtag performance is grouped by the complete normalized hashtag set, not by individual hashtag.
5. Each hashtag-set card shows post count, likes, replies, reposts, average engagement, and the best post in that set.
6. Long hashtag sets are collapsed behind an accessible "View all hashtags" disclosure.
7. Post Explorer has four simple primary filters; date/minimum-engagement filters are hidden under "More filters".
8. Post results sort newest-first by default and can be exported to CSV.
9. Additional account/batch/control sections are collapsed to keep the page short.
10. Semantic headings, form labels, table captions, keyboard focus indicators, skip link, live status, responsive layout, and reduced-motion support are included.

INSTALL
Replace these repository files with the matching files from this package:
- dashboard.html
- dashboard_export.py

Also place index.html at the Vercel site root (or let your Vercel deployment workflow copy dashboard.html to index.html).
The GitHub Actions workflow must run `python dashboard_export.py` after the database has been merged and deploy BOTH dashboard.html (as index.html) and dashboard-data.json to Vercel. If you are using the Vercel deployment job from the corrected workflow, it already copies dashboard.html to index.html and deploys the exported dashboard-data.json artifact.

The sample dashboard-data.json was generated from the provided database.json. Your workflow should regenerate it on each run; do not rely on this sample snapshot for ongoing updates.

DATA SAFETY
The exporter does not copy BSKY_APP_PW, app passwords, session tokens, proxy credentials, or other credential secrets into dashboard-data.json. It only exports public analytics, account handles/status, and Credentials row numbers.

ACCESSIBILITY NOTE
The page is designed toward WCAG 2.2 AA practices, but a claim of "100% accessibility" requires testing with your actual deployment, browser/device combinations, and assistive technologies. This package includes semantic and keyboard-accessible patterns; it is not a substitute for a full audit.
