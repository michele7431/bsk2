#!/usr/bin/env python3
"""One-time, non-destructive Google Sheets -> database.json importer.
Requires GOOGLE_SHEET_ID and GOOGLE_APPLICATION_CREDENTIALS. Refuses to
replace any table that already contains data unless --replace is supplied.
"""
import argparse, os
from google.oauth2 import service_account
from googleapiclient.discovery import build
from mega_storage import _load, _save
TABS=['Credentials','Settings','Report','PostAnalytics','Proxies','PostPlan','LinkPlan']
def main():
    p=argparse.ArgumentParser(); p.add_argument('--replace',action='store_true'); a=p.parse_args()
    sid=os.environ.get('GOOGLE_SHEET_ID','1x1NvDQnNeEnbG-UIuMoPJg0wV4eeZgV1OqhZyWSs9mM'); cred=os.environ.get('GOOGLE_APPLICATION_CREDENTIALS','google_creds.json')
    if not sid or not os.path.isfile(cred): raise SystemExit('Set GOOGLE_SHEET_ID and GOOGLE_APPLICATION_CREDENTIALS first.')
    c=service_account.Credentials.from_service_account_file(cred,scopes=['https://www.googleapis.com/auth/spreadsheets.readonly'])
    api=build('sheets','v4',credentials=c,cache_discovery=False).spreadsheets().values()
    db=_load()
    for name in TABS:
        current=next((v for k,v in db['tables'].items() if k.lower()==name.lower()),None)
        if current and current.get('rows') and not a.replace:
            print(f'SKIP {name}: destination already contains data (use --replace to overwrite this import).'); continue
        try: vals=api.get(spreadsheetId=sid,range=f"'{name}'!A:ZZ",valueRenderOption='UNFORMATTED_VALUE').execute().get('values',[])
        except Exception as e: print(f'SKIP {name}: {e}'); continue
        if vals: db['tables'][name]={'headers':list(vals[0]),'rows':[list(r) for r in vals[1:]]}; print(f'Imported {name}: {len(vals)-1} rows')
    _save(db); print('Import finished. Review database.json before running the poster.')
if __name__=='__main__': main()
