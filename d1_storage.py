"""Synchronous Sheets-compatible adapter for Cloudflare D1 Worker."""
from __future__ import annotations
import os, requests
API_URL=os.getenv("POSTER_API_URL","").rstrip("/")
API_KEY=os.getenv("POSTER_API_KEY","")
TIMEOUT=int(os.getenv("POSTER_API_TIMEOUT","60"))
class HttpError(Exception):
 def __init__(self,response):
  self.resp=type("RespStatus",(),{"status":response.status_code})();self.content=response.content;super().__init__(f"Poster API HTTP {response.status_code}: {response.text[:500]}")
def _request(path,method="GET",payload=None,params=None):
 if not API_URL:raise RuntimeError("POSTER_API_URL is required")
 if not API_KEY:raise RuntimeError("POSTER_API_KEY is required")
 r=requests.request(method,API_URL+path,json=payload,params=params,headers={"X-API-Key":API_KEY},timeout=TIMEOUT)
 if not r.ok:raise HttpError(r)
 return r.json()
class _Req:
 def __init__(self,fn):self.fn=fn
 def execute(self):return self.fn()
class _Values:
 def get(self,spreadsheetId=None,range=None,**kw):return _Req(lambda:_request("/api/sheets/values:get",params={"range":range}))
 def batchGet(self,spreadsheetId=None,ranges=None,**kw):return _Req(lambda:_request("/api/sheets/values:batchGet","POST",{"ranges":ranges or []}))
 def update(self,spreadsheetId=None,range=None,body=None,**kw):return _Req(lambda:_request("/api/sheets/values:update","POST",{"range":range,"values":(body or {}).get("values",[])}))
 def batchUpdate(self,spreadsheetId=None,body=None,**kw):return _Req(lambda:_request("/api/sheets/values:batchUpdate","POST",body or {}))
 def append(self,spreadsheetId=None,range=None,body=None,**kw):return _Req(lambda:_request("/api/sheets/values:append","POST",{"range":range,"values":(body or {}).get("values",[])}))
class _Sheets:
 def values(self):return _Values()
 def get(self,spreadsheetId=None,fields=None,**kw):return _Req(lambda:_request("/api/sheets/spreadsheets:get"))
 def batchUpdate(self,spreadsheetId=None,body=None,**kw):return _Req(lambda:_request("/api/sheets/spreadsheets:batchUpdate","POST",body or {}))
class _Service:
 def spreadsheets(self):return _Sheets()
def build_sheets_client():return _Service()
def save_encrypted_session(handle,session_text,key=None):
 from mega_storage import save_encrypted_session as save
 return save(handle,session_text,key)
def load_encrypted_session(handle,key=None):
 from mega_storage import load_encrypted_session as load
 return load(handle,key)
