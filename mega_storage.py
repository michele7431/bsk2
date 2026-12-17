#!/usr/bin/env python3
"""JSON-backed compatibility layer for the recovered Bluesky poster.

Implements the subset of Google Sheets v4 methods used by bsky_poster.py,
so the poster's existing sheet-like calls operate on database.json instead.
"""
from __future__ import annotations
import json, os, re, tempfile, threading, base64
from pathlib import Path

DB_PATH = Path(os.environ.get('MEGA_DB_PATH', 'database.json'))
_LOCK = threading.RLock()

class HttpError(Exception):
    def __init__(self, content=b''):
        self.content = content if isinstance(content, bytes) else str(content).encode()
        super().__init__(self.content.decode('utf-8', 'replace'))


def _empty_db():
    return {'schemaVersion': 1, 'tables': {}}


def _load():
    if not DB_PATH.exists(): return _empty_db()
    try:
        obj = json.loads(DB_PATH.read_text(encoding='utf-8'))
    except Exception as e:
        raise RuntimeError(f'Cannot read {DB_PATH}: {e}')
    if not isinstance(obj, dict): raise RuntimeError('database.json root must be an object')
    obj.setdefault('schemaVersion', 1); obj.setdefault('tables', {})
    if not isinstance(obj['tables'], dict): raise RuntimeError('database.json tables must be an object')
    return obj


def _save(db):
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=DB_PATH.name+'.', suffix='.tmp', dir=str(DB_PATH.parent))
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(db, f, ensure_ascii=False, indent=2); f.flush(); os.fsync(f.fileno())
        os.replace(name, DB_PATH)
    finally:
        try: os.unlink(name)
        except FileNotFoundError: pass


def _table(db, name, create=False):
    key = next((k for k in db['tables'] if k.strip().lower() == name.strip().lower()), None)
    if key is None and create:
        key = name; db['tables'][key] = {'headers': [], 'rows': []}
    if key is None: return None
    t = db['tables'][key]
    if isinstance(t, list):
        db['tables'][key] = {'headers': [], 'rows': t}; t = db['tables'][key]
    t.setdefault('headers', []); t.setdefault('rows', [])
    return t


def _colnum(s):
    n=0
    for c in s.upper(): n=n*26+ord(c)-64
    return n


def _parse_range(rng):
    # Supports 'Tab Name'!A1:B5, Tab!A:ZZ, Tab!1:1, Tab!A:A.
    m=re.match(r"^\s*'((?:[^']|'')+)'!([^!]+)$", rng)
    if not m: m=re.match(r'^\s*([^!]+)!([^!]+)$', rng)
    if not m: raise ValueError(f'Unsupported A1 range: {rng}')
    tab=m.group(1).replace("''", "'").strip(); a=m.group(2).replace('$','').strip()
    if ':' in a: left,right=a.split(':',1)
    else: left=right=a
    def coord(x, is_end=False):
        mm=re.fullmatch(r'([A-Za-z]*)(\d*)', x.strip())
        if not mm: raise ValueError(f'Bad A1 coordinate: {x}')
        c,r=mm.groups(); return (_colnum(c) if c else None, int(r) if r else None)
    c1,r1=coord(left); c2,r2=coord(right,True)
    return tab,c1,r1,c2,r2


def _get_values(db, rng):
    tab,c1,r1,c2,r2=_parse_range(rng); t=_table(db,tab)
    if t is None: return []
    rows=t['rows']; headers=t['headers']
    if headers and (not rows or rows[0] != headers): rows=[headers]+rows
    # tables are stored as headers plus data rows
    if not rows and headers: rows=[headers]
    if r1 is None: r1=1
    if r2 is None: r2=len(rows) if c2 is None else (len(rows) or 1)
    if c1 is None: c1=1
    if c2 is None: c2=max([len(x) for x in rows], default=max(c1,1))
    out=[]
    for row in rows[max(0,r1-1):r2]:
        vals=list(row[max(0,c1-1):c2])
        while vals and vals[-1] in ('',None): vals.pop()
        if vals: out.append(vals)
    return out


def _set_cell(t, r, c, value):
    # r is a 1-based worksheet row; worksheet row 1 is headers.
    if r == 1:
        while len(t['headers']) < c: t['headers'].append('')
        t['headers'][c-1] = value
        return
    rows=t['rows']
    idx=r-2
    while len(rows)<=idx: rows.append([])
    row=rows[idx]
    while len(row)<c: row.append('')
    row[c-1]=value


def _write(db, rng, values, append=False):
    tab,c1,r1,c2,r2=_parse_range(rng); t=_table(db,tab,True)
    values=values or []
    if append:
        start=len(t['rows'])+2 # row 1 is headers
        for row in values:
            t['rows'].append(list(row))
        return {'updates': {'updatedRows':len(values), 'updatedRange':rng}}
    if c1 is None: c1=1
    if r1 is None: r1=1
    if r1==1 and c1==1 and values:
        # The first worksheet row is always the table header.
        if not t['headers']:
            t['headers']=list(values[0]); values=values[1:]; r1=2
    for ri,row in enumerate(values):
        for ci,val in enumerate(row):
            _set_cell(t,r1+ri,c1+ci,val)
    return {'updatedRows':len(values)}


class _Req:
    def __init__(self, fn): self.fn=fn
    def execute(self):
        with _LOCK:
            db=_load(); result=self.fn(db)
            if getattr(self,'write',False): _save(db)
            return result

class _Values:
    def get(self, spreadsheetId=None, range=None, **kw):
        return _Req(lambda db:{'range':range,'values':_get_values(db,range)})
    def batchGet(self, spreadsheetId=None, ranges=None, **kw):
        return _Req(lambda db:{'valueRanges':[{'range':r,'values':_get_values(db,r)} for r in (ranges or [])]})
    def update(self, spreadsheetId=None, range=None, body=None, **kw):
        q=_Req(lambda db:_write(db,range,(body or {}).get('values',[]))); q.write=True; return q
    def batchUpdate(self, spreadsheetId=None, body=None, **kw):
        def fn(db):
            for item in (body or {}).get('data',[]): _write(db,item['range'],item.get('values',[]))
            return {'totalUpdatedRows':sum(len(x.get('values',[])) for x in (body or {}).get('data',[]))}
        q=_Req(fn); q.write=True; return q
    def append(self, spreadsheetId=None, range=None, body=None, **kw):
        q=_Req(lambda db:_write(db,range,(body or {}).get('values',[]),True)); q.write=True; return q

class _Sheets:
    def values(self): return _Values()
    def get(self, spreadsheetId=None, fields=None, **kw):
        def fn(db):
            items=[]
            for i,(name,t) in enumerate(db['tables'].items(),1):
                rows=t.get('rows',[]); headers=t.get('headers',[])
                items.append({'properties':{'sheetId':i,'title':name,'gridProperties':{'rowCount':max(1000,len(rows)+1),'columnCount':max(26,len(headers))}}})
            return {'sheets':items}
        return _Req(fn)
    def batchUpdate(self, spreadsheetId=None, body=None, **kw):
        def fn(db):
            for req in (body or {}).get('requests',[]):
                if 'addSheet' in req:
                    name=req['addSheet']['properties']['title']
                    if _table(db,name) is None: _table(db,name,True)
                # appendDimension is informational for an unbounded JSON table
            return {'replies':[]}
        q=_Req(fn); q.write=True; return q

class _Service:
    def spreadsheets(self): return _Sheets()

def build_sheets_client(): return _Service()


def save_encrypted_session(handle, session_text, key=None):
    """Optional Fernet-encrypted session backup under sessions/."""
    from cryptography.fernet import Fernet
    key = key or os.environ.get('SESSION_ENCRYPTION_KEY', '')
    if not key: raise RuntimeError('SESSION_ENCRYPTION_KEY is required to save encrypted sessions')
    token = Fernet(key.encode() if isinstance(key,str) else key).encrypt(session_text.encode())
    folder = Path(os.environ.get('MEGA_SESSION_DIR', 'sessions')); folder.mkdir(parents=True, exist_ok=True)
    safe = re.sub(r'[^a-zA-Z0-9_.-]+','_',handle.lstrip('@'))
    (folder/(safe+'.session.enc')).write_bytes(token)


def load_encrypted_session(handle, key=None):
    """Read an optional Fernet-encrypted session backup; returns None if absent."""
    from cryptography.fernet import Fernet
    key = key or os.environ.get('SESSION_ENCRYPTION_KEY', '')
    if not key: raise RuntimeError('SESSION_ENCRYPTION_KEY is required to load encrypted sessions')
    safe = re.sub(r'[^a-zA-Z0-9_.-]+','_',handle.lstrip('@'))
    path = Path(os.environ.get('MEGA_SESSION_DIR', 'sessions'))/(safe+'.session.enc')
    if not path.exists(): return None
    return Fernet(key.encode() if isinstance(key,str) else key).decrypt(path.read_bytes()).decode()
