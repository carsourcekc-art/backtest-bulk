import csv, json, re, glob, pathlib, collections, hashlib, sys
import pyarrow.parquet as pq
from datetime import date
PROTECT={'QQQ','SPY','DIA','IWM','VTI','VOO','IVV','VIX','NDX','SPX','RUT','DJI'}
def norm(x):return str(x or '').strip().upper()
def types(n):
 n=norm(n)
 # Explicit security descriptions, not fragments in issuer names. ADR language such as
 # "right to receive ordinary shares" is not a separately traded right.
 adr=bool(re.search(r'\b(?:AMERICAN DEPOSITARY|ADS|ADR)\b',n))
 if re.search(r'\b(?:ETF|ETN|EXCHANGE TRADED (?:FUND|NOTE)|FUND|FUNDS|CLOSED END|CLOSED-END)\b',n) and not re.search(r'\b(?:FUNDING|FUNDAMENTAL)\b',n):return 'fund_etf'
 if re.search(r'\b(?:WARRANTS?|WARRANT TO PURCHASE)\b',n) and not adr:return 'warrants_rights_units'
 if re.search(r'\b(?:RIGHTS? TO PURCHASE|RIGHTS? EXPIR|CONTINGENT VALUE RIGHTS?|RIGHTS?\s*$)\b',n) and not adr:return 'warrants_rights_units'
 if re.search(r'\b(?:UNITS?|UNIT)\b.*\b(?:WARRANT|ORDINARY SHARE|COMMON SHARE|COMMON STOCK|ORD SHARE|RIGHT)\b',n) or re.search(r'\b(?:ACQUISITION|ACQUISITIONS|ACQ|INVESTMENT COMPANY)\b.*\bUNITS?\b',n):return 'warrants_rights_units'
 if re.search(r'\b(?:PREFERRED|PREFERENCE|PREF STOCK|PRFD|PFD)\b',n) and not re.search(r'PREFERRED BANK.*COMMON|PREFERRED APARTMENT COMMUNITIES.*COMMON',n):
  if not re.search(r'\b(?:COMMON STOCK|COMMON SHARES|ORDINARY SHARES)\b\s*$',n) or re.search(r'PREFERRED (?:STOCK|SHARES?|UNITS)|PFD|PREFERENCE SHARES',n):return 'preferred'
 if re.search(r'\b(?:SENIOR|SUBORDINATED|CONVERTIBLE|FIXED RATE|FIXED-RATE|JUNIOR|PERPETUAL)\b.*\b(?:NOTES?|BONDS?|DEBENTURES?|DEBT SECURITIES)\b|\b(?:NOTES?|BONDS?|DEBENTURES?)\s+DUE\b|\d+(?:\.\d+)?%.*\b(?:NOTES?|BONDS?|DEBENTURES?|CORTS|CORPORATE UNITS)\b',n):return 'other_noncommon'
 return None
def alias(s):
 s=norm(s);v={s}
 if '^' in s:
  a,b=s.split('^',1);v|={a+'-P'+b,a+'-'+b,a+' PR'+b}
 if '/' in s:v.add(s.replace('/','-'))
 if '.' in s:v.add(s.replace('.','-'))
 return v
