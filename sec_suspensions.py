"""SEC Section 12(k) suspension orders, financial catalyst metadata only."""
import argparse,csv,datetime as dt,hashlib,html,json,re,subprocess,time
from pathlib import Path
from urllib.parse import urljoin,urlparse,parse_qs
from bulk import get
INDEX='https://www.sec.gov/enforcement-litigation/trading-suspensions'
START,END=dt.date(2020,5,20),dt.date(2026,5,19)
RELEASE=re.compile(r'34-[0-9]{4,8}')
MONTHS={x:i for i,x in enumerate('jan feb mar apr may jun jul aug sep oct nov dec'.split(),1)}
DATE_RE=r'([A-Za-z]+\.?)\s+([0-9]{1,2}),\s*([0-9]{4})'
TIME_RE=r'([0-9]{1,2}):([0-9]{2})\s*([ap])\.?\s*m\.?\s*(EST|EDT|ET|EASTERN\s+(?:STANDARD|DAYLIGHT)\s+TIME)?'
WINDOW=re.compile(r'\b(?:from|beginning\s+at|commencing\s+at|starting\s+at)\s+'+TIME_RE+r'\s+(?:on\s+)?'+DATE_RE+r'[\s,]*(?:(?:and\s+)?(?:ending|terminating|concluding)\s+at|through|until|to)\s+'+TIME_RE+r'\s+(?:on\s+)?'+DATE_RE,re.I)
PDFPATH=re.compile(r'/files/litigation/suspensions/20[0-9]{2}/34-[0-9]{4,8}(?:-[a-z0-9]+)?\.pdf',re.I)
CATS=[
 ('periodic_filing_delinquency',r'delinquen\w*.{0,80}periodic filing|failure to file.{0,55}periodic|has not filed any periodic'),
 ('lack_of_current_issuer_information',r'lack of current.{0,38}(?:accurate|adequate|public).{0,20}information|lack of current information'),
 ('questions_about_public_disclosures',r'questions? (?:regarding|about|as to).{0,100}(?:accuracy|adequacy|information)|potentially misleading.{0,38}(?:statements|information)'),
 ('potential_manipulative_trading_or_promotion',r'(?:potential|possible|suspected).{0,48}(?:market manipulation|manipulative trading)|questions?.{0,80}(?:recent unusual trading|stock promotion|promotional activities)|potentially manipulative'),
]
COLS=['sec_release_number','sec_index_publication_date','effective_start_date_as_ordered','effective_start_time_local_as_ordered','effective_start_timezone_as_ordered','effective_end_date_as_ordered','effective_end_time_local_as_ordered','effective_end_timezone_as_ordered','respondent_ciks_explicit','reason_categories_order_text','sec_release_url','sec_order_url','evidence_status']
def clean(s):
 return ' '.join(html.unescape(re.sub(r'<[^>]*>',' ',s)).split())
def to_date(m):return dt.date(int(m[2]),MONTHS[m[0].strip('.').lower()[:3]],int(m[1]))
def fmt_time(m):
 h=int(m[0]);mins=int(m[1])
 if not (1<=h<=12 and 0<=mins<=59):raise ValueError()
 zone=' '.join((m[3] or '').upper().split())
 zone={'EASTERN STANDARD TIME':'EST','EASTERN DAYLIGHT TIME':'EDT'}.get(zone,zone)
 return f'{h%12+(12 if m[2].lower()=="p" else 0):02d}:{mins:02d}',zone
def official_pdf(base,s,release):
 u=urljoin(base,html.unescape(s));p=urlparse(u)
 return u if p.scheme=='https' and p.netloc=='www.sec.gov' and not p.query and not p.fragment and PDFPATH.fullmatch(p.path) and re.match(re.escape(release)+r'(?:-|\.pdf)',Path(p.path).name,re.I) else ''
def parse_list(text,url,year):
 rows=[];raw_count=0
 for body in re.findall(r'<tr\b[^>]*>(.*?)</tr>',text,re.S|re.I):
  if 'release-view__respondents' not in body:continue
  raw_count+=1
  times=re.findall(r'<time\b[^>]*>(.*?)</time>',body,re.S|re.I)
  if len(times)!=1:raise ValueError('Expected one official publication date')
  md=re.fullmatch(DATE_RE,clean(times[0]))
  if not md:raise ValueError('Unexpected official publication date format')
  published=to_date(md.groups())
  if published.year!=year:raise ValueError('Index year disagreement')
  party=re.search(r'class=["\x27]release-view__respondents["\x27]>(.*?)</div>',body,re.S|re.I)
  if not party:raise ValueError('Missing official release section')
  p=re.search(r'href=["\x27]([^"\x27]+)',party[1],re.I)
  found=sorted(set(RELEASE.findall(clean(body))))
  if not p or len(found)!=1:raise ValueError('Inconsistent stable release number')
  release=found[0];source=official_pdf(url,p[1],release)
  if not source:
   # A release page is also an official attribution link; constrain host and section.
   dest=urljoin(url,html.unescape(p[1]));u=urlparse(dest)
   if u.scheme=='https' and u.netloc=='www.sec.gov' and not u.query and not u.fragment and re.fullmatch(r'/enforcement-litigation/trading-suspensions/[A-Za-z0-9-]{1,120}',u.path):
    source=dest
  if not source:raise ValueError('Unexpected official release URL')
  explicit=[]
  for h,label in re.findall(r'<a\b[^>]*href=["\x27]([^"\x27]+)["\x27][^>]*>(.*?)</a>',body,re.S|re.I):
   if clean(label).lower() not in ('order','suspension order','trading suspension order'):continue
   u=official_pdf(url,h,release)
   if u:explicit.append(u)
  if len(set(explicit))>1:raise ValueError('Ambiguous official order link')
  order=explicit[0] if explicit else (source if PDFPATH.fullmatch(urlparse(source).path) else '')
  rows.append((release,published,source,order))
 pages=set()
 for exact in re.findall(r'href=["\x27]([^"\x27]+)["\x27]',text,re.I):
  u=urlparse(urljoin(url,html.unescape(exact)));q=parse_qs(u.query)
  if (u.netloc=='www.sec.gov' and u.path==urlparse(INDEX).path and q.get('year')==[str(year)]
      and q.get('month')==['All'] and len(q.get('page',[]))==1 and q['page'][0].isdigit()):
   pages.add(int(q['page'][0]))
 return rows,pages,raw_count
def inspect_order(order):
 if not order:return ('','','','','','','','','index_only_no_order_link',None)
 b=get(order)
 if len(b)>12_000_000 or not b.startswith(b'%PDF'):raise ValueError('Unexpected SEC order body')
 pdf_sha=hashlib.sha256(b).hexdigest()
 r=subprocess.run(['pdftotext','-','-'],input=b,stdout=subprocess.PIPE,stderr=subprocess.DEVNULL,timeout=25)
 if r.returncode!=0 or not r.stdout.strip():return ('','','','','','','','','order_text_unavailable',pdf_sha)
 content=' '.join(r.stdout.decode('utf-8','replace').split())
 if not re.search(r'Section\s+12\s*\(\s*k\s*\)',content,re.I):
  return ('','','','','','','','','official_pdf_but_order_language_unverified',pdf_sha)
 matches=[]
 for m in WINDOW.finditer(content):
  p=m.groups()
  try:
   a,at,az=to_date(p[4:7]),*fmt_time(p[:4])
   e,et,ez=to_date(p[11:14]),*fmt_time(p[7:11])
   if e>=a and 0<=(e-a).days<=61:matches.append((str(a),at,az,str(e),et,ez))
  except (KeyError,ValueError):continue
 determ=set(matches)
 when=next(iter(determ)) if len(determ)==1 else ('','','','','','')
 ciks=';'.join(sorted(set(re.findall(r'\bCIK\s*(?:No\.?|Number|#)?\s*[:.]?\s*([1-9][0-9]{2,9})\b',content,re.I)),key=int))
 tags=';'.join(code for code,pat in CATS if re.search(pat,content,re.I))
 return (*when,ciks,tags,'sec_order_text_and_explicit_window' if when[0] else 'sec_order_text_window_not_parsed',pdf_sha)
def run(year,out):
 out.mkdir(parents=True,exist_ok=False)
 pages={0};seen=set(); listings={}; audits=[]
 while pages-seen:
  page=min(pages-seen)
  if page>12:raise ValueError('Unexpected SEC listing pagination')
  from urllib.parse import urlencode
  url=INDEX+'?'+urlencode(dict(month='All',page=page,year=year))
  b=get(url); rows,nxt,count=parse_list(b.decode(),url,year)
  if len(rows)!=count or (page and not rows):raise ValueError('Incomplete SEC listing page')
  for x in rows:
   if x[0] in listings and listings[x[0]]!=x:raise ValueError('Conflicting SEC listing row')
   listings[x[0]]=x
  audits.append(dict(index_url=url,sha256=hashlib.sha256(b).hexdigest(),rows=count))
  pages.update(nxt);seen.add(page);time.sleep(.45)
 assert seen==set(range(max(seen)+1))
 p=out/f'SEC_Trading_Suspension_Orders_{year}.csv';states={};receipts=[];orders=[]
 for release,publication,src,order in sorted(listings.values(),key=lambda r:(r[1],r[0])):
  if not START<=publication<=END:continue
  if order:
   result=inspect_order(order); time.sleep(.55)
  else:result=inspect_order('')
  *cols,why,sha=result
  states[why]=states.get(why,0)+1
  receipts.append(dict(sec_release_number=release,order_url=order or None,order_sha256=sha))
  orders.append([release,str(publication),*cols,src,order,why])
 with p.open('w',encoding='utf-8',newline='') as f:
  w=csv.writer(f);w.writerow(COLS);w.writerows(orders)
 b=p.read_bytes()
 (out/'manifest.json').write_text(json.dumps({'status':'PASS','year':year,'source':INDEX,'rows':len(orders),'official_listing_rows':len(listings),'states':states,'listing_pages':audits,'order_receipts':receipts,'file':{'name':p.name,'bytes':len(b),'sha256':hashlib.sha256(b).hexdigest()},'scope':'SEC trading-suspension orders only; not exchange halts or delisting. Availability is SEC index publication date, not effective start or end. Use only later trading sessions. A reason category describes stated regulatory grounds, not proven conduct. Empty timings/CIKs were not reliably parsed.'},indent=2))
 print('Public orders',year,len(orders),states)
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('year',type=int,choices=range(2020,2027));p.add_argument('--out',required=True,type=Path);a=p.parse_args();run(a.year,a.out)
