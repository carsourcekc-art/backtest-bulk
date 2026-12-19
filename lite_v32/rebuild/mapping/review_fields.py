"""Reconcile actual source profiling and a source-specific review of every V32 field.
An overlay plan doesn't count as a published field. Supply release lineage CSV (original_field,lite_fields) after validation.
"""
import argparse,csv,json,re
from collections import defaultdict,Counter
from pathlib import Path

PRICE={'open','high','low','close','high_52wk','low_52wk','high_5yr','low_5yr','dollar_volume','avg_dollar_volume_prior_20'}
SIGNED={'cash':'cash and equivalents','cash_and_equivalents':'cash and equivalents','current_assets':'current assets','current_liabilities':'current liabilities','total_assets':'total assets','assets':'total assets','liabilities':'total liabilities','total_liabilities':'total liabilities','equity':'shareholders equity','stockholders_equity':'shareholders equity','debt_noncurrent':'noncurrent debt','long_term_debt':'long-term debt','total_debt':'total reported debt','total_borrowings':'interest-bearing reported borrowings','revenue':'reported revenue','total_revenue':'reported revenue','eps_diluted':'diluted EPS','eps_basic':'basic EPS','net_income':'net income','net_income_common_stockholders':'net income attributable to common stockholders','operating_cash_flow':'cash from operations','gross_profit':'gross profit','operating_income':'operating income','capex':'capital expenditure','interest_expense':'interest expense','short_term_borrowings':'short-term borrowings','inventory':'inventory','receivables':'current receivables','current_long_term_debt':'current portion of long-term debt'}
BALANCE={'assets','cash','cash_and_equivalents','current_assets','current_liabilities','debt_noncurrent','equity','inventory','liabilities','long_term_debt','receivables','short_term_borrowings','current_long_term_debt'}
TECH={'atr_14_simple':('Redundant','atr_pct','Simple rolling ATR is a different smoothing formula from Wilder; keep the existing normalized ATR rather than exposing two raw-dollar ATR variants.'),'atr_14_wilder':('Already represented','atr_pct','Raw-dollar Wilder ATR is scale dependent; retain its scale-free counterpart instead of copying nominal magnitude.'),'rsi_14_simple':('Redundant','rsi_14_wilder','Simple-window RSI is intentionally distinct from Wilder smoothing; keep Wilder standardized to 14 sessions.'),'macd':('Recoverable','macd_pct_close','Signed EMA12 minus EMA26 measures direction, not histogram alone; use matched-close ratio instead of retrospectively split-scaled dollars.'),'macd_signal_9':('Recoverable','macd_signal_pct_close','Signal line is EMA of MACD; normalize against same-basis close and do not confuse with the difference histogram.'),'true_range':('Redundant','atr_pct','One-bar true range is the unsmoothed ATR input and scale dependent; retain normalized ATR unless a normalized daily range is required.'),'ema_12':('Already represented','macd_histogram_pct_close','EMA12 is one ingredient of MACD; raw EMA price units can embed later split scaling.'),'ema_26':('Already represented','macd_histogram_pct_close','EMA26 is the slow leg of MACD; neither leg is emitted as split-scaled price.'),'avg_daily_volume':('Historically unreliable','avg_volume_prior_20','Generic average-volume field has no stated denominator interval or excluded-current-day rule; do not coalesce with the explicitly prior 20-day mean.'),'total_volume':('Historically unreliable','volume','Confirm venue/session coverage and split treatment; total volume is not automatically identical to daily consolidated volume.'),'beta':('Historically unreliable','beta_252_vs_qqq','Untyped vendor beta may use a different index, lookback or retrospective snapshot; retain explicit historical 252-session QQQ beta.'),'is_delisted':('Historically unreliable','','A final-status flag can reveal a later delisting; preserve all historical rows but only surface a dated, public notice as a catalyst.'),'delisted_at':('Historically unreliable','events','Last trading date is not necessarily the date it was announced; admit only a documented historical listing notice at its publication time.'),'identifier_count':('Unnecessary','','Number of linked identifiers is an ingestion diagnostic, not company/security information.'),'release_partition':('Unnecessary','','Physical partition key identifies storage layout, not information a trader had.'),'price_basis':('Already represented','close','Gate nominal price admissibility with this basis tag; no future split factor is presumed historical.'),'volume_change_1d':('Recoverable','volume_change_1d','Yesterday-to-today share-volume change is distinct from relative volume; require adjacent trading sessions and consistent share units through splits.')}
SEC_META={'sec_accession':'Pairs original SEC numeric facts with the actual filing and version.','sec_facts_accession':'Identify fact-level vintage; accession for an amended fact must stay separate from original report.','sec_facts_accepted_at':'Actual public availability controls when distinct cash/debt facts become usable.','sec_accepted_et':'Filing acceptance timestamp controls first availability and cannot be replaced with the fiscal period end.','sec_current_assets_period_end':'Bind current asset value to its own balance-sheet observation, not an unrelated income statement quarter.','accepted_at':'Actual filing timestamp gates report availability; never interpret as the metric value.','disclosed_on':'Date-only financial disclosure is eligible from the next trading session unless a pre-close timestamp is established.','filing_accession':'Deduplicate same SEC filing and link fact/period evidence; not a screening metric.','filing_date':'Date-only publication evidence, not the period being measured.','period_end':'Report measurement cutoff; keep distinct from publication to prevent leakage.','reporting_period_end':'Measurement period for reported numeric facts; acts as a compatibility check, not the publication date.','short_interest_available_date':'Publication/eligibility date controls market visibility, not the date balances were settled.','short_interest_settlement_date':'Settlement is the observation date; not the first date screeners could see the balance.','syncster_interest_public_day':'Public short-interest date gates the value when linked to the same settlement report.','syncster_interest_source_day':'Vendor short-interest observation key; distinguish from public release day.','finra_published_on':'Use the release date of this FINRA short-interest report, not its settlement date.','finra_settlement':'Match half-monthly short position to its settlement before combining any shares.','short_volume_source_date':'Daily short-sale flow must reflect the public publication schedule and source venue.','syncster_volume_source_day':'Date associated with daily short-sale volumes; cannot serve as half-monthly short-interest vintage.'}
SHORT={'short_shares':('short_interest_shares','Open short positions, not daily flow; use report publication, security class and settlement.'),'finra_fill_short_shares':('short_interest_shares','FINRA report shares, not short-traded volume; require same historical symbol/security and report first publication.'),'short_interest_pct_shares_outstanding':('short_interest_pct_shares','Denominator is shares outstanding, not float; require both inputs visible and compatible on that date.'),'short_interest_age_days':('short_interest_age_days','Age signals report vintage only; if no admitted share count or percentage, age must not imply a known value.'),'short_interest_observed':('short_interest_shares','Availability flag is evidence, not a fallback number or a proof of a zero-position report.'),'short_volume_observed':('short_volume','Evidence that flow was observed, not an estimate of short positions.'),'finra_fill_days_to_cover':('days_to_cover','Use published FINRA ratio of report short shares to its stated average daily volume, not a different rolling volume definition.'),'days_to_cover':('days_to_cover','Use exact report ratio when dated or positive prespecified volume denominator; never divide by missing/zero.'),'finra_short_report_avg_daily_volume':('days_to_cover','Metadata denominator specific to FINRA days to cover; cannot silently replace regular session prior twenty-day mean.'),'finra_short_interest_change_pct':('short_interest_change_pct','Change in half-monthly open short shares; validate previous settlement and a comparable split/share basis.'),'short_exempt_volume':('short_exempt_volume','Legally exempt short-sale flow is a subset, not total short volume or outstanding short interest.'),'short_volume':('short_volume','Daily short-sale flow, not the number of open short positions; retain original tape/venue scope.'),'short_volume_ratio':('short_volume_ratio','Require matching venue denominator; do not mix FINRA reporting facilities with full-market consolidated volume.')}
IDENT={'ticker':'Historical ticker in the original stock-date key; reusable symbols are not permanent IDs.','trade_date':'Original local trading session key, not publication UTC date.','company':'Issuer or security display name; validate dated identifier link and avoid applying successor names retroactively.','sec_registrant_name':'Historical SEC registrant name if its filing was already public; not always the security marketing name.','exchange':'Historical listing venue when dated; current venue must not overwrite previous listings.','sector':'Keep the available issuer sector, without pretending a present-day reclassification was observable historically.','industry':'Point-in-time industry is distinct from broad sector; dated issuer evidence required for missing values.','quote_type':'Security type helps distinguish operating equity from funds, preferred, warrants and receipts; preserve historical class.','isin':'Security-level identity, not automatically stable through corporate action or share-class change.','sec_cik':'SEC issuer identity, not necessarily a unique security or class.','cik':'Join to historical issuer filings; resolve disagreement with SEC CIK, not today’s ticker lookup.'}
NEWS_ROOTS=('alea_','fda_','ftc_','nport_','sec13f_','zip8k_','edgar_','ccfinance_','edaschau_','luckycat_','fenrix_','fnspid_','tickertick_','baseline_news_','baseline_latest_news_','pre_tickertick_','defeatbeta_latest_news_','defeatbeta_news_','alphadojo_new_','alphadojo_analyst_','alphadojo_event_','alphadojo_corporate_','alphadojo_latest_','form_d_','form144_','rega_','sec_litigation_','sec_suspension_','sec_original_earnings_','sec_13d_','sec_13g_','sec_exit_','sec_going_','sec_tender_','sec_insider_','late','supplemental_news','supplemental_sec','jan24_','edt_','news_','bdc_')
NEWS_LABELS={'fda':'FDA regulatory records (decision date is not public notice date)','ftc':'FTC competition release (allegation, settlement, and completed outcome remain distinct)','form_d':'SEC notice of exempt offering (not cash raised)','form144':'SEC proposed sale notice (not an executed sale)','rega':'Regulation A action (offering proposal vs completed issuance)','sec_litigation':'dated litigation disclosure (allegation vs judgment)','sec_suspension':'SEC suspension order (announcement vs effective interval)','sec_13d':'issuer Schedule 13D filing or amendment','sec_13g':'issuer Schedule 13G disclosure','sec_original_earnings':'earnings release filing (not implied surprise or guidance direction)','alea':'issuer filing archive (dedupe accession and preserve event subtype)','alphadojo':'analyst/issuer event archive (publisher, broker, target, rating and exact source-date evidence)','zip8k':'original SEC 8-K item archive (distinguish filing class from confirmed event terms)','edgar':'EDGAR filing history (document category is not a headline)','ccfinance':'captured article URLs (a URL alone is not a headline or proof of event)','nport':'N-PORT partial reported fund holdings’ public snapshot','sec13f':'13F partial manager holdings; not market ownership percent','sec_insider':'SEC Form 4 disclosure; purchases/sales differ from options, grants and other codes','supplemental':'supplemental extracted archive; reconcile exact filing/article and date','defeatbeta':'DefeatBeta article archive','fnspid':'FNSPID archived news records','fenrix':'Fenrix article archive','tickertick':'TickerTick archived news records','edaschau':'Edaschau/Yahoo news archive','luckycat':'Luckycat archive; require direct ticker mention, not inferred related stock','jan24':'verified January Year 3 archive supplement','edt':'Trade the Event press releases','bdc':'BDC reported portfolio disclosures; not ordinary-company float or direct catalyst without a public event'}
def description(n):return n.replace('_',' ')
def rec(status,target,reason,proof=''):
 return status,target,reason,proof
def review(n,old):
 name=description(n)
 if n in IDENT:return rec('Already represented' if old else 'Recoverable',old or {'cik':'sec_cik','sec_cik':'sec_cik','quote_type':'security_type','isin':'isin','sec_registrant_name':'company'}.get(n,n),IDENT[n],'Historical security/issuer evidence; never project current identity backward.')
 if ('market_cap' in n or n.startswith(('cap_gap_','cap_source_','cap_group','cap_close_','syncster_cap_','defeatbeta_cap_'))) and n not in ('supplemental_market_cap_date','supplemental_observed_market_cap'):
  return rec('Already represented','market_cap;market_cap_category;market_cap_quality',f'{name.capitalize()} is a cap value, alternative source, or lineage component; cannot replace any existing value, estimate, category or quality flag.','Compare locked baseline columns separately by exact ticker/date.')
 if n in SEC_META:return rec('Already represented',old or ('short_interest_shares' if any(x in n for x in ('short','interest','finra')) else 'quarter_public_date'),SEC_META[n],'Auxiliary evidence stays in source lineage; no extra numeric feature.')
 if n in SHORT:return rec('Already represented' if old else 'Recoverable',old or SHORT[n][0],SHORT[n][1])
 if n in TECH:return rec(*TECH[n])
 if n in PRICE:
  return rec('Recoverable',old or n,f'{name.capitalize()} is an absolute-share-price or USD turnover measure; admissible only with confirmed contemporaneous nominal share basis.','Use independently dated unadjusted prices or split reconstruction checked against nominal observations. Grade-only adjusted prices stay separate.')
 if n in ('shares','shares_as_of','shares_outstanding_with_defeatbeta','defeatbeta_sec_corroborated_shares','syncster_shares_filed_day','defeatbeta_shares_anchor_date','defeatbeta_shares_date_uncertain','defeatbeta_shares_uses_later_anchor'):
  return rec('Recoverable','shares_outstanding',f'{name.capitalize()} is count or evidence for actual common shares outstanding, not weighted-average shares or float.','Require filing publication before screen and matched share class; reject later/uncertain anchor.')
 if n in ('supplemental_market_cap_date','supplemental_observed_market_cap'):
  return rec('Already represented','market_cap;market_cap_category;market_cap_quality','Supplemental vendor observation or date must not be substituted for any existing locked cap.','Validate unchanged baseline all rows.')
 if n.startswith(('sec_notes_','alphadojo_stockinfo_','alphadojo_legacy_fill_')):
  if n.startswith('sec_notes_'):
   return rec('Unnecessary','',f'{name.capitalize()} describes the filing-note indexing or available segment identifiers, not the numeric segment measure. Leave in master unless linked to a vetted, dated fact.','Do not infer values from counts or unlabeled member identifiers.')
  return rec('Already represented','company;sector;industry;security_type',f'{name.capitalize()} is profile matching/provenance, not an independent identity feature.','Historical market visibility must be supported; refuse retrospective profiles.')
 if n.startswith(('nport_','sec13f_')):
  label=NEWS_LABELS[n.split('_')[0]]
  if n.endswith(('cusip','isin','class_hint')):
   return rec('Already represented','isin;sec_cik',f'{name.capitalize()} helps match security class for {label}; do not overwrite historical IDs.')
  if 'date' in n or 'period' in n or 'age_days' in n or n.endswith('snapshot'):
   return rec('Already represented',old or 'reported_fund_holding_shares_partial',f'{name.capitalize()} controls vintage of {label}. Fund/manager positions refer to earlier reporting periods.')
  return rec('Already represented' if old else 'Recoverable',old or 'nport_reported_fund_series' if 'nport' in n else old or 'reported_fund_holding_shares_partial',f'{name.capitalize()} from {label}. Do not sum overlapping 13F and N-PORT or recast lot/fund counts as stake percentages.')
 if n=='alphadojo_newly_visible_source_rows':return rec('Unnecessary','','AlphaDojo report-row arrival count measures source processing traffic, not earnings or distinct dated issuer catalysts. Use attributed release IDs to deduplicate report events.')
 if n.startswith(NEWS_ROOTS) or n in ('analyst_action','matched_8k_30d','sec_filings_30d','last_bdc_public_on','last_form_d_filed_on','last_rega_filed_on'):
  src=next((val for key,val in sorted(NEWS_LABELS.items(),key=lambda x:-len(x[0])) if n.startswith(key+'_')), 'the original headline/filing archive')
  if re.search('_([179]|30|90)d$',n) and not re.search('latest|ids|keys|url|target|broker|rating',n):
   return rec('Already represented','events;major_catalyst_count_7d;major_catalyst_count_30d;major_catalyst_count_90d',f'{name.capitalize()} is an archive-specific rolling count for {src}. Rolling counts overlap and cannot be summed or replayed as distinct filings.','Recompute requested windows from canonical admissible events; never treat null as no reported event.')
  if any(x in n for x in ('url','accession','timestamp','event_id','publisher','source','public','filing_date','accept','report_date','notice_on','issued_on','posted_on','application_id','release_number','uuid')):
   return rec('Already represented','events',f'{name.capitalize()} is event attribution, link, identifier, or timing evidence for {src}, not a separate signal. Keep matched source/date/ID in event payload, private lineage for unsupported or ambiguous links.','Require issuer, event ID/title, and first eligible publication to match. Timestamp, if documented, takes precedence over bare date.')
  if 'insider' in n and n!='sec_insider_transactions':
   target=old or ('net_insider_value' if 'value' in n else 'net_insider_shares' if 'shares' in n else 'events')
   return rec('Already represented' if old else 'Recoverable',target,f'{name.capitalize()} from {src}. Value missing is not zero and amendment notices should not double count earlier filings.','Verify trade code, public filing cutoff, and unit/basis before any netting.')
  if 'bdc' in n:
   return rec('Historically unreliable','events',f'{name.capitalize()} is tied to BDC-specific reporting, not a general public-equity float or announced event.','Only include independently dated material disclosure and genuine unit meaning.')
  return rec('Recoverable','events',f'{name.capitalize()} is a distinct event attribute or dated disclosure from {src}. Preserve attributed factual detail instead of copying rolling/latest duplicate text.','Require archived record-level identity and public date; do not infer from enclosing stock date.')
 m=re.match(r'sec_y([1-6])_fill_(.+)',n)
 if m:
  term=m.group(2).removesuffix('_quarter')
  target='quarter_'+{'debt_noncurrent':'debt_noncurrent','receivables_current':'receivables','liabilities':'liabilities'}.get(term,term)
  return rec('Recoverable',target,f'Year {m.group(1)} SEC fill of {SIGNED.get(term,description(term))}; year-sliced source can supply equivalent historical observations, but year tag itself is not availability.','Use matched reporting basis, accession, filing cutoff and compatible currency; standalone quarter flows, not cumulative YTD.')
 m=re.match(r'(syncster|alphadojo)_(quarter|annual|cumulative)_(.+)',n)
 if m:
  src,horizon,term=m.groups()
  if term in ('accession','filed','public_on','period_end','report_period_end','report_period_name','release_id','currency','accounting_standard','accounting_start_date','org_type','security_name'):
   return rec('Already represented',old or ('quarter_public_date;quarter_end' if horizon=='quarter' else 'annual_revenue'),f'{src.title()} {horizon} {description(term)} binds issuer, currency, reporting scope or first visibility, not another fundamental value.','Require corresponding report package; never use period end as publication.')
  if horizon=='cumulative':
   return rec('Redundant','',f'AlphaDojo cumulative {description(term)} has a different reporting span from standalone quarter; do not coalesce even where the names match.','Flow derivation is allowed only from two comparable dated reports with matching fiscal start and scope; never difference ratios or EPS blindly.')
  termmap={'total_operating_revenue':'revenue','gross_profit_amount':'gross_profit','net_profit_attr_parent':'net_income_parent','total_operating_rev_yoy':'revenue_yoy'}
  dest=horizon+'_'+termmap.get(term,term)
  if term.startswith(('bank_','loan_','deposit_','premium_')) or term=='capitial_ratio':
   return rec('Recoverable',dest,f'{src.title()} {horizon} {description(term)} is a financial-sector metric, not a general corporate liquidity or profitability substitute.','Only admit for relevant industry with report date, scope, currency, and denominator definitions verified.')
  if horizon=='annual' and not old:
   return rec('Redundant',dest,f'{src.title()} as-filed annual {description(term)} remains useful for annual analysis but is not interchangeable with quarterly {description(term)}. Keep master detail unless distinct screening benefit is validated.','Do not fill quarter blanks with annual measures.')
  return rec('Already represented' if old else 'Recoverable',old or dest,f'{src.title()} {horizon} {description(term)} can populate only an equivalent {horizon} metric. Basic and diluted EPS, company and parent-only income, ratios and raw values remain distinct.','Require known filing/release date, report scope, currency and documented units.')
 if n.startswith(('companyfacts_','cf_v11_')):
  term=n.removeprefix('companyfacts_').removeprefix('cf_v11_').removesuffix('_public_on').removesuffix('_usd')
  if n.endswith('_public_on'):
   return rec('Already represented',old or 'recent_reported_'+term,f'Public release date for the SEC CompanyFacts {description(term)} observation. Used as evidence, not a numeric measure.')
  target=old or ('recent_reported_'+term)
  return rec('Already represented' if old else 'Recoverable',target,f'SEC CompanyFacts {description(term)} is a discrete tagged concept. Keep exact concept, currency, duration and filing vintage rather than merging nearby names.','Do not add lease debt to reported debt if already included. Contract liabilities, deferred revenue and goodwill are not independent corporate news.')
 if n.startswith('defeatbeta_balance_') or n.startswith('defeatbeta_quarter_') or n=='defeatbeta_confirmed_current_ratio' or n=='defeatbeta_sec_filed_on':
  term=re.sub(r'^defeatbeta_(?:balance_|quarter_|confirmed_|sec_)','',n);dest='quarter_'+term
  if term=='filed_on':return rec('Already represented','quarter_public_date','Only the matched SEC filing date can establish availability of the DefeatBeta value; unmatched vendor period dates cannot.')
  return rec('Recoverable',dest,f'DefeatBeta {description(term)} may fill a matching definition using a same-period SEC filing corroboration. Preserve explicit common-stockholder and minority-interest distinctions.','Do not assume all vendor rows have a proven public date or treat quarterly filing as proof of every vendor number.')
 if n.startswith('zalize_'):
  term=n.removeprefix('zalize_')
  if term in ('period_end','public_on'):return rec('Already represented','quarter_public_date;quarter_end',f'Zalize {description(term)} supports exact reporting period and earlier release match; not a stand-alone screening metric.')
  return rec('Recoverable','quarter_'+term.removeprefix('calc_'),f'Zalize {description(term)} may supplement corresponding quarter measure only with reconciled first-public date, duration, issuer and units. Calculated and vendor growth rates must agree in definition.','For undated financial values retain source sidecar, not historical screening. Null denominator or incomparable fiscal periods yield null.')
 if n.startswith(('operating_cash_flow_prior_','capital_expenditures_prior_')) or n.endswith('_quarter_method') or n.startswith('supplemental_financial_'):
  return rec('Already represented',old or ('quarter_operating_cash_flow;quarter_capex' if 'supplemental' not in n else 'quarter_public_date;quarter_end'),f'{name.capitalize()} validates historical filing/intent or de-cumulation provenance. Not an independent financial value.','Both current YTD and prior YTD accessions must be known before a standalone quarter difference.')
 if n.startswith('sec_filing_calc_'):
  term=n.removeprefix('sec_filing_calc_')
  return rec('Recoverable','quarter_'+term,f'Calculated SEC {description(term)} is admissible only when both components were published for compatible periods and debt definition is unchanged.','Ratios using borrowing, liabilities, leases or reported debt are not equivalents. Positive denominator where economically meaningful.')
 if n in ('quarter_operating_cash_flow','operating_cash_flow_quarter','capital_expenditures_quarter','free_cash_flow_quarter','cash_burn_last_quarter','cash_runway_months_estimated','working_capital','net_debt_using_reported_total_borrowings','total_borrowings_to_cash_ratio'):
  targets={'operating_cash_flow_quarter':'quarter_operating_cash_flow','capital_expenditures_quarter':'quarter_capex','free_cash_flow_quarter':'quarter_free_cash_flow','cash_burn_last_quarter':'cash_runway_months_estimated','working_capital':'working_capital','net_debt_using_reported_total_borrowings':'net_debt_using_reported_total_borrowings','total_borrowings_to_cash_ratio':'total_borrowings_to_cash_ratio'}
  return rec('Recoverable',old or targets.get(n,n),f'{name.capitalize()} can be derived without introducing future information only from compatible public filings. Keep negative cash flow distinct from capex or net debt.','Runway requires positive cash and observed net burn; FCF requires same-period positive capex outflow.')
 if n.startswith(('sec_','reported_','additional_','supplemental_','syncster_verified_vendor_')) or n in SIGNED or n in ('net_margin','gross_margin','revenue_growth_yoy','current_ratio','equity','eps_basic','eps_diluted'):
  term=re.sub(r'^(sec_|reported_|additional_|supplemental_|syncster_verified_vendor_)','',n)
  if n=='sec_period_end':return rec('Already represented','quarter_end','Period end pairs values from the same SEC report; this does not reveal the release date.')
  label=SIGNED.get(term,description(term))
  return rec('Already represented' if old else 'Recoverable',old or 'quarter_'+term,f'{name.capitalize()} is source evidence for {label}, not necessarily the same GAAP duration, consolidation, or unit as another named field. Match exact concept and prevent stale amendments from rewriting earlier rows.','Require public filing and matched reporting period. Absence of those links is a historical blocker, not absence of data.')
 if n in ('price_to_book','price_to_earnings'):
  return rec('Historically unreliable',n,f'{name.capitalize()} is definition-sensitive. A vendor ratio of unknown vintage, fiscal span or book/equity definition cannot be merged.','Recompute using known contemporary price/cap and same issuer dated book/earnings denominator, not later or hidden financials.')
 if re.match(r'^(rsi_|atr_|adx_|bb_|sma_|ema_|plus_di_|minus_di_|macd|return_|intraday_|overnight_|open_to_|pct_from_|volatility_|relative_|stochastic_|volume$|dollar_|avg_)',n):
  return rec('Already represented' if old else 'Recoverable',old or n,f'{name.capitalize()} is a separately defined trading signal. Preserve exact window and prior-day cutoff; do not substitute a similarly named indicator with a different horizon or smoothing.','Use only same-security, split-consistent trailing windows; full-day metrics are eligible after the session.')
 if old:return rec('Already represented',old,f'{name.capitalize()} is an existing mapped input, with target-specific admissibility in the prior Lite dictionary. Retain the existing accepted observations.')
 raise KeyError(f'Unreviewed source field: {n}')

def read(path):
 with path.open(newline='') as f:return list(csv.DictReader(f))
def write(path,fields,rows):
 tmp=path.with_suffix('.tmp')
 with tmp.open('w',newline='') as f:
  w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(rows)
 tmp.replace(path)
def run(a):
 a.out.mkdir(parents=True,exist_ok=True)
 original=read(a.mapping);old= {x['field']:x for x in read(a.old_coverage)}
 pins={x['partition']:x for x in json.loads(a.index.read_text())['partitions']}
 rows=len(original);seen=set()
 profiles={}
 for f in sorted(a.profiles.glob('*.json')):
  j=json.loads(f.read_text());p=pins[j['partition']]
  assert j['sha256']==p['sha256'] and j['rows']==p['rows'] and len(j['populated'])==p['fields']
  profiles[j['partition']]=j
 if a.require_full and len(profiles)!=len(pins):raise RuntimeError(f'Master partition coverage incomplete: {len(profiles)}/{len(pins)}')
 profs=defaultdict(lambda:{'fields':Counter(),'nonnull':Counter(),'present':Counter(),'rows':0})
 coltypes=defaultdict(set)
 for name,j in profiles.items():
  yr='Year'+name[4];cy=name[6:10]
  for g in ['All',yr,cy]:
   p=profs[g];p['rows']+=j['rows'];p['fields'].update(j['populated']);p['nonnull'].update(j['nonnull']);p['present'].update(j['type'].keys())
  for c,t in j['type'].items():coltypes[c].add(t)
 if profiles:
  assert set(profs['All']['fields']).issubset(x['original_field'] for x in original)
 expected=sum(x['rows'] for x in pins.values())
 if a.require_full:assert set(profs['All']['fields'])=={x['original_field'] for x in original} and profs['All']['rows']==expected
 release={} if not a.release_lineage else {x['original_field']:x for x in read(a.release_lineage)}
 new={} if not a.new_coverage else {x['field']:x for x in read(a.new_coverage)}
 result=[]
 kw=[]
 for x in original:
  n=x['original_field'];assert n not in seen;seen.add(n)
  status,target,reason,proof=review(n,x['lite_fields'])
  baseline=[(k,old[k]['coverage_pct']) for k in map(str.strip,x['lite_fields'].split(';')) if k in old]
  actual=release.get(n,{}).get('lite_fields','')
  roles=release.get(n,{}).get('stage_modes','')
  final_targets=[(z,new[z]) for z in map(str.strip,actual.split(';')) if z in new]
  if actual:
   disposition='Included in screening output or validated input lineage'
  elif baseline:
   disposition='Prior screening input; exact new lineage not yet supplied'
  elif not a.release_lineage:
   disposition='Review complete; final inclusion requires validated release lineage'
  elif status=='Unnecessary':
   disposition='Not screened; source retained in the unchanged master'
  elif status in ('Redundant','Already represented'):
   disposition='Not duplicated as an independent screening column'
  elif len(profiles)==len(pins) and not profs['All']['fields'][n]:
   disposition='No populated original observations in this scope'
  else:
   disposition='Not admitted: required historical or definition evidence was not demonstrated for a validated output'
  if status=='Recoverable' and actual:status='Reviewed input or evidence'
  result.append(dict(original_field=n,original_type=';'.join(sorted(coltypes[n])),review_category=status,previous_lite_fields=x['lite_fields'],previous_lite_coverage_pct='; '.join(f'{k}: {v}' for k,v in baseline),candidate_lite_fields=target,new_lite_fields_confirmed=actual,confirmed_roles=roles,rebuilt_target_coverage_pct='; '.join(f"{k}: {v['rebuilt_coverage_pct']}" for k,v in final_targets),target_missing_values_recovered='; '.join(f"{k}: {v['recovered']}" for k,v in final_targets),final_disposition=disposition,individual_reason=reason,evidence_rule=proof,master_populated=profs['All']['fields'][n] if profiles else '',master_nonnull=profs['All']['nonnull'][n] if profiles else '',master_coverage_pct=round(100*profs['All']['fields'][n]/expected,8) if len(profiles)==len(pins) else '',master_missing=expected-profs['All']['fields'][n] if len(profiles)==len(pins) else '',physical_partitions_with_field=profs['All']['present'][n],profiled_stock_dates=profs['All']['rows'],physical_partitions_profiled=len(profiles),physical_partitions_expected=len(pins)))
  for k,p in sorted(profs.items()):
   if not p['rows']:continue
   kw.append(dict(original_field=n,period=k,rows_profiled=p['rows'],physical_partitions_with_field=p['present'][n],nonnull=p['nonnull'][n],populated=p['fields'][n],missing=p['rows']-p['fields'][n],coverage_pct=round(100*p['fields'][n]/p['rows'],8),profile_scope='Complete' if len(profiles)==len(pins) else 'Partial'))
 assert len(result)==rows==949
 write(a.out/'Original_Field_Review.csv',list(result[0]),result)
 if kw:write(a.out/'Original_Field_Coverage_By_Year.csv',list(kw[0]),kw)
 (a.out/'Mapping_Validation.json').write_text(json.dumps({'reviewed':rows,'profiled_partitions':len(profiles),'expected_partitions':len(pins),'expected_stock_dates':expected,'profiled_stock_dates':profs['All']['rows'],'review_categories':Counter(x['review_category'] for x in result),'release_lineage_supplied':bool(a.release_lineage),'new_coverage_supplied':bool(a.new_coverage)},indent=2)+'\n')
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--mapping',required=True,type=Path);p.add_argument('--old-coverage',required=True,type=Path);p.add_argument('--index',required=True,type=Path);p.add_argument('--profiles',required=True,type=Path);p.add_argument('--out',required=True,type=Path);p.add_argument('--release-lineage',type=Path);p.add_argument('--new-coverage',type=Path);p.add_argument('--require-full',action='store_true');run(p.parse_args())

