"""Emit conservative original-field lineage from documented enabled transforms.

Filename/column membership is not enough: a documented direct input, gate, or legacy preserved
dependency is required. Raw source archives may fill the same Lite concept without reading the
analogous original daily column. This tool does not classify those original columns as consumed.
"""
from collections import defaultdict
from pathlib import Path
import argparse,csv,json

def load(p):
 with p.open(newline='') as f:return list(csv.DictReader(f))
def write(p,cols,rows):
 t=p.with_suffix('.tmp')
 with t.open('w',newline='') as f:
  x=csv.writer(f);x.writerow(cols);x.writerows(rows)
 t.replace(p)
def main(a):
 maps=load(a.mapping)
 old={x['field'] for x in load(a.old_coverage)}
 original={x['original_field'] for x in maps}
 cfg=json.loads(a.config.read_text())
 final=old.union(cfg['types'])
 paths={x['path'] for x in cfg['overlays']}
 stages={s for s,ending in (
 ('fund','/fund/monthly'),('alpha','/fund/alpha'),('short','/fund/extra'),('cashflow','/cashflow/monthly'),
 ('technicals','/tech/monthly'),('share_growth','/tech/shares'),('short_pct','/tech/short_pct'),
 ('events','/events/frozen/monthly'),('lookback','/lookback')) if any(p.endswith(ending) for p in paths)}
 links=defaultdict(set)
 def add(s,sources,targets,role,definition):
  if s!='prior_lite' and s not in stages:return
  for source in sources.split():
   if source not in original:continue
   for target in targets.split():
    if target in final:links[source].add((target,s,role,definition))
 for x in maps:
  old_targets=' '.join(t.strip() for t in x['lite_fields'].split(';') if t.strip())
  add('prior_lite',x['original_field'],old_targets,'retained lineage',
      'Previously documented original source or eligibility evidence. Existing accepted Lite values are retained; market cap remains locked.')
 add('technicals','open','open','observed value','Source OHLC open scaled to nominal dollars only where independent price basis check passes.')
 add('technicals','high','high','observed value','Source OHLC high scaled on the same corroborated basis as close.')
 add('technicals','low','low','observed value','Source OHLC low scaled on the same corroborated basis as close.')
 add('technicals','close','close dollar_volume avg_dollar_volume_prior_20 relative_strength_21d relative_strength_63d','value or calculation input','Nominal close scale independently corroborated. Relative strength uses same-basis comparison against the historical QQQ session series.')
 add('technicals','price_basis','open high low close dollar_volume avg_dollar_volume_prior_20 relative_strength_21d relative_strength_63d','eligibility evidence','Nominal price basis and consistent same-security stock-return windows are validated separately.')
 add('technicals','volume','dollar_volume avg_dollar_volume_prior_20','calculation input','Admitted only when share unit and contemporaneous nominal price quote use compatible scale.')
 add('technicals','isin sec_cik','avg_dollar_volume_prior_20 relative_strength_21d relative_strength_63d','identity evidence','Requires continuous trailing session count and consistent security identifier.')
 add('share_growth','isin sec_cik','shares_outstanding_growth_yoy_pct','identity evidence','Match historical same-security episode; growth values use separately SEC corroborated shares observations and dated report pairs.')
 add('share_growth','defeatbeta_sec_corroborated_shares defeatbeta_sec_filed_on defeatbeta_shares_anchor_date','shares_outstanding_growth_yoy_pct','integrated source lineage','Uses corresponding saved SEC corroborated DefeatBeta anchors, their disclosure dates and consistent split normalization; no cap changes.')
 add('fund','isin','historical_isin','observed value','Validate security identifier format on the original historical stock-date record.')
 add('fund','sec_cik','historical_sec_cik','observed value','Valid positive historical CIK on the stock-date record, not a unique share class identifier.')
 qmetrics='assets equity liabilities current_assets current_liabilities cash long_term_debt revenue gross_profit operating_income net_income eps_basic eps_diluted operating_cash_flow investing_cash_flow financing_cash_flow capex'
 for term in qmetrics.split():
  add('fund','syncster_quarter_'+term,'quarter_'+term,'previous-field gate','Existing published comparable quarter value is checked before creating a blank-only SEC fallback; it is not recounted as recovered.')
 for src,term in [('total_operating_revenue','revenue'),('gross_profit_amount','gross_profit'),('eps_basic','eps_basic'),('eps_diluted','eps_diluted')]:
  add('fund','alphadojo_quarter_'+src,'quarter_'+term,'previous-field gate','Existing published USD quarter value is considered before blank-only SEC fallback.')
  add('alpha','alphadojo_quarter_'+src,'quarter_'+term,'blank-only direct fallback','Finite equivalent AlphaDojo value admitted when earlier public USD source covers exactly the same dated quarter, the corresponding Syncster field is blank, and the final prior Lite value is missing.')
  add('alpha','syncster_quarter_period_end syncster_quarter_filed alphadojo_quarter_report_period_end alphadojo_quarter_public_on alphadojo_quarter_currency','quarter_'+term,'quarter/eligibility evidence','Exact equivalent fiscal reporting period, both source publication days earlier than the trade date, US dollars, and no false annual/YTD fallback.')
 for term in 'revenue net_income eps_diluted operating_cash_flow'.split():
  add('fund','syncster_annual_'+term,'annual_'+term,'previous-field gate','Existing annual filing values and periods gate recovery; annual and quarter not pooled.')
 add('fund','sec_cik','company quarter_end quarter_public_date shares_outstanding quarterly_revenue_yoy quarter_eps_diluted_yoy_pct quarter_eps_basic_yoy_pct '+' '.join('quarter_'+x for x in qmetrics.split()),'identity evidence','Historical CIK joins dated SEC report packages with matched fiscal periods, and does not prove share-class identity.')
 add('fund','syncster_quarter_period_end syncster_quarter_filed alphadojo_quarter_report_period_end alphadojo_quarter_public_on alphadojo_quarter_currency','quarter_end quarter_public_date quarterly_revenue_yoy quarter_eps_diluted_yoy_pct quarter_eps_basic_yoy_pct '+' '.join('quarter_'+x for x in qmetrics.split()),'eligibility evidence','Use displayed quarter period basis and determine whether a previously visible source blocked a fallback; never use period end alone as publication.')
 add('fund','syncster_annual_filed syncster_annual_period_end','annual_revenue annual_net_income annual_eps_diluted annual_operating_cash_flow','eligibility evidence','Existing annual acceptance day and annual reporting period decide correct report matching.')
 add('fund','accepted_at sec_registrant_name','company','previous-field gate','A historically visible registrant name blocks replacement by a new as-of historical SEC registrant name.')
 add('fund','syncster_quarter_shares_outstanding','shares_outstanding','previous-field gate','A previously visible common share count blocks a later-source replacement; no weighted average substitutes.')
 add('fund','defeatbeta_sec_corroborated_shares defeatbeta_sec_filed_on defeatbeta_shares_date_uncertain defeatbeta_shares_uses_later_anchor','shares_outstanding','integrated source lineage','Only dated SEC corroborated counts admitted; unknown timing or later observations excluded.')
 add('fund','companyfacts_cash_usd companyfacts_cash_public_on','quarter_cash','integrated source lineage','Same-period and earlier public SEC CompanyFacts cash is an independent support for a blank value.')
 add('fund','companyfacts_debt_noncurrent_usd companyfacts_debt_noncurrent_public_on','quarter_long_term_debt','integrated source lineage','Same-period earlier public SEC CompanyFacts noncurrent debt; does not replace short-term borrowings.')
 for z,f in [('assets','assets'),('liabilities','liabilities'),('stockholders_equity','equity'),('cash_and_equivalents','cash')]:
  add('fund','zalize_'+z+' zalize_public_on zalize_period_end','quarter_'+f,'integrated source lineage','Saved Zalize balance fact considered only if independently matched to same-period same-value SEC USD snapshot and public by decision time. No Zalize flows admitted blindly.')
 add('fund','finra_fill_short_shares finra_published_on finra_settlement','short_interest_shares short_interest_age_days short_interest_change_pct short_interest_days_to_cover','integrated source lineage','FINRA report quote and settlement/public date comparability required; standalone flow differs.')
 add('fund','finra_short_interest_change_pct','short_interest_change_pct','integrated source lineage','Use only change tied to the selected FINRA settlement and matching observation.')
 add('fund','finra_fill_days_to_cover finra_short_report_avg_daily_volume','short_interest_days_to_cover','integrated source lineage','Use matching public report or its own denominator.')
 add('fund','syncster_interest_source_day syncster_interest_public_day','short_interest_shares short_interest_pct_shares short_interest_age_days short_interest_days_to_cover','integrated source lineage','Only use comparative report observation when settlement and earlier public dates match.')
 add('fund','syncster_shares_filed_day','short_interest_pct_shares','integrated source lineage','Precomputed Syncster percent requires denominator reporting day available before trade date.')
 add('short','short_shares','short_interest_shares short_interest_days_to_cover','prior master recovery','Previously integrated master value restored only with same ticker/date/partition, settlement-derived age, and matching V32 report release day.')
 add('short','short_interest_available_date short_interest_settlement_date short_interest_age_days','short_interest_shares short_interest_days_to_cover','eligibility evidence','Stock-date recovery must confirm the same report and that publication precedes the trade date.')
 add('short','days_to_cover','short_interest_days_to_cover','prior master recovery','Retain reported cover ratio only when original shares and dated report match proven current observation.')
 for s in ('short','fund'):
  add(s,'sec_insider_purchases sec_insider_sales sec_insider_purchase_reported_shares sec_insider_sale_reported_shares','net_reported_insider_shares','value or calculation input','Disclosed P/S realized share net only when side-specific counts and complete single purchase/sale details support the quantity.')
  add(s,'sec_insider_purchases sec_insider_sales sec_insider_purchase_known_value sec_insider_sale_known_value sec_insider_purchases_without_value sec_insider_sales_without_value','net_reported_insider_value_usd','value or completeness evidence','Only complete disclosed P/S legs; an explicitly absent side can contribute zero but unpriced or unknown active sides cannot.')
 add('cashflow','sec_cik syncster_quarter_period_end syncster_quarter_filed alphadojo_quarter_public_on alphadojo_quarter_report_period_end alphadojo_quarter_currency','quarter_operating_cash_flow quarter_investing_cash_flow quarter_financing_cash_flow quarter_capex quarter_free_cash_flow quarter_free_cash_flow_margin_pct quarter_cash_runway_months','identity/cadence evidence','Dated issuer and reporting-period evidence binds source SEC cash observations or a supported YTD difference.')
 for term in 'operating_cash_flow investing_cash_flow financing_cash_flow capex'.split():
  add('cashflow','syncster_quarter_'+term,'quarter_'+term,'previous-field gate','Current already accepted quarter flow is preserved; new SEC-derived value only fills blanks.')
 add('cashflow','syncster_quarter_operating_cash_flow syncster_quarter_capex syncster_quarter_free_cash_flow','quarter_free_cash_flow quarter_free_cash_flow_margin_pct quarter_cash_runway_months','calculation input','Use admissible actual quarter cash flows and separately keep previous FCF.')
 add('cashflow','syncster_quarter_revenue alphadojo_quarter_total_operating_revenue','quarter_free_cash_flow_margin_pct','calculation input','Use comparable positive quarter revenue denominator where public and matching.')
 add('cashflow','syncster_quarter_cash','quarter_cash_runway_months','calculation input','Current dated balance ties to the filing and quarter net burn; positive cash runway not inferred from annual YTD cash.')
 add('events','sec_cik','events','identity evidence','Historical issuer CIK filters SEC/structured source accession and dated release matches; no current ticker lookup.')
 add('events','alea_current_report_accepted_at_utc alea_current_report_items alea_current_report_filing_date alea_current_report_form alea_current_report_id','events','integrated source lineage','Use archived ALEA filing and item records, not the repeated latest daily snapshot.')
 add('events','alea_latest_accession_key alea_latest_form alea_latest_public_date_et alea_latest_registration_type','events','integrated source lineage','Earlier-public registration disclosures from matched underlying archive. Registration is not treated as closed financing.')
 add('events','form144_proposed_common_sale_accessions form144_latest_public_filing_date form144_largest_reported_proposal_usd sec_13d_source_accessions sec_13d_latest_source_filing_available_on','events','official SEC accession reconciliation','Exact accessions and window gates matched to official filing index and first eligible session. Proposed sales not treated as completed.')
 add('events','fda_warning_public_notice_count fda_warning_latest_posted_on fda_warning_recipient_ids fda_crl_public_disclosure_count fda_crl_public_disclosure_latest fda_crl_public_disclosure_products fda_food_public_recalls_new fda_food_recall_latest_disclosure fda_food_recall_source_urls fda_reference_interchangeable_competitor_products fda_reference_interchangeable_announcement_date fda_reference_interchangeable_competitor_names fda_reference_interchangeable_source_urls','events','match and support official catalyst','Dated FDA or issuer-public disclosure with attributable record identifier; referenced source/URL supports matching but URL text is not exposed in screening.')
 add('events','fda_latest_public_date fda_latest_event_id fda_latest_application fda_recall_latest_report_date fda_recall_latest_event_id fda_device_recall_latest_report_date fda_device_recall_latest_event_ids fda_pma_verified_notice_on fda_pma_original_application_ids sec_suspension_latest_publication_date sec_suspension_latest_release_number sec_litigation_latest_publication_date sec_litigation_release_numbers sec_original_earnings_8k_latest_public_date sec_original_earnings_8k_accessions','events','retained structured event lineage','Former structured event archive built with actual publication date and individually attributable record ID; reusing the reconciled event pool, not rolling totals.')
 add('events','alphadojo_latest_broker_30d alphadojo_latest_price_target_30d alphadojo_latest_rating_30d alphadojo_latest_rating_action_30d alphadojo_latest_corporate_event_30d','events','integrated source lineage','Use dated event-level AlphaDojo archive supporting the daily latest views, not the views themselves.')
 add('events','last_rega_filed_on','events','integrated source lineage','Use exact individual Regulation A filings from previously integrated archive, not a rolling latest count.')
 add('lookback','close price_basis isin sec_cik','price_change_since_major_catalyst_pct','calculation/identity evidence','Latest already-eligible material event and equal-basis historical prices of the same security only.')
 if 'short_pct' in stages:
  add('short_pct','short_shares short_interest_available_date short_interest_settlement_date short_interest_age_days isin sec_cik','short_interest_pct_shares','calculation/identity evidence','Filter to validated matching observed report and dated compatible shares denominator, preserve all earlier percentages.')
 p=a.out; p.mkdir(parents=True,exist_ok=True)
 write(p/'Release_Lineage.csv',('original_field','lite_fields','stage_modes'),((src,'; '.join(sorted({v[0] for v in terms})),'; '.join(sorted({v[1]+': '+v[2] for v in terms}))) for src,terms in sorted(links.items())))
 write(p/'Release_Lineage_Detail.csv',('original_field','lite_field','stage','role','definition'),((src,*rel) for src,terms in sorted(links.items()) for rel in sorted(terms)))
 print(json.dumps({'distinct_originals_in_lineage':len(links),'relations':sum(map(len,links.values())),'enabled_stages':sorted(stages),'fields_in_config_or_prior':len(final)}))
if __name__=='__main__':
 p=argparse.ArgumentParser();p.add_argument('--mapping',type=Path,required=True);p.add_argument('--old-coverage',type=Path,required=True);p.add_argument('--config',type=Path,required=True);p.add_argument('--out',type=Path,required=True)
 main(p.parse_args())

