"""Hash-checked, column-only projection of one indexed master partition."""
import re,sys,hashlib,json
from pathlib import Path
import duckdb
from projection_columns import NAMES
try:
 import pyarrow.parquet as pq
except ModuleNotFoundError:
 sys.path.append(str(Path.cwd()/'merge_work'/'modules'))
 import pyarrow.parquet as pq
KEEP=r'^(ticker|trade_date|release_partition|sector|industry|exchange|isin|sec_cik|sec_registrant_name|classification_date|price_basis|open|high|low|close|volume|market_cap|cap_group|earnings_date|beta|dollar_volume|relative_volume|price_to_earnings|shares_outstanding|shares_float|float_shares|short_ratio|short_interest.*|.*split.*|strict_market_cap.*|best_market_cap.*|market_cap_.*|averag.*volume.*|avg_.*volume.*|return_[0-9]+d|high_52wk|low_52wk|volatility_20|rsi_.*|adx_.*|atr_.*|sma_.*|ema_.*|macd.*|syncster_(?:quarter|annual|shares)_.*|syncster_verified_.*|alphadojo_quarter_.*|companyfacts_.*|sec_y[1-6]_fill_.*|sec_(?:period_end|filed|accepted|insider).*|accepted_at|sec13f_.*|fda_.*|.*(?:new|latest)_.*(?:public|title|publish|url|notice|filing|count).*|(?:sec_original_earnings|sec_litigation|form_d_|alea_|beta_252|relative_strength|float_|shares_outstanding|latest_news|baseline_latest_news|pre_tickertick_latest_news|defeatbeta_latest_news|sec_earnings|sec_13d|sec_13g|form_144|clinical|zip8k|last_form_d|finra_short|defeatbeta_sec|sec_notes|sec_registration|supplemental_news|reg_a|sec_suspension|delisting).*)$'
def sha(p):
 with open(p,'rb') as f:return hashlib.file_digest(f,'sha256').hexdigest()
def main():
 src,out,index,partition=sys.argv[1:]
 p=next(a for a in json.load(open(index))['partitions'] if a['partition']==partition)
 if sha(src)!=p['sha256']:raise ValueError('Source checksum mismatch')
 c=duckdb.connect(config={'threads':1,'memory_limit':'260MB'})
 r=c.read_parquet(src);schema=r.columns;cols=[x for x in schema if x in NAMES]
 assert 'ticker' in cols and 'trade_date' in cols and 'close' in cols
 r.create_view('src')
 assert c.execute('select count(*),count(distinct(ticker,trade_date)) from src').fetchone()==(p['rows'],p['rows'])
 target=Path(out)
 pf=pq.ParquetFile(src); sc=pf.schema_arrow
 import pyarrow as pa
 with pq.ParquetWriter(str(target)+'.tmp',pa.schema([sc.field(x) for x in cols]),compression='zstd') as wr:
  for b in pf.iter_batches(batch_size=10240,columns=cols,use_threads=False):wr.write_batch(b)
 Path(str(target)+'.tmp').replace(target)
 target.with_suffix('.json').write_text(json.dumps({'partition':partition,'rows':p['rows'],'source_sha':p['sha256'],'sha256':sha(target),'source_columns':schema,'selected_columns':cols}))
if __name__=='__main__':main()
