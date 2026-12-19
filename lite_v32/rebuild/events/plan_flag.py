"""Normalize official SEC Boolean flag variants in the materiality supplement."""
import argparse,json
from pathlib import Path
from rebuild import duckdb,sha,promote
def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("pool",type=Path);p.add_argument("dispositions",type=Path);a=p.parse_args()
    d=duckdb.connect(config={"threads":"1","memory_limit":"500MB","preserve_insertion_order":False})
    a_meta=a.pool.with_suffix(".json");m=json.loads(a_meta.read_text())
    if m.get("insider_plan_boolean_normalized") and m.get("sha256")==sha(a.pool):return
    assert m.get("sha256")==sha(a.pool)
    d.read_parquet(str(a.pool)).create_view("ev")
    d.read_parquet(str(a.dispositions)).create_view("sec")
    d.execute("""CREATE TEMP TABLE plans AS SELECT DISTINCT accession_number FROM sec
       WHERE disposition='matched' AND document_type='4' AND lower(trim(coalesce(aff10b5one,''))) IN ('1','true','y')""")
    matches=d.execute("""SELECT min(e.trade_date),count(*) FILTER(WHERE e.major),count(*) FROM ev e SEMI JOIN plans p
       ON e.source='SEC Form 4' AND split_part(e.source_event_id,':',1)=p.accession_number WHERE NOT contains(e.title,'10b5-1 plan')""").fetchone()
    tmp=a.pool.with_suffix(".plan.tmp")
    d.execute("""COPY (WITH got AS (
       SELECT e.*,f.accession_number IS NOT NULL plan FROM ev e LEFT JOIN plans f
          ON e.source='SEC Form 4' AND split_part(e.source_event_id,':',1)=f.accession_number
       ) SELECT * EXCLUDE(plan) REPLACE (CASE WHEN plan THEN false ELSE major END AS major,
         CASE WHEN plan AND NOT contains(title,'10b5-1 plan') THEN title||' under an indicated Rule 10b5-1 plan' ELSE title END AS title)
       FROM got) TO ? (FORMAT PARQUET,COMPRESSION ZSTD)""",[str(tmp)])
    assert d.read_parquet(str(tmp)).count("*").fetchall()==d.execute("SELECT count(*) FROM ev").fetchall()
    tmp.replace(a.pool)
    m.update(sha256=sha(a.pool),insider_plan_boolean_normalized=True,
       newly_annotated_plans=matches[2],potential_major_plans_reclassified=matches[1],earliest_affected_eligible_date=str(matches[0]))
    promote(a_meta,m)
    print(json.dumps({k:v for k,v in m.items() if k.startswith(('potential_','earliest_','newly_','insider_'))}))
if __name__=="__main__":main()

