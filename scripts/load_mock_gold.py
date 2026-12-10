"""Populate only the mock table; shift timestamps for current Grafana views."""
import os,json,datetime as dt
from pathlib import Path
import psycopg2
rows=[json.loads(l) for l in Path('/workspace/fixtures/gold_expected.jsonl').read_text().splitlines()]
now=dt.datetime.now(dt.timezone.utc).replace(second=0,microsecond=0)-dt.timedelta(minutes=5)
old=dt.datetime.fromisoformat(rows[0]['minute_start'].replace('Z','+00:00'))
keys=['window_id','minute_start','service','total_count','error_count','error_rate','anomaly_score','is_anomaly','model_version','updated_at_ms']
with psycopg2.connect(host=os.environ['PG_HOST'],dbname=os.environ['PG_DATABASE'],user=os.environ['PG_USER'],password=os.environ['PG_PASSWORD']) as conn:
    with conn.cursor() as cur:
        cur.execute('TRUNCATE mock_gold_errors_minute')
        for r in rows:
            t=now+(dt.datetime.fromisoformat(r['minute_start'].replace('Z','+00:00'))-old)
            r.update(minute_start=t,window_id=r['service']+'|'+t.strftime('%Y-%m-%dT%H:%M:%SZ'),updated_at_ms=int(now.timestamp()*1000))
            r.update(anomaly_score=8.0 if r['error_count']==2 else 0.1,is_anomaly=r['error_count']==2,model_version='MOCK')
            cur.execute('INSERT INTO mock_gold_errors_minute VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)',[r[k] for k in keys])
print('Mock rows loaded; these scores are fabricated for UI testing only')
