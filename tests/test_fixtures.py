import unittest,json,re,csv
from pathlib import Path
from collections import Counter
from shared.contract import PATTERN
ROOT=Path(__file__).resolve().parents[1]/'fixtures'
def read(name):return [json.loads(l) for l in (ROOT/name).read_text().splitlines()]
class ContractTests(unittest.TestCase):
    def test_expected(self):
        events=read('kafka_messages.jsonl'); bronze=read('bronze.jsonl');silver=read('silver_expected.jsonl');gold=read('gold_expected.jsonl')
        self.assertEqual(len(events),10);self.assertEqual([json.loads(x['raw_json']) for x in bronze],events)
        unique={e['event_id']:re.fullmatch(PATTERN,e['raw_line']).groups() for e in events if re.fullmatch(PATTERN,e['raw_line'])}
        self.assertEqual(len(unique),8);self.assertEqual(len(silver),8)
        total=Counter();errors=Counter()
        for e in silver:
            self.assertEqual((e['event_ts'],e['level'],e['service'],e['message']),unique[e['event_id']])
            key=e['service']+'|'+e['event_ts'][:16]+':00Z';total[key]+=1;errors[key]+=e['level']=='ERROR'
        self.assertEqual(len(gold),5)
        for r in gold:
            k=r['window_id'];self.assertEqual((r['total_count'],r['error_count']), (total[k],errors[k]));self.assertAlmostEqual(r['error_rate'],errors[k]/total[k]);self.assertIsNone(r['is_anomaly'])
        self.assertEqual(sum(errors.values()),4)
    def test_ml_data(self):
        with (ROOT/'baseline_minutes.csv').open() as f: baseline=list(csv.DictReader(f))
        with (ROOT/'holdout_minutes.csv').open() as f: holdout=list(csv.DictReader(f))
        self.assertEqual(len(baseline),180);self.assertEqual(len(holdout),18);self.assertEqual(sum(int(r['expected_incident']) for r in holdout),2)
if __name__=='__main__':unittest.main()
