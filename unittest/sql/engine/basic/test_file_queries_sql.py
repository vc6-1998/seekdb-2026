#!/usr/bin/env python3
"""Remaining native single-file SQL and JOIN requirements; stdlib only."""
import argparse,json,unittest
from pathlib import Path
import test_csv_sql as base
class FileQueriesSqlTest(unittest.TestCase):
    setUpClass=base.CsvSqlTest.__dict__['setUpClass'];tearDownClass=base.CsvSqlTest.__dict__['tearDownClass'];file=base.CsvSqlTest.file;sql=base.CsvSqlTest.sql
    def sources(self):
        csv=self.file('a.csv','id,grp,val\n1,A,10\n2,A,20\n3,B,5\n4,B,NULL\n5,C,NULL\n6,,3\n')
        js=self.file('a.jsonl','\n'.join(json.dumps(x) for x in [{'id':1,'grp':'A','val':10},{'id':2,'grp':'A','val':20},{'id':3,'grp':'B','val':5},{'id':4,'grp':'B','val':None},{'id':5,'grp':'C','val':None},{'id':6,'grp':None,'val':3}]))
        return [f'read_csv({csv})',f'read_json({js})']
    def test_group_by_having_aliases_and_all_aggregates(self):
        for source in self.sources():
            result=self.sql(f'select grp as category,count(*) as n,count(val),sum(val),avg(val),min(val),max(val) from {source} group by grp having n>=2 order by category')[0]
            lines=[x.split('\t') for x in result.splitlines()];self.assertEqual(['A','B'],[x[0] for x in lines]);self.assertEqual(['2','2','30'],lines[0][1:4]);self.assertEqual(15.,float(lines[0][4]));self.assertEqual(['10','20'],lines[0][5:]);self.assertEqual(['2','1','5'],lines[1][1:4])
            self.assertEqual('NULL\t1\nC\t1',self.sql(f'select grp,count(*) from {source} group by grp having count(val)=0 or grp is null order by grp')[0])
    def test_expression_grouping_empty_input_and_offset(self):
        source=self.sources()[0]
        self.assertEqual('1\t2\n2\t2\n3\t2',self.sql(f'select floor((id+1)/2) as bucket,count(*) from {source} group by bucket having count(*)=2 order by bucket')[0])
        self.assertEqual('0\t0\tNULL\tNULL\tNULL\tNULL',self.sql(f'select count(*),count(val),sum(val),avg(val),min(val),max(val) from {source} where id>99')[0]);self.assertEqual('4\n3',self.sql(f'select id from {source} order by id desc limit 2 offset 2')[0])
    def test_parquet_grouping_having(self):
        f=self.file('a.parquet',(Path(__file__).with_name('data')/'parquet/v2-dict-snappy.parquet').read_bytes())
        self.assertEqual('0\t6\t45\n1\t6\t51\n2\t5\t40',self.sql(f'select id%3 as grp,count(*),sum(id) from read_parquet({f}) group by grp having count(*)>=5 order by grp')[0])
    def joins(self):
        left=self.file('left.csv','id,value\n1,L1\n2,L2a\n2,L2b\nNULL,LN\n3,L3\n4,L4\n')
        right=self.file('right.jsonl','\n'.join(json.dumps(x) for x in [{'id':2,'name':'R2a'},{'id':2,'name':'R2b'},{'id':3,'name':'R3'},{'id':None,'name':'RN'},{'id':5,'name':'R5'}]))
        return f'read_csv({left})',f'read_json({right})'
    def test_inner_join_duplicates_and_null_keys_native_hash(self):
        l,r=self.joins();query=f'select /*+ USE_HASH(r) */ l.value,r.name from {l} l inner join {r} r on l.id=r.id order by l.value,r.name'
        self.assertEqual('L2a\tR2a\nL2a\tR2b\nL2b\tR2a\nL2b\tR2b\nL3\tR3',self.sql(query)[0]);plan=self.sql('explain '+query)[0];self.assertIn('FUNCTION_TABLE',plan);self.assertIn('HASH JOIN',plan)
    def test_left_join_missing_rows_and_nullability(self):
        l,r=self.joins();query=f'select l.value,r.name from {l} l left join {r} r on l.id=r.id order by l.value,r.name'
        self.assertEqual('L1\tNULL\nL2a\tR2a\nL2a\tR2b\nL2b\tR2a\nL2b\tR2b\nL3\tR3\nL4\tNULL\nLN\tNULL',self.sql(query)[0]);self.assertEqual('3',self.sql(f'select count(*) from {l} l left join {r} r on l.id=r.id where r.name is null')[0])
    def test_nested_loop_rescans_and_self_join(self):
        l,r=self.joins();q=f'select /*+ LEADING(l r) USE_NL(r) */ l.value,r.name from {l} l join {r} r on l.id=r.id order by l.value,r.name'
        self.assertEqual(5,len(self.sql(q)[0].splitlines()));self.assertIn('NESTED-LOOP JOIN',self.sql('explain '+q)[0])
        self.assertEqual('7',self.sql(f'select count(*) from {l} a join {l} b on a.id=b.id')[0])
    def test_csv_parquet_cross_format_join(self):
        csv=self.file('a.csv','id\n0\n1\n16\n20\nNULL\n');pq=self.file('a.parquet',(Path(__file__).with_name('data')/'parquet/v2-dict-snappy.parquet').read_bytes())
        self.assertEqual('0\t0\n1\t1\n16\t16',self.sql(f'select a.id,p.id from read_csv({csv}) a join read_parquet({pq}) p on a.id=p.id order by a.id')[0]);self.assertEqual('5\t3',self.sql(f'select count(*),count(p.id) from read_csv({csv}) a left join read_parquet({pq}) p on a.id=p.id')[0])
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--client',required=True);p.add_argument('--port',type=int,default=2887);p.add_argument('--fixture-root',required=True);options,rest=p.parse_known_args();base.OPTIONS=options;unittest.main(argv=[__file__]+rest,verbosity=2)
