#!/usr/bin/env python3
"""Focused COPY CSV export and execution-failure cleanup tests."""
import argparse,csv,io,json,os,subprocess,threading,time,unittest
from pathlib import Path
import test_csv_sql as base
from test_csv_sql import literal
class FileCopySqlTest(unittest.TestCase):
    setUpClass=base.CsvSqlTest.__dict__['setUpClass'];tearDownClass=base.CsvSqlTest.__dict__['tearDownClass'];file=base.CsvSqlTest.file;sql=base.CsvSqlTest.sql
    def output(self):return self.directory/(self.id().split('.')[-1]+'.csv')
    def command(self,q):return [OPTIONS.client,'--protocol=tcp','-h127.0.0.1','-P'+str(OPTIONS.port),'-uroot','--password=','--batch','--raw','--skip-column-names','-e','set enable_file_sql=ON;'+q]
    def fails(self,q):
        result=subprocess.run(self.command(q),text=True,capture_output=True,timeout=15);self.assertNotEqual(0,result.returncode,result.stdout);return result
    def assert_clean(self):self.assertEqual([],list(self.directory.glob('.seekdb-copy-*')))
    def test_official_export_and_readback(self):
        f=self.file('basic.csv',(Path(__file__).resolve().parents[4]/'tools/deploy/mysql_test/test_suite/file_sql/data/basic.csv').read_bytes());out=self.output();p=literal(out)
        self.sql(f"copy (select id,name,score from read_csv({f}) order by id) to {p} (format csv,header,nullstr 'NULL')")
        self.assertEqual('1\tAlice\t98.5\n2\tBob\t87\n3\tChen\t90.25',self.sql(f'select * from read_csv({p}) order by id')[0]);self.assert_clean()
    def test_custom_csv_options_null_empty_quotes_newline_and_unicode(self):
        values=[{'s':'中文,"a"\nline\\end','v':None},{'s':'','v':'NULL'},{'s':'NULL','v':'a|b'}];f=self.file('a.jsonl','\n'.join(json.dumps(x,ensure_ascii=False) for x in values));out=self.output();p=literal(out)
        self.sql(f"copy (select s,v from read_json({f})) to {p} (header,delimiter '|',quote '~',escape '!',nullstr 'NA')")
        self.assertEqual('3\t1\t1',self.sql(f"select count(*),sum(v is null),sum(length(s)=0) from read_csv({p},delimiter='|',quote='~',escape='!',nullstr='NA')")[0]);self.assertIn('中文',out.read_text())
    def test_copy_table_and_batch_output(self):
        table='test.file_copy_batch_regression';self.sql(f'create database if not exists test;drop table if exists {table};create table {table}(id bigint,s varchar(100),note text)')
        try:
            self.sql(f'insert into {table} values '+','.join(f"({i},'row-{i}','text-{i}')" for i in range(301)));out=self.output();self.sql(f'copy {table} to {literal(out)} (header)');self.assertEqual('301\t45150\t301',self.sql(f'select count(*),sum(id),count(note) from read_csv({literal(out)})')[0])
        finally:self.sql('drop table '+table)
    def test_no_header_and_empty_result(self):
        out=self.output();self.sql(f"copy (select 1 as id,'abc' as s) to {literal(out)}");self.assertEqual('1\tabc',self.sql(f'select * from read_csv({literal(out)},header=false)')[0])
        empty=out.with_suffix('.empty.csv');self.sql(f"copy (select 1 as id,'abc' as s where 0) to {literal(empty)} (header)");self.assertEqual([['id','s']],list(csv.reader(io.StringIO(empty.read_text()))));self.assert_clean()
    def test_duplicate_and_quoted_header_names(self):
        out=self.output();self.sql(f"copy (select 1 as x,2 as x,'中文' as `a'b`) to {literal(out)} (header)");rows=list(csv.reader(io.StringIO(out.read_text())));self.assertEqual(['x','x',"a'b"],rows[0]);self.assertEqual(['1','2','中文'],rows[1])
    def test_target_exists_and_symlink_are_not_overwritten(self):
        out=self.output();out.write_text('existing');self.fails(f'copy (select 1) to {literal(out)}');self.assertEqual('existing',out.read_text());link=out.with_suffix('.link.csv');link.symlink_to(out);self.fails(f'copy (select 1) to {literal(link)}');self.assertEqual('existing',out.read_text());self.assert_clean()
    def test_output_paths_options_and_feature_switch(self):
        out=self.output()
        self.sql(f'copy (select 1) to {literal(out)}',enabled=False,error=1235)
        for q in ["copy (select 1) to '/etc/seekdb-must-not-create.csv'",f"copy (select 1) to {literal(out)} (format parquet)",f"copy (select 1) to {literal(out)} (header,header false)",f"copy (select 1) to {literal(out)} (delimiter '~',quote '~')"]:self.fails(q)
        self.assertFalse(out.exists());self.assert_clean()
    def test_runtime_expression_error_cleans_partial_output(self):
        f=self.file('a.csv','id\n'+''.join(str(i)+'\n' for i in range(300)));out=self.output()
        self.fails(f"copy (select id,json_extract(case when id<200 then '1' else 'bad-json' end,'$') as j from read_csv({f})) to {literal(out)} (header)")
        self.assertFalse(out.exists());self.assert_clean()
    def test_input_change_during_export_cleans_output(self):
        f=self.file('a.csv','id\n'+''.join(str(i)+'\n' for i in range(1000)));source=next(self.directory.glob(self.id().split('.')[-1]+'-a.csv'));out=self.output();proc=subprocess.Popen(self.command(f'copy (select id,sleep(0.001) from read_csv({f})) to {literal(out)}'),stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True)
        deadline=time.monotonic()+5
        while not list(self.directory.glob('.seekdb-copy-*')) and proc.poll() is None and time.monotonic()<deadline:time.sleep(.005)
        with source.open('a') as stream:stream.write('1001\n')
        stdout,stderr=proc.communicate(timeout=10);self.assertNotEqual(0,proc.returncode,stdout+stderr);self.assertFalse(out.exists());self.assert_clean()
    def test_query_timeout_cleans_output(self):
        f=self.file('a.csv','id\n'+''.join(str(i)+'\n' for i in range(100)));out=self.output();self.fails(f'set ob_query_timeout=100000;copy (select id,sleep(0.01) from read_csv({f})) to {literal(out)}');self.assertFalse(out.exists());self.assert_clean()
    def test_large_value_fails_without_partial_target(self):
        out=self.output();self.fails(f"copy (select repeat('x',17825792) as s) to {literal(out)} (header)");self.assertFalse(out.exists());self.assert_clean()
    def test_union_and_ordinary_select_into_compatibility(self):
        out=self.output();self.sql(f'copy (select 1 as id union all select 2) to {literal(out)} (header)');self.assertEqual('1\n2',self.sql(f'select id from read_csv({literal(out)}) order by id')[0]);self.assertEqual('7',self.sql('select 7 into @copy_compat;select @copy_compat',enabled=False)[0])
    def test_prepared_export_rechecks_switch(self):
        out=self.output();q=f'copy (select 1 as id) to {literal(out)} (header)';self.fails(f'prepare copy_check from {literal(q)};set enable_file_sql=OFF;execute copy_check');self.assertFalse(out.exists());self.assert_clean()
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--client',required=True);p.add_argument('--port',type=int,default=2887);p.add_argument('--fixture-root',required=True);OPTIONS,rest=p.parse_known_args();base.OPTIONS=OPTIONS;unittest.main(argv=[__file__]+rest,verbosity=2)
