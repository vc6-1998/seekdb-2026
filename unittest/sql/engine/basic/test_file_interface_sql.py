#!/usr/bin/env python3
"""SQL interface/discovery regression against an isolated seekdb (stdlib only)."""
import argparse
import base64
import json
import os
import subprocess
import unittest
from pathlib import Path
import test_csv_sql as csv_base
from test_csv_sql import literal

class FileInterfaceSqlTest(unittest.TestCase):
    setUpClass=csv_base.CsvSqlTest.__dict__['setUpClass']
    tearDownClass=csv_base.CsvSqlTest.__dict__['tearDownClass']
    file=csv_base.CsvSqlTest.file
    sql=csv_base.CsvSqlTest.sql
    def folder(self):
        path=self.directory/self.id().split('.')[-1];path.mkdir(exist_ok=True);return path
    def describe(self,query):
        output=self.sql('DESCRIBE '+query)[0]
        return [line.split('\t') for line in output.splitlines()] if output else []
    def fixture(self,name):
        root=Path(__file__).resolve().parents[4]
        return self.file(name,(root/'tools/deploy/mysql_test/test_suite/file_sql/data'/name).read_bytes())
    def test_official_csv_schema_six_columns(self):
        f=self.fixture('basic.csv')
        actual=self.describe(f'select * from read_csv({f})')
        expected=[['id','BIGINT','NO'],['name','VARCHAR','NO'],['score','DOUBLE','NO'],['active','BOOLEAN','NO'],['day','DATE','YES'],['created','DATETIME','YES'],['note','VARCHAR','NO'],['id__2','BIGINT','NO']]
        self.assertEqual([x+['NULL']*3 for x in expected],actual)
    def test_describe_jsonl_union_and_ndjson_alias(self):
        f=self.file('a.jsonl','{"id":1,"flag":true,"day":"2024-02-29"}\n{"id":2,"extra":null}\n')
        expected=[['id','BIGINT','NO'],['flag','BOOLEAN','YES'],['day','DATE','YES'],['extra','NULL','YES']]
        for name in ['read_json','read_ndjson','READ_JSON']:
            self.assertEqual([x+['NULL']*3 for x in expected],self.describe(f"select j.* from {name}({f},format='newline_delimited',sample_size=-1) as j"))
    def test_describe_parquet_uses_footer_without_reading_data(self):
        root=Path(__file__).with_name('data')/'parquet'
        data=bytearray((root/'v1-plain-none.parquet').read_bytes());data[4]=255
        f=self.file('broken-page.parquet',data)
        actual=self.describe(f'select * from read_parquet({f}) p')
        self.assertEqual(['id','large','flag','score','text'],[x[0] for x in actual]);self.assertEqual(['BIGINT','BIGINT','BOOLEAN','DOUBLE','VARCHAR'],[x[1] for x in actual])
        self.sql(f'select id from read_parquet({f})',error=4070)
    def test_empty_parquet_retains_description(self):
        f=self.file('empty.parquet',(Path(__file__).with_name('data')/'parquet/empty.parquet').read_bytes())
        self.assertEqual(['id','large','flag','score','text'],[x[0] for x in self.describe(f'select * from read_parquet({f})')])
    def test_describe_no_rows_preserves_schema(self):
        f=self.file('a.csv','id,s\n1,x\n')
        self.assertEqual(['id','s'],[x[0] for x in self.describe(f'select * from read_csv({f}) where id=999 limit 0')])
    def test_description_projection_aliases_and_types(self):
        f=self.file('a.csv','id,flag,s\n1,true,abc\n')
        actual=self.describe(f'select s as renamed,id+1 as next_id,flag from read_csv({f}) t')
        self.assertEqual([['renamed','VARCHAR'],['next_id','BIGINT'],['flag','BOOLEAN']],[x[:2] for x in actual])
        self.assertEqual(self.sql(f'desc select * from read_csv({f})')[0],self.sql(f'describe select * from read_csv({f})')[0])
    def test_description_quotes_unicode_and_sql_modes(self):
        f=self.file('a.jsonl',json.dumps({"a'b":"x","back\\slash":1,'with space':True,'名':'值','`tick':None},ensure_ascii=False)+'\n')
        for mode in ['',"set sql_mode='NO_BACKSLASH_ESCAPES';", "set sql_mode='ANSI_QUOTES';"]:
            # A path without backslashes works in all three modes.
            output=self.sql(mode+f'describe select * from read_json({f})')[0]
            self.assertEqual(["a'b",'back\\slash','with space','名','`tick'],[line.split('\t')[0] for line in output.splitlines()])
    def test_description_metadata_headers(self):
        f=self.file('a.csv','id\n1\n')
        result=subprocess.run([OPTIONS.client,'--protocol=tcp','-h127.0.0.1','-P'+str(OPTIONS.port),'-uroot','--password=','--batch','-e',f'set enable_file_sql=ON;describe select * from read_csv({f})'],text=True,capture_output=True,timeout=30)
        self.assertEqual(0,result.returncode,result.stderr);self.assertEqual('column_name\tcolumn_type\tnull\tkey\tdefault\textra',result.stdout.splitlines()[0])
    def test_describe_reinfers_changed_schema_and_does_not_cache_metadata(self):
        f=self.file('schema.csv','id,s\n1,x\n');path=next(self.directory.glob(self.id().split('.')[-1]+'-schema.csv'))
        self.assertEqual(['id','s'],[x[0] for x in self.describe(f'select * from read_csv({f})')]);path.write_text('renamed,number\nhello,1.5\n')
        self.assertEqual([['renamed','VARCHAR'],['number','DOUBLE']],[x[:2] for x in self.describe(f'select * from read_csv({f})')])
    def test_default_off_and_explain_remains_plan(self):
        f=self.file('a.csv','id\n1\n')
        self.sql(f'describe select * from read_csv({f})',enabled=False,error=1235)
        self.sql(f'select * from glob({literal(str(self.directory)+"/*")})',enabled=False,error=1235)
        for enabled in [False,True]:
            self.assertIn('OPERATOR',self.sql('explain select 1',enabled=enabled)[0])
        self.assertIn('FUNCTION_TABLE',self.sql(f'explain select * from read_csv({f})')[0])
        self.assertIn('OPERATOR',self.sql('desc select 1',enabled=False)[0])
    def test_ordinary_table_describe_stays_compatible(self):
        name='test.file_interface_table_regression'
        self.sql('create database if not exists test;drop table if exists '+name+';create table '+name+' (id bigint not null,s varchar(20))')
        try:
            for enabled in [False,True]:
                rows=self.sql('describe '+name,enabled=enabled)[0].splitlines();self.assertTrue(rows[0].startswith('id\tbigint'));self.assertTrue(rows[1].startswith('s\tvarchar(20)'))
        finally:self.sql('drop table '+name)
    def test_glob_one_file_column_names_aliases_and_sorting(self):
        d=self.folder()
        for name in ['b.csv','a.csv','c.jsonl']:(d/name).write_text('x')
        pattern=literal(str(d)+'/*')
        for fn,alias in [('glob',''),('GLOB',' g'),('glob',' AS g')]:
            self.assertEqual('a.csv\nb.csv\nc.jsonl',self.sql(f"select substring_index(file,'/',-1) from {fn}({pattern}){alias} order by file")[0])
        self.assertEqual([['file','VARCHAR','NO','NULL','NULL','NULL']],self.describe(f'select * from glob({pattern})'))
    def test_glob_no_match_is_empty_with_known_schema(self):
        d=self.folder();pattern=literal(str(d)+'/*.csv')
        self.assertEqual('',self.sql(f'select * from glob({pattern})')[0]);self.assertEqual('0',self.sql(f'select count(*) from glob({pattern})')[0]);self.assertEqual('file',self.describe(f'select * from glob({pattern})')[0][0])
    def test_glob_filters_directories_special_files_and_hidden_files(self):
        d=self.folder();(d/'a.csv').write_text('x');(d/'.hidden.csv').write_text('x');(d/'directory.csv').mkdir();os.mkfifo(d/'fifo.csv')
        self.assertEqual('a.csv',self.sql(f"select substring_index(file,'/',-1) from glob({literal(str(d)+'/*.csv')})")[0])
        self.assertEqual('.hidden.csv',self.sql(f"select substring_index(file,'/',-1) from glob({literal(str(d)+'/.*.csv')})")[0])
    def test_glob_directory_patterns_and_recursive_matching(self):
        d=self.folder();(d/'a1/deep').mkdir(parents=True);(d/'a2').mkdir()
        for name in ['root.csv','a1/a.csv','a1/deep/b.csv','a1/other.jsonl','a2/c.csv']:(d/name).write_text('x')
        self.assertEqual('a.csv\nc.csv',self.sql(f"select substring_index(file,'/',-1) from glob({literal(str(d)+'/a?/[ac].csv')}) order by file")[0])
        self.assertEqual('a.csv\nb.csv\nc.csv\nroot.csv',self.sql(f"select substring_index(file,'/',-1) from glob({literal(str(d)+'/**/*.csv')}) order by file")[0])
    def test_glob_unicode_and_spaces(self):
        d=self.folder();(d/'中文 文件.csv').write_text('x');self.assertEqual('中文 文件.csv',self.sql(f"select substring_index(file,'/',-1) from glob({literal(str(d)+'/中文*.csv')})")[0])
    def test_glob_literal_path_and_canonical_symlink(self):
        d=self.folder();(d/'a.csv').write_text('x');(d/'alias.csv').symlink_to(d/'a.csv');(d/'loop').symlink_to(d,target_is_directory=True);(d/'broken.csv').symlink_to(d/'missing')
        self.assertEqual(str(d/'a.csv'),self.sql(f'select * from glob({literal(str(d)+"/**")})')[0])
        self.assertEqual(str(d/'a.csv'),self.sql(f'select file from glob({literal(d/"a.csv")})')[0])
    def test_glob_rejects_escapes_and_unsupported_arguments(self):
        d=self.folder();(d/'escape.csv').symlink_to('/etc/passwd')
        for pattern in ['/etc/*',str(d)+'/*/../../../../../etc/*',str(d)+'/*.csv']:
            self.sql(f'select * from glob({literal(pattern)})',error=9731)
        for options in [",format='csv'",',header=true',',sample_size=-1']:
            self.sql(f'select * from glob({literal(str(d)+"/*")}{options})',error=1235)
    def test_all_read_entry_points_named_options_and_aliases(self):
        f=self.file('data.csv','1|abc\n2|def\n')
        for opts in ["header=false,delimiter='|',sample_size=-1","SAMPLE_SIZE=-1,DELIMITER='|',HEADER=false"]:
            self.assertEqual('abc\t1\ndef\t2',self.sql(f'select f.column2,f.column1 from read_csv({f},{opts}) AS f order by column1')[0])
        f=self.file('data.jsonl','{"id":1,"text":"abc"}\n')
        for fn in ['read_json','read_ndjson']:
            self.assertEqual('abc\t1',self.sql(f"select j.text,j.id from {fn}({f},sample_size=-1,format='newline_delimited') j")[0])
        f=self.file('data.parquet',(Path(__file__).with_name('data')/'parquet/v2-dict-snappy.parquet').read_bytes())
        self.assertEqual('1\t中文',self.sql(f"select p.id,p.text from read_parquet({f},format='parquet',sample_size=-1) p where id=1")[0])
    def test_invalid_options_and_missing_columns_are_reported(self):
        f=self.file('a.csv','id\n1\n')
        self.sql(f'describe select missing from read_csv({f})',error=1054)
        self.sql(f'describe select * from read_csv({f},header=true,HEADER=false)',error=1210)
        self.sql(f"describe select * from read_csv({f},format='xml')",error=1235)
        self.sql("describe select * from read_csv('/etc/passwd')",error=9731)
    def test_describe_preserves_original_table_privileges(self):
        user='file_interface_'+str(os.getpid())
        table='test.'+user
        self.sql(f'create database if not exists test;create table {table} (private_column bigint);create user {user} identified by \'local_test_only\'')
        def restricted(query):
            return subprocess.run([OPTIONS.client,'--protocol=tcp','-h127.0.0.1','-P'+str(OPTIONS.port),'-u'+user,'--password=local_test_only','--batch','--skip-column-names','-e','set enable_file_sql=ON;'+query],text=True,capture_output=True,timeout=30)
        try:
            f=self.file('private.csv','id\n1\n')
            for query in [f'describe select * from {table}',f'describe select (select private_column from {table} limit 1) as secret from read_csv({f})']:
                result=restricted(query);self.assertNotEqual(0,result.returncode,result.stdout);self.assertNotIn('private_column\tBIGINT',result.stdout)
            self.sql(f'grant select on {table} to {user}')
            result=restricted(f'describe select * from {table}');self.assertEqual(0,result.returncode,result.stderr);self.assertTrue(result.stdout.startswith('private_column\tBIGINT'))
        finally:self.sql(f'drop user {user};drop table {table}')
    def test_description_does_not_execute_assignment_expressions(self):
        f=self.file('a.csv','id\n1\n2\n')
        output=self.sql(f'set @interface_describe_proof=0;describe select (@interface_describe_proof:=@interface_describe_proof+1) as x from read_csv({f});select @interface_describe_proof')[0]
        self.assertEqual('0',output.splitlines()[-1])
    def test_glob_missing_parent_directory_is_empty(self):
        d=self.folder()
        self.assertEqual('0',self.sql(f'select count(*) from glob({literal(str(d)+"/missing/deep/*.csv")})')[0])
        (d/'a.csv').write_text('x')
        self.assertEqual('0',self.sql(f'select count(*) from glob({literal(str(d)+"/a.csv/not-directory/*.csv")})')[0])
    def test_glob_filters_limit_and_quoted_alias(self):
        d=self.folder()
        for name in ['a.csv','b.csv','c.jsonl']:(d/name).write_text('x')
        f=literal(str(d)+'/*')
        self.assertEqual('b.csv',self.sql(f"select substring_index(`select`.file,'/',-1) from glob({f}) as `select` where file like '%.csv' order by file desc limit 1")[0])
    def test_prepared_file_interface_statements(self):
        f=self.file('a.csv','id,s\n1,abc\n')
        query=f'select s,id from read_csv({f},header=true) as f'
        self.assertEqual('abc\t1',self.sql(f'prepare file_interface_stmt from {literal(query)};execute file_interface_stmt;deallocate prepare file_interface_stmt')[0])
        query=f'describe select * from read_csv({f})'
        result=self.sql(f'prepare file_interface_stmt from {literal(query)};execute file_interface_stmt;deallocate prepare file_interface_stmt')[0]
        self.assertEqual(['id','s'],[x.split('\t')[0] for x in result.splitlines()])
    def test_glob_each_statement_discovers_new_files(self):
        d=self.folder();f=literal(str(d)+'/*.csv');(d/'a.csv').write_text('x');self.assertEqual('1',self.sql(f'select count(*) from glob({f})')[0]);(d/'b.csv').write_text('x');self.assertEqual('2',self.sql(f'select count(*) from glob({f})')[0])
    def test_schema_derived_from_files_not_path_extension(self):
        f=self.file('not-a-csv.data','id,name\n1,abc\n')
        self.assertEqual(['id','name'],[x[0] for x in self.describe(f'select * from read_csv({f})')]);self.assertEqual('1\tabc',self.sql(f'select * from read_csv({f})')[0])

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--client',required=True);parser.add_argument('--port',type=int,default=2887);parser.add_argument('--fixture-root',required=True)
    OPTIONS,rest=parser.parse_known_args();csv_base.OPTIONS=OPTIONS;unittest.main(argv=[__file__]+rest,verbosity=2)
