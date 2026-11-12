#!/usr/bin/env python3
"""JSONL-only SQL and protocol regression against an isolated local seekdb."""
import argparse
import json
import random
import re
import subprocess
import unittest
from pathlib import Path
import test_csv_sql as csv_base


class JsonlSqlTest(unittest.TestCase):
    setUpClass=csv_base.CsvSqlTest.__dict__['setUpClass']
    tearDownClass=csv_base.CsvSqlTest.__dict__['tearDownClass']
    file=csv_base.CsvSqlTest.file
    sql=csv_base.CsvSqlTest.sql

    def objects(self,rows,name='data.jsonl',ascii=False):
        return self.file(name,''.join(json.dumps(row,ensure_ascii=ascii,separators=(',',':'))+'\n' for row in rows))

    def metadata(self,path,entry='read_json'):
        result=subprocess.run([OPTIONS.client,'--protocol=tcp','--connect-timeout=5','-h127.0.0.1','-P'+str(OPTIONS.port),'-uroot','--password=','--column-type-info','-vvv','--default-character-set=utf8mb4','-e',f'set enable_file_sql=ON;select * from {entry}({path}) limit 0'],text=True,capture_output=True,timeout=30)
        self.assertEqual(0,result.returncode,result.stderr)
        parts=re.split(r'Field\s+\d+:\s+`([^`]+)`\n',result.stdout)[1:]
        fields={name:dict(re.findall(r'^(Type|Length|Decimals|Flags):[ \t]*(.*)$',block,re.MULTILINE)) for name,block in zip(parts[::2],parts[1::2])}
        self.assertTrue(fields,result.stdout);return fields

    def test_official_jsonl_fixture(self):
        source=Path(__file__).resolve().parents[4]/'tools/deploy/mysql_test/test_suite/file_sql/data/basic.jsonl'
        f=self.file('basic.jsonl',source.read_bytes())
        expected='1\tAlice\t98.5\t1\tNULL\tNULL\n2\tBob\tNULL\t0\t2026-08-02\tNULL\n3\tChen\t90\t1\tNULL\tok'
        self.assertEqual(expected,self.sql(f"select id,name,score,active,day,note from read_json({f},format='newline_delimited') f order by id")[0])
        self.assertEqual('3\t6\t2',self.sql(f'select count(*),sum(id),count(score) from read_json({f})')[0])

    def test_both_entry_points_aliases_and_options(self):
        f=self.objects([{'id':1,'text':'value'}])
        for entry in ['read_json','read_ndjson','READ_JSON']:
            for options in ['',",format='newline_delimited',sample_size=-1",",'newline_delimited'"]:
                self.assertEqual('1\tvalue',self.sql(f'select j.* from {entry}({f}{options}) as j')[0])

    def test_missing_explicit_null_and_empty_objects(self):
        f=self.objects([{}, {'id':1,'score':None}, {'id':2,'score':2.5,'late':'ok'}, {}])
        self.assertEqual('4\t2\t1\t3',self.sql(f'select count(*),count(id),count(score),sum(late is null) from read_json({f})')[0])
        meta=self.metadata(f)
        self.assertTrue(all('NOT_NULL' not in field['Flags'] for field in meta.values()))
        self.assertEqual('NULL\tNULL\tNULL\nNULL\tNULL\tNULL\n1\tNULL\tNULL\n2\t2.5\tok',self.sql(f'select * from read_json({f}) order by id')[0])

    def test_only_empty_objects_count_without_fake_columns(self):
        f=self.objects([{}, {}, {}])
        self.assertEqual('3',self.sql(f'select count(*) from read_json({f})')[0])

    def test_json_strings_are_not_csv_numbers_or_null_markers(self):
        f=self.objects([{'n':'123','b':'true','nulltext':'NULL','empty':'','missing':None}])
        meta=self.metadata(f)
        self.assertEqual(['VAR_STRING']*4+['NULL'],[m['Type'] for m in meta.values()])
        self.assertEqual('123\ttrue\t0\t0\t1',self.sql(f'select n,b,nulltext is null,length(empty),missing is null from read_json({f})')[0])

    def test_seven_type_metadata_and_microseconds(self):
        f=self.objects([{'b':True,'i':-12,'d':1.5,'s':'abc','day':'2024-02-29','moment':'2024-02-29T12:34:56.123456','missing':None}])
        meta=self.metadata(f)
        self.assertEqual(['TINY','LONGLONG','DOUBLE','VAR_STRING','DATE','DATETIME','NULL'],[m['Type'] for m in meta.values()])
        self.assertEqual('6',meta['moment']['Decimals']);self.assertGreaterEqual(int(meta['s']['Length']),3)
        self.assertEqual('1\t-12\t1.5\tabc\t2024-02-29\t2024-02-29 12:34:56.123456\tNULL',self.sql(f'select * from read_json({f})')[0])

    def test_type_conflicts_preserve_decoded_text(self):
        f=self.objects([{'x':1},{'x':'2'},{'x':False}])
        self.assertEqual('VAR_STRING',self.metadata(f)['x']['Type'])
        self.assertEqual('1\n2\nfalse',self.sql(f'select x from read_json({f})')[0])
        f=self.objects([{'x':False},{'x':2},{'x':1.5}],'numbers.jsonl')
        self.assertEqual('DOUBLE',self.metadata(f)['x']['Type']);self.assertEqual('3.5',self.sql(f'select sum(x) from read_json({f})')[0])

    def test_signed_integer_boundaries_and_out_of_range_lexemes(self):
        f=self.file('bounds.jsonl','{"x":-9223372036854775808}\n{"x":9223372036854775807}\n')
        self.assertEqual('LONGLONG',self.metadata(f)['x']['Type']);self.assertEqual('-1',self.sql(f'select sum(x) from read_json({f})')[0])
        tokens=['9223372036854775808','-9223372036854775809','9'*120,'1e309','1e-9999','1.0']
        f=self.file('overflow.jsonl',''.join('{"x":'+token+'}\n' for token in tokens))
        self.assertEqual('VAR_STRING',self.metadata(f)['x']['Type']);self.assertEqual('\n'.join(tokens),self.sql(f'select x from read_json({f})')[0])

    def test_legal_json_number_syntax(self):
        f=self.file('numbers.jsonl',''.join('{"x":'+x+'}\n' for x in ['0','-0','0.0','-0.0','1e+2','2.5e-2']))
        self.assertEqual('DOUBLE',self.metadata(f)['x']['Type'])
        self.assertEqual([0.,0.,0.,0.,100.,0.025],[float(x) for x in self.sql(f'select x from read_json({f})')[0].splitlines()])

    def test_unicode_surrogate_pairs_control_escapes_and_nul(self):
        values={'text':'中文😀a\x00b\n\r\t\b\f/"\\','名':'值'}
        f=self.objects([values],ascii=True)
        self.assertEqual(values['text'].encode().hex().upper()+'\t'+values['名'].encode().hex().upper(),self.sql(f'select hex(text),hex(`名`) from read_json({f})')[0])

    def test_bom_blank_lines_line_endings_and_no_final_newline(self):
        for index,ending in enumerate(['\n','\r\n','\r']):
            content='\ufeff'+ending+' \t'+ending+ending.join(['{"id":1}','{"id":2}'])
            f=self.file(str(index)+'.jsonl',content)
            self.assertEqual('1\n2',self.sql(f'select id from read_json({f}) order by id')[0])

    def test_nested_values_rejected_without_recursive_materialization(self):
        for index,value in enumerate(['{}','[]','[1,2]','{"deep":{"x":1}}','['*3000+'0'+']'*3000]):
            f=self.file(str(index)+'.jsonl','{"id":1}\n{"x":'+value+'}\n')
            self.sql(f'select * from read_json({f})',error=1235,contains='line 2')

    def test_non_object_roots_rejected(self):
        for index,value in enumerate(['[]','[{}]','null','true','42','"text"']):
            f=self.file(str(index)+'.jsonl',value)
            self.sql(f'select * from read_json({f})',error=1210,contains='flat object')

    def test_bad_syntax_and_strict_scalar_literals(self):
        bad=['{"x":}','{x:1}','{"x":True}','{"x":1,}','{"x":1}{}','{"x":1} tail','{"x":1 /*comment*/}', '{"x":"unterminated}']
        bad+=['{"x":'+token+'}' for token in ['+1','01','-01','.5','1.','NaN','Inf','1e','1e+','0x1']]
        for index,record in enumerate(bad):
            f=self.file(str(index)+'.jsonl',record)
            self.sql(f'select * from read_json({f})',error=1210)

    def test_duplicate_keys_escaped_keys_and_sql_name_collisions(self):
        bad=[('{"x":1,"x":2}','duplicate'),('{"a":1,"\\u0061":2}','duplicate'),('{"id":1,"ID":2}','collide'),('{"id":1}\n{"ID":2}','collide'),('{"e":1,"é":2}','collide')]
        for index,(record,reason) in enumerate(bad):
            f=self.file(str(index)+'.jsonl',record);self.sql(f'select * from read_json({f})',error=1210,contains=reason)

    def test_invalid_utf8_unicode_escapes_and_raw_nul(self):
        bad=[b'{"x":"\xff"}',b'{"x":"\xed\xa0\x80"}',b'{"x":"a\x00b"}',b'{"x":"\\v"}',b'{"x":"\\uD800"}',b'{"x":"\\uDEAD"}',b'{"x":"\\uD800\\u0041"}']
        for index,record in enumerate(bad):
            f=self.file(str(index)+'.jsonl',record);self.sql(f'select * from read_json({f})',error=1210)

    def test_invalid_field_names_rejected(self):
        for index,record in enumerate(['{"":1}','{"\\u0000":1}']):
            f=self.file(str(index)+'.jsonl',record);self.sql(f'select * from read_json({f})',error=1210,contains='field name')

    def test_physical_line_and_column_diagnostics_after_blank_lines(self):
        f=self.file('bad.jsonl','\ufeff\n \t\n{"id":1}\n{"id":}\n')
        _,error=self.sql(f'select * from read_json({f}) limit 1',error=1210,contains='line 4')
        self.assertRegex(error,r'column [1-9][0-9]*');self.assertIn('bad.jsonl',error)

    def test_empty_or_blank_only_file_has_no_inferable_schema(self):
        for index,content in enumerate(['','\n \t\r\n']):
            f=self.file(str(index)+'.jsonl',content);self.sql(f'select * from read_json({f})',error=1210,contains='no columns')

    def test_first_seen_column_order_and_key_reordering(self):
        f=self.objects([{'z':1,'a':2},{'a':3,'z':4,'later':5}])
        self.assertEqual(['z','a','later'],list(self.metadata(f)))
        self.assertEqual('1\t2\tNULL\n4\t3\t5',self.sql(f'select * from read_json({f}) order by z')[0])

    def test_many_batches_and_late_union_fields(self):
        rows=[{'id':i,'text':'中文-'+str(i),**({'late':True} if i==1002 else {})} for i in range(1003)]
        f=self.objects(rows)
        expected='\n'.join(str(i)+'\t'+('中文-'+str(i)).encode().hex().upper()+'\t'+('1' if i==1002 else 'NULL') for i in range(1003))
        self.assertEqual(expected,self.sql(f'select id,hex(text),late from read_json({f}) order by id')[0])
        self.assertEqual('1003\t502503\t1',self.sql(f'select count(*),sum(id),count(late) from read_ndjson({f})')[0])

    def test_batch_byte_limit_long_strings_and_metadata(self):
        f=self.objects([{'id':i,'text':chr(97+i)*1100000} for i in range(9)])
        self.assertGreaterEqual(int(self.metadata(f)['text']['Length']),1100000)
        self.assertEqual('\n'.join(f'{i}\t1100000\t{chr(97+i).encode().hex().upper()}' for i in range(9)),self.sql(f'select id,length(text),hex(right(text,1)) from read_json({f}) order by id')[0])

    def test_record_and_union_field_limits(self):
        f=self.file('large.jsonl','{"x":"'+'a'*(16*1024*1024)+'"}')
        self.sql(f'select * from read_json({f})',error=4019,contains='16 MiB')
        f=self.objects([{'k'+str(i):i} for i in range(1025)],'wide.jsonl')
        self.sql(f'select * from read_json({f})',error=4019,contains='schema exceeds')
        self.assertEqual('1',self.sql('select 1')[0])

    def test_jsonl_options_reject_other_formats_and_csv_options(self):
        f=self.objects([{'id':1}])
        for option in ["format='array'",'sample_size=10','header=true',"delimiter='|'","nullstr='NA'"]:
            self.sql(f'select * from read_json({f},{option})',error=1235)
        self.sql(f"select * from read_json({f},'xml')",error=1064)
        self.sql(f"select * from read_json({f},format='newline_delimited',FORMAT='newline_delimited')",error=1210)

    def test_default_off_and_disabled_after_use(self):
        f=self.objects([{'id':1}])
        for entry in ['read_json','read_ndjson']:
            self.sql(f'select * from {entry}({f})',enabled=False,error=1235)
        self.sql(f'select count(*) from read_json({f});set enable_file_sql=OFF;select * from read_ndjson({f})',error=1235)

    def test_schema_refresh_on_changed_file(self):
        f=self.objects([{'id':1}]);self.assertEqual('1',self.sql(f'select * from read_json({f})')[0])
        path=next(self.directory.glob(self.id().split('.')[-1]+'-data.jsonl'));path.write_text('{"renamed":"text"}\n')
        self.assertEqual(['renamed'],list(self.metadata(f)));self.assertEqual('text',self.sql(f'select * from read_json({f})')[0])

    def test_quoted_field_names(self):
        f=self.objects([{'select':'reserved','with space':'spaced','x-y':'dash','名':'中文'}],ascii=True)
        self.assertEqual('reserved\tspaced\tdash\t中文',self.sql(f'select `select`,`with space`,`x-y`,`名` from read_json({f})')[0])

    def test_seeded_json_roundtrip_with_missing_and_mixed_scalars(self):
        rng=random.Random(20261112);rows=[];choices=['中文😀','a"b','a\\b','line1\nline2','NULL','true','123','','2024-02-29','x\x00y']
        for i in range(257):
            row={'id':i,'text':rng.choice(choices),'number':rng.choice([None,-3,0,2.5]),'flag':rng.choice([None,True,False])}
            if i%7==0:row.pop('text')
            if i%11==0:row.pop('flag')
            rows.append(row)
        f=self.objects(rows,ascii=True)
        actual=[json.loads(line) for line in self.sql(f'select json_array(id,text,number,flag) from read_json({f}) order by id')[0].splitlines()]
        expected=[[r['id'],r.get('text'),r['number'],None if r.get('flag') is None else int(r['flag'])] for r in rows]
        self.assertEqual(expected,actual)


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client',required=True);parser.add_argument('--port',type=int,default=2887);parser.add_argument('--fixture-root',required=True)
    OPTIONS,rest=parser.parse_known_args();csv_base.OPTIONS=OPTIONS
    unittest.main(argv=[__file__]+rest,verbosity=2)
