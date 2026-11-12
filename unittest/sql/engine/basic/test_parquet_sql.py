#!/usr/bin/env python3
"""Parquet SQL integration; independent test writer: pyarrow==21.0.0.

PyArrow is a test dependency only. seekdb reads Parquet with its native C++
reader and has no Arrow/Thrift/Snappy runtime or build dependencies.
"""
import argparse
import base64
import datetime as dt
import decimal
import json
import random
import re
import struct
import subprocess
import unittest
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
import test_csv_sql as csv_base
from test_csv_sql import literal

class ParquetSqlTest(unittest.TestCase):
    setUpClass=csv_base.CsvSqlTest.__dict__['setUpClass']
    tearDownClass=csv_base.CsvSqlTest.__dict__['tearDownClass']
    file=csv_base.CsvSqlTest.file
    sql=csv_base.CsvSqlTest.sql
    def write(self,table,name='data.parquet',**kwargs):
        path=self.directory/(self.id().split('.')[-1]+'-'+name)
        pq.write_table(table,path,**kwargs)
        return literal(path),path
    def metadata(self,f):
        result=subprocess.run([OPTIONS.client,'--protocol=tcp','-h127.0.0.1','-P'+str(OPTIONS.port),'-uroot','--password=',
            '--column-type-info','-vvv','-e',f'SET SESSION enable_file_sql=ON;select * from read_parquet({f}) limit 0'],text=True,capture_output=True,timeout=30)
        self.assertEqual(0,result.returncode,result.stderr)
        parts=re.split(r'Field\s+\d+:\s+`([^`]+)`\n',result.stdout)[1:]
        fields={name:dict(re.findall(r'^(Type|Length|Decimals|Flags):[ \t]*(.*)$',block,re.MULTILINE)) for name,block in zip(parts[::2],parts[1::2])}
        self.assertTrue(fields,result.stdout);return fields
    def test_official_fixture(self):
        source=Path(__file__).resolve().parents[4]/'tools/deploy/mysql_test/test_suite/file_sql/data/simple.parquet.b64'
        f=self.file('simple.parquet',base64.b64decode(source.read_bytes()))
        self.assertEqual('7\t0\t6\t21',self.sql(f'select count(*),min(c1),max(c1),sum(c1) from read_parquet({f}) p')[0])
    def test_eight_independent_fixtures(self):
        directory=Path(__file__).with_name('data')/'parquet'
        for path in sorted(directory.glob('v*.parquet')):
            with self.subTest(path=path.name):
                f=self.file(path.name,path.read_bytes())
                self.assertEqual('17\t136\t11\t13\t12\t14',self.sql(f'select count(*),sum(id),count(large),count(flag),count(score),count(text) from read_parquet({f})')[0])
                self.assertEqual('中文\t1\t-10000000000\t0\t1.25',self.sql(f'select text,id,large,flag,score from read_parquet({f}) where id=1')[0])
    def test_function_alias_options_and_case(self):
        f,_=self.write(pa.table({'id':[1,2]}))
        for fn in ['read_parquet','READ_PARQUET']:
            for alias in ['', ' p',' AS p']:
                for opts in ['',",format='parquet',sample_size=-1",",'parquet'"]:
                    self.assertEqual('1\n2',self.sql(f'select * from {fn}({f}{opts}){alias} order by id')[0])
    def test_basic_primitive_types(self):
        table=pa.Table.from_arrays([pa.array([True,False],type=pa.bool_()),pa.array([-2147483648,2147483647],type=pa.int32()),
            pa.array([-9223372036854775808,9223372036854775807],type=pa.int64()),pa.array([0.25,-1.5],type=pa.float32()),
            pa.array([1.125,-0.125],type=pa.float64()),pa.array(['123','true']),pa.array([b'a\x00\xff',b''],type=pa.binary()),
            pa.array([b'abcd',b'\x00\xffef'],type=pa.binary(4))],names=['b','i','big','f','d','s','raw','fixed'])
        for dictionary in [False,True]:
            f,_=self.write(table,str(dictionary)+'.parquet',use_dictionary=dictionary)
            self.assertEqual('1\t-2147483648\t-9223372036854775808\t0.25\t1.125\t123\t6100FF\t61626364\n0\t2147483647\t9223372036854775807\t-1.5\t-0.125\ttrue\t\t00FF6566',self.sql(f'select b,i,big,f,d,s,hex(raw),hex(fixed) from read_parquet({f}) order by i')[0])
    def test_footer_types_required_optional_and_null(self):
        schema=pa.schema([pa.field('id',pa.int64(),nullable=False),pa.field('s',pa.string()),pa.field('nothing',pa.null())])
        f,_=self.write(pa.Table.from_arrays([pa.array([1,2]),pa.array([None,'']),pa.nulls(2)],schema=schema))
        meta=self.metadata(f);self.assertEqual(['LONGLONG','VAR_STRING','NULL'],[x['Type'] for x in meta.values()])
        self.assertIn('NOT_NULL',meta['id']['Flags']);self.assertNotIn('NOT_NULL',meta['s']['Flags'])
        self.assertEqual('2\t1\t0\t0',self.sql(f'select count(*),count(s),count(nothing),sum(length(s)) from read_parquet({f})')[0])
    def test_empty_parquet_preserves_schema(self):
        f,_=self.write(pa.table({'id':pa.array([],type=pa.int64()),'s':pa.array([],type=pa.string())}))
        self.assertEqual('0\t0\tNULL',self.sql(f'select count(*),count(s),sum(id) from read_parquet({f})')[0]);self.assertEqual(['id','s'],list(self.metadata(f)))
    def test_all_null_pages_v1_v2(self):
        table=pa.table({'x':pa.array([None]*501,type=pa.int64()),'s':pa.array([None]*501,type=pa.string()),'b':pa.array([None]*501,type=pa.bool_())})
        for version in ['1.0','2.0']:
            for dictionary in [False,True]:
                f,_=self.write(table,version+str(dictionary)+'.parquet',data_page_version=version,use_dictionary=dictionary,row_group_size=97)
                self.assertEqual('501\t0\t0\t0',self.sql(f'select count(*),count(x),count(s),count(b) from read_parquet({f})')[0])
    def test_multiple_pages_and_row_groups(self):
        n=12003;table=pa.table({'id':range(n),'s':['row-'+str(i) for i in range(n)],'d':[None if i%13==0 else i/8 for i in range(n)]})
        for version in ['1.0','2.0']:
            f,_=self.write(table,version+'.parquet',row_group_size=3001,data_page_size=1024,write_batch_size=127,dictionary_pagesize_limit=2048,data_page_version=version)
            self.assertEqual(f'{n}\t{n*(n-1)//2}\t{n-(n+12)//13}',self.sql(f'select count(*),sum(id),count(d) from read_parquet({f})')[0])
            self.assertEqual('row-12002\nrow-12001\nrow-12000',self.sql(f'select s from read_parquet({f}) order by id desc limit 3')[0])
    def test_date_timestamp_negative_epoch_and_precision(self):
        dates=[dt.date(1,1,1),dt.date(1969,12,31),dt.date(2024,2,29),dt.date(9999,12,31),None]
        moments=[dt.datetime(1,1,1),dt.datetime(1969,12,31,23,59,59,999999),dt.datetime(2024,2,29,12,34,56,123456),dt.datetime(9999,12,31,23,59,59,999999),None]
        f,_=self.write(pa.table({'id':range(5),'day':pa.array(dates,type=pa.date32()),'moment':pa.array(moments,type=pa.timestamp('us'))}))
        meta=self.metadata(f);self.assertEqual('DATE',meta['day']['Type']);self.assertEqual('DATETIME',meta['moment']['Type']);self.assertEqual('6',meta['moment']['Decimals'])
        expected='\n'.join(f'{d.isoformat() if d else "NULL"}\t{m.isoformat(sep=" ",timespec="microseconds") if m else "NULL"}' for d,m in zip(dates,moments))
        self.assertEqual(expected,self.sql(f'select day,moment from read_parquet({f}) order by id')[0])
        f,_=self.write(pa.table({'x':pa.array([-1,0,1],type=pa.timestamp('ms'))}),'ms.parquet')
        self.assertEqual('1969-12-31 23:59:59.999\n1970-01-01 00:00:00.000\n1970-01-01 00:00:00.001',self.sql(f'select x from read_parquet({f})')[0])
    def test_legacy_int96(self):
        moments=[dt.datetime(1969,12,31,23,59,59,999999),dt.datetime(2024,2,29,12,34,56,123456),None]
        f,_=self.write(pa.table({'x':pa.array(moments,type=pa.timestamp('us'))}),use_deprecated_int96_timestamps=True)
        self.assertEqual('1969-12-31 23:59:59.999999\n2024-02-29 12:34:56.123456\nNULL',self.sql(f'select x from read_parquet({f})')[0])
    def test_signed_and_unsigned_integer_annotations(self):
        arrays=[pa.array([-(1<<(bits-1)),(1<<(bits-1))-1],type=getattr(pa,'int'+str(bits))()) for bits in [8,16,32,64]]
        arrays += [pa.array([0,(1<<bits)-1],type=getattr(pa,'uint'+str(bits))()) for bits in [8,16,32,64]]
        f,_=self.write(pa.Table.from_arrays(arrays,names=['i8','i16','i32','i64','u8','u16','u32','u64']))
        expected='\n'.join('\t'.join(str(a[row].as_py()) for a in arrays) for row in range(2))
        self.assertEqual(expected,self.sql(f'select * from read_parquet({f})')[0]);self.assertEqual('VAR_STRING',self.metadata(f)['u64']['Type'])
    def test_decimal_exact_text_without_rounding(self):
        values=[decimal.Decimal('-12345678901234567890.1234567890'),decimal.Decimal('0.0000000001'),None]
        f,_=self.write(pa.table({'x':pa.array(values,type=pa.decimal128(38,10))}))
        self.assertEqual('-12345678901234567890.1234567890\n0.0000000001\nNULL',self.sql(f'select x from read_parquet({f})')[0])
        f,_=self.write(pa.table({'x':pa.array([decimal.Decimal('-12.34'),decimal.Decimal('0.00')],type=pa.decimal128(9,2))}),'intdecimal.parquet',store_decimal_as_integer=True)
        self.assertEqual('-12.34\n0.00',self.sql(f'select x from read_parquet({f})')[0])
    def test_projection_skips_corrupt_unselected_chunk(self):
        table=pa.table({'id':[1,2,3],'bad':['a','b','c']})
        f,path=self.write(table,use_dictionary=False,compression='NONE')
        info=pq.read_metadata(path).row_group(0).column(1);data=bytearray(path.read_bytes());data[info.data_page_offset]=255;path.write_bytes(data)
        self.assertEqual('1\n2\n3',self.sql(f'select id from read_parquet({f})')[0]);self.assertEqual('3',self.sql(f'select count(*) from read_parquet({f})')[0])
        self.sql(f'select bad from read_parquet({f})',error=4070,contains='Parquet')
    def test_count_star_skips_all_data_pages(self):
        f,path=self.write(pa.table({'x':range(10)}),use_dictionary=False,compression='NONE')
        data=bytearray(path.read_bytes());data[4]=255;path.write_bytes(data)
        self.assertEqual('10',self.sql(f'select count(*) from read_parquet({f})')[0]);self.sql(f'select x from read_parquet({f})',error=4070)
    def test_page_checksum_corruption(self):
        f,path=self.write(pa.table({'x':range(100)}),use_dictionary=False,compression='NONE',write_page_checksum=True)
        data=bytearray(path.read_bytes());offset=pq.read_metadata(path).row_group(0).column(0).data_page_offset;data[offset+pq.read_metadata(path).row_group(0).column(0).total_compressed_size-1]^=1;path.write_bytes(data)
        self.sql(f'select sum(x) from read_parquet({f})',error=4070,contains='checksum')
    def test_bad_header_footer_and_truncated_file(self):
        f,path=self.write(pa.table({'x':[1,2,3]}));original=path.read_bytes()
        for data in [b'',b'PAR1',original[:-1],original[:30],b'FAIL'+original[4:],original[:-8]+b'\xff'*4+b'PAR1']:
            path.write_bytes(data);self.sql(f'select * from read_parquet({f})',error=4019 if len(data)>8 and data[-8:-4]==b'\xff'*4 else 4070)
    def test_float_extremes_and_signed_zero(self):
        values=[0.,-0.,float.fromhex('0x1.fffffffffffffp+1023'),float.fromhex('0x0.0000000000001p-1022'),-1e-300]
        f,_=self.write(pa.table({'x':pa.array(values,type=pa.float64())}),use_dictionary=False)
        actual=[float(x) for x in self.sql(f'select x from read_parquet({f})')[0].splitlines()]
        self.assertEqual(values,actual)
    def test_long_snappy_literals_and_overlapping_copies(self):
        rng=random.Random(7321)
        values=['x'*200000,''.join(chr(rng.randrange(32,127)) for _ in range(100000)), '中文'*50000, None]
        f,_=self.write(pa.table({'id':range(4),'s':values}),use_dictionary=False,compression='SNAPPY')
        expected='\n'.join('NULL' if x is None else x.encode().hex().upper() for x in values)
        self.assertEqual(expected,self.sql(f'select hex(s) from read_parquet({f}) order by id')[0])
    def test_unsupported_unselected_codec_is_not_decompressed(self):
        f,_=self.write(pa.table({'id':[1,2,3],'extra':['a','b','c']}),compression={'id':'SNAPPY','extra':'GZIP'})
        self.assertEqual('1\n2\n3',self.sql(f'select id from read_parquet({f})')[0])
        self.assertEqual('3',self.sql(f'select count(*) from read_parquet({f})')[0])
        self.sql(f'select extra from read_parquet({f})',error=1235)
    def test_unsupported_structure_codec_and_encoding_are_explicit(self):
        cases=[(pa.table({'x':[[1,2]]}),{}),(pa.table({'x':[{'a':1}]}),{}),(pa.table({'x':[1]}),{'compression':'GZIP'}),
            (pa.table({'x':[1,2,3]}),{'use_dictionary':False,'column_encoding':'DELTA_BINARY_PACKED'}),
            (pa.table({'x':pa.array([1],type=pa.timestamp('ns'))}),{})]
        for i,(table,kwargs) in enumerate(cases):
            f,_=self.write(table,str(i)+'.parquet',**kwargs);self.sql(f'select * from read_parquet({f})',error=1235)
    def test_ambiguous_column_names(self):
        for names in [['x','X'],['e','é']]:
            f,_=self.write(pa.Table.from_arrays([pa.array([1]),pa.array([2])],names=names))
            self.sql(f'select * from read_parquet({f})',error=4070,contains='ambiguous')
    def test_default_off_path_and_option_validation(self):
        f,_=self.write(pa.table({'x':[1]}))
        self.sql(f'select * from read_parquet({f})',enabled=False,error=1235)
        for opts in [',header=true',",delimiter=';'",",format='csv'",',sample_size=10']:
            self.sql(f'select * from read_parquet({f}{opts})',error=1235)
        self.sql(f"select * from read_parquet({f},format='parquet',format='parquet')",error=1210)
        self.sql("select * from read_parquet('/etc/passwd')",error=9731)
        self.sql(f'select x from read_parquet({f}) where x=1');self.sql(f'select missing from read_parquet({f})',error=1054)
    def test_filter_aggregate_sort_and_expressions(self):
        f,_=self.write(pa.table({'id':range(51),'x':[None if i%7==0 else i/4 for i in range(51)],'s':[str(i%3) for i in range(51)]}),row_group_size=11)
        self.assertEqual('13\t3.25\t49',self.sql(f"select count(*),min(x),max(id) from read_parquet({f}) where id>10 and s='1'")[0])
        self.assertEqual('100\t50\n98\t49\n96\t48',self.sql(f'select id*2,id from read_parquet({f}) order by id desc limit 3')[0])
    def test_seeded_roundtrip_all_rows(self):
        rng=random.Random(20261112)
        rows=[{'id':i,'x':rng.choice([None,-2147483648,0,2147483647]),'b':rng.choice([None,True,False]),
            'd':rng.choice([None,-1.25,0.,2.5]),'s':rng.choice([None,'','123','true','中文😀','a\x00b','a\nb'])} for i in range(1003)]
        table=pa.Table.from_pylist(rows,schema=pa.schema([('id',pa.int64()),('x',pa.int32()),('b',pa.bool_()),('d',pa.float64()),('s',pa.string())]))
        for version in ['1.0','2.0']:
            f,_=self.write(table,version+'.parquet',row_group_size=127,data_page_size=512,data_page_version=version)
            actual=[json.loads(line) for line in self.sql(f'select json_array(id,x,b,d,s) from read_parquet({f}) order by id')[0].splitlines()]
            expected=[[r['id'],r['x'],None if r['b'] is None else int(r['b']),r['d'],r['s']] for r in rows];self.assertEqual(expected,actual)

if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client',required=True);parser.add_argument('--port',type=int,default=2887);parser.add_argument('--fixture-root',required=True)
    OPTIONS,rest=parser.parse_known_args();csv_base.OPTIONS=OPTIONS
    unittest.main(argv=[__file__]+rest,verbosity=2)
