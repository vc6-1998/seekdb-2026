#!/usr/bin/env python3
"""Type-inference SQL regressions. Uses the CSV reader; implements no other format."""
import argparse
import csv
import io
import itertools
import math
import re
import subprocess
import unittest
import test_csv_sql as csv_base


class TypeInferenceSqlTest(unittest.TestCase):
    setUpClass = csv_base.CsvSqlTest.__dict__['setUpClass']
    tearDownClass = csv_base.CsvSqlTest.__dict__['tearDownClass']
    file = csv_base.CsvSqlTest.file
    sql = csv_base.CsvSqlTest.sql

    def values(self, values, name='values.csv'):
        records = ['id,value\n']
        for index, value in enumerate(values):
            if value is None:
                field = 'NULL'
            elif '\x00' in value:
                field = '"' + value.replace('"','""') + '"'
            else:
                out = io.StringIO(newline='')
                csv.writer(out, lineterminator='\n').writerow([value])
                field = out.getvalue()[:-1]
            records.append(f'{index},{field}\n')
        return self.file(name, ''.join(records))

    def metadata(self, path):
        result = subprocess.run([
            OPTIONS.client, '--protocol=tcp', '--connect-timeout=5', '-h127.0.0.1',
            '-P' + str(OPTIONS.port), '-uroot', '--password=', '--column-type-info', '-vvv',
            '--default-character-set=utf8mb4', '-e',
            f'set enable_file_sql=ON; select * from read_csv({path}) limit 0'],
            text=True, capture_output=True, timeout=30)
        self.assertEqual(0, result.returncode, result.stderr)
        pieces = re.split(r'Field\s+\d+:\s+`([^`]+)`\n', result.stdout)[1:]
        fields = {}
        for name, block in zip(pieces[::2], pieces[1::2]):
            fields[name] = dict(re.findall(r'^(Type|Length|Decimals|Flags):[ \t]*(.*)$', block, re.MULTILINE))
        self.assertTrue(fields, result.stdout)
        return fields

    def test_all_seven_types_and_native_metadata(self):
        f = self.file('seven.csv', 'b,i,d,s,a,t,n\nTrUe,-12,+1.5,text,2024-02-29,2024-02-29T12:34:56.123456,NULL\n')
        meta = self.metadata(f)
        self.assertEqual(['TINY','LONGLONG','DOUBLE','VAR_STRING','DATE','DATETIME','NULL'], [m['Type'] for m in meta.values()])
        for name in ['b','i','d','s','a','t']: self.assertIn('NOT_NULL', meta[name]['Flags'])
        self.assertNotIn('NOT_NULL', meta['n']['Flags']); self.assertEqual('6', meta['t']['Decimals'])
        self.assertGreaterEqual(int(meta['s']['Length']),4)
        self.assertEqual('1\t-12\t1.5\ttext\t2024-02-29\t2024-02-29 12:34:56.123456\tNULL', self.sql(f'select * from read_csv({f})')[0])

    def test_signed_integer_extremes(self):
        values = ['-9223372036854775808', '9223372036854775807', '+000001', '-0']
        f = self.values(values)
        self.assertEqual('LONGLONG', self.metadata(f)['value']['Type'])
        self.assertEqual('-9223372036854775808\n9223372036854775807\n1\n0', self.sql(f'select value from read_csv({f}) order by id')[0])

    def test_integer_overflow_preserves_original_digits(self):
        values = ['9223372036854775808','-9223372036854775809','18446744073709551615','9'*100,'+001']
        f = self.values(values)
        self.assertEqual('VAR_STRING', self.metadata(f)['value']['Type'])
        self.assertEqual('\n'.join(values), self.sql(f'select value from read_csv({f}) order by id')[0])

    def test_floating_extremes_survive_execution(self):
        values = ['1.7976931348623157e308','-1.7976931348623157e308','2.2250738585072014e-308','4.9406564584124654e-324','.5','1.','+1.25e2','-0.0']
        f = self.values(values)
        self.assertEqual('DOUBLE', self.metadata(f)['value']['Type'])
        observed = self.sql(f'select value from read_csv({f}) order by id')[0].splitlines()
        self.assertEqual([float(v) for v in values], [float(v) for v in observed])
        self.assertTrue(all(math.isfinite(float(v)) for v in observed))

    def test_floating_overflow_and_underflow_remain_text(self):
        values = ['1e309','-1e309','1e-9999','-1e-9999','1.5']
        f = self.values(values)
        self.assertEqual('VAR_STRING', self.metadata(f)['value']['Type'])
        self.assertEqual('\n'.join(values), self.sql(f'select value from read_csv({f}) order by id')[0])

    def test_non_decimal_and_partial_tokens_remain_text(self):
        values = ['NaN','-Inf','Infinity','0x10','0x1p2','1e','1e+','1.2.3','1_000','+','-','.', ' 1', '1 ', '\t1', 'TRUE ', '', '１２', '1\x00suffix']
        for index, value in enumerate(values):
            f = self.values([value],str(index)+'.csv')
            self.assertEqual('VAR_STRING',self.metadata(f)['value']['Type'],repr(value))
            self.assertEqual(value.encode().hex().upper(),self.sql(f'select hex(value) from read_csv({f})')[0])

    def test_boolean_and_numeric_widening(self):
        f = self.values(['TrUe','FALSE','+2','-3'])
        self.assertEqual('LONGLONG',self.metadata(f)['value']['Type'])
        self.assertEqual('1\n0\n2\n-3',self.sql(f'select value from read_csv({f}) order by id')[0])
        self.assertEqual('0',self.sql(f'select sum(value) from read_csv({f})')[0])
        f = self.values(['TrUe','FALSE','.5'],'float.csv')
        self.assertEqual('DOUBLE',self.metadata(f)['value']['Type'])
        self.assertEqual('1.5',self.sql(f'select sum(value) from read_csv({f})')[0])

    def test_incompatible_values_keep_text_spelling(self):
        for index, values in enumerate([['TrUe','2024-02-29','+001'],['2024-02-29','3.5'],['2024-02-29T01:02:03.000001','text']]):
            f = self.values(values,str(index)+'.csv')
            self.assertEqual('VAR_STRING',self.metadata(f)['value']['Type'])
            self.assertEqual('\n'.join(values),self.sql(f'select value from read_csv({f}) order by id')[0])

    def test_nulls_do_not_change_each_concrete_type(self):
        for index,(value,expected) in enumerate([('TRUE','TINY'),('2','LONGLONG'),('2.5','DOUBLE'),('text','VAR_STRING'),('2024-02-29','DATE'),('2024-02-29 01:02:03.1','DATETIME')]):
            f=self.values([None,value,None],str(index)+'.csv');meta=self.metadata(f)['value']
            self.assertEqual(expected,meta['Type']);self.assertNotIn('NOT_NULL',meta['Flags'])
            self.assertEqual('3\t1\t2',self.sql(f'select count(*),count(value),sum(value is null) from read_csv({f})')[0])

    def test_all_null_and_header_only(self):
        f=self.values([None,None]);meta=self.metadata(f)['value']
        self.assertEqual('NULL',meta['Type']);self.assertNotIn('NOT_NULL',meta['Flags'])
        self.assertEqual('2\t0\tNULL\tmissing',self.sql(f"select count(*),count(value),sum(value),coalesce(min(value),'missing') from read_csv({f})")[0])
        f=self.file('header.csv','a,b\n')
        self.assertEqual(['NULL','NULL'],[m['Type'] for m in self.metadata(f).values()])
        self.assertEqual('0\t0',self.sql(f'select count(*),count(a) from read_csv({f})')[0])

    def test_empty_text_is_not_null_type(self):
        f=self.file('quoted.csv','missing,emptytext,literalnull\nNULL,"","NULL"\n')
        self.assertEqual(['NULL','VAR_STRING','VAR_STRING'],[m['Type'] for m in self.metadata(f).values()])
        self.assertEqual('1\t0\t0\tNULL',self.sql(f'select missing is null,emptytext is null,length(emptytext),literalnull from read_csv({f})')[0])

    def test_valid_gregorian_date_boundaries(self):
        values=['0001-01-01','9999-12-31','2000-02-29','2024-02-29']
        f=self.values(values);self.assertEqual('DATE',self.metadata(f)['value']['Type'])
        self.assertEqual('\n'.join(values),self.sql(f'select value from read_csv({f}) order by id')[0])

    def test_invalid_dates_and_datetimes_are_text(self):
        values=['0000-01-01','1900-02-29','2100-02-29','2023-02-29','2024-04-31','2024-13-01','2024-01-00','2024-1-01','2024-01-01 24:00:00','2024-01-01 00:60:00','2024-01-01 00:00:60','2024-01-01T00:00:00Z','2024-01-01 00:00:00.1234567']
        for index,value in enumerate(values):
            f=self.values([value],str(index)+'.csv');self.assertEqual('VAR_STRING',self.metadata(f)['value']['Type'],value)
            self.assertEqual(value,self.sql(f'select value from read_csv({f})')[0])

    def test_fractional_datetime_precision(self):
        for index,fraction in enumerate(['1','123','123456']):
            f=self.values(['2024-02-29T23:59:59.'+fraction],str(index)+'.csv');meta=self.metadata(f)['value']
            self.assertEqual('DATETIME',meta['Type']);self.assertEqual(str(len(fraction)),meta['Decimals'])
            self.assertEqual('2024-02-29 23:59:59.'+fraction,self.sql(f'select value from read_csv({f})')[0])

    def test_date_datetime_widening_preserves_precision(self):
        values=['2024-02-29','2024-03-01 01:02:03.123','2024-03-02T03:04:05.123456']
        f=self.values(values);meta=self.metadata(f)['value']
        self.assertEqual('DATETIME',meta['Type']);self.assertEqual('6',meta['Decimals'])
        self.assertEqual('2024-02-29 00:00:00.000000\n2024-03-01 01:02:03.123000\n2024-03-02 03:04:05.123456',self.sql(f'select value from read_csv({f}) order by id')[0])

    def test_schema_is_independent_of_row_order(self):
        for label,values in [('numeric',['TRUE','2','3.5']),('temporal',['2024-02-29','2024-03-01T01:02:03.1','2024-03-02 00:00:00.123456']),('overflow',['TRUE','1.5','9223372036854775808'])]:
            signatures=[]
            for index,permutation in enumerate(itertools.permutations(values)):
                f=self.values(permutation,label+str(index)+'.csv');meta=self.metadata(f)['value']
                signatures.append((meta['Type'],meta['Decimals'],meta['Flags'],meta['Length']))
                # In addition to metadata, read every row to exercise widened conversions.
                self.assertEqual(3,len(self.sql(f'select value from read_csv({f}) order by id')[0].splitlines()))
            self.assertTrue(all(x==signatures[0] for x in signatures))

    def test_late_values_influence_schema_before_limit(self):
        f=self.values(['1']*1003+['2.5']);self.assertEqual('DOUBLE',self.metadata(f)['value']['Type'])
        self.assertEqual('1004\t1005.5',self.sql(f'select count(*),sum(value) from read_csv({f})')[0])
        f=self.values(['2024-02-29']*1003+['2023-02-29'],'late-date.csv')
        self.assertEqual('VAR_STRING',self.metadata(f)['value']['Type'])
        self.assertEqual('2024-02-29',self.sql(f'select value from read_csv({f}) limit 1')[0])

    def test_varchar_byte_length_metadata_and_no_truncation(self):
        text='中文'*18000+'😀';f=self.values(['short',text])
        meta=self.metadata(f)['value'];self.assertEqual('VAR_STRING',meta['Type'])
        self.assertGreaterEqual(int(meta['Length']),len(text.encode()))
        self.assertEqual(f'{len(text.encode())}\t{len(text)}\tF09F9880',self.sql(f'select length(value),char_length(value),hex(right(value,1)) from read_csv({f}) where id=1')[0])


if __name__=='__main__':
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client',required=True);parser.add_argument('--port',type=int,default=2887);parser.add_argument('--fixture-root',required=True)
    OPTIONS,rest=parser.parse_known_args();csv_base.OPTIONS=OPTIONS
    unittest.main(argv=[__file__]+rest,verbosity=2)
