#!/usr/bin/env python3
"""CSV-only integration against an isolated seekdb. No third-party Python dependencies.

python3 unittest/sql/engine/basic/test_csv_sql.py --client PATH --port 2887 \
    --fixture-root /path/allowed/by/secure_file_priv
"""
import argparse
import csv
import io
import random
import subprocess
import tempfile
import unittest
from pathlib import Path


def literal(value):
    return "'" + str(value).replace("\\", "\\\\").replace("'", "''") + "'"


class CsvSqlTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.temp = tempfile.TemporaryDirectory(prefix='csv-regression-', dir=OPTIONS.fixture_root)
        cls.directory = Path(cls.temp.name)

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def file(self, name, content):
        path = self.directory / (self.id().split('.')[-1] + '-' + name)
        path.write_bytes(content.encode() if isinstance(content, str) else content)
        return literal(path)

    def sql(self, query, enabled=True, error=None, contains=None):
        prefix = 'SET SESSION enable_file_sql=ON;' if enabled else ''
        result = subprocess.run([
            OPTIONS.client, '--protocol=tcp', '--connect-timeout=5', '-h127.0.0.1',
            '-P' + str(OPTIONS.port), '-uroot', '--password=', '--batch', '--raw',
            '--skip-column-names', '--default-character-set=utf8mb4', '-e', prefix + query],
            text=True, capture_output=True, timeout=90)
        if error is not None:
            self.assertNotEqual(0, result.returncode, result.stdout)
            self.assertIn('ERROR ' + str(error) + ' ', result.stderr)
            if contains: self.assertIn(contains, result.stderr)
        else:
            self.assertEqual(0, result.returncode, result.stderr)
        return result.stdout.rstrip('\n'), result.stderr

    def test_default_off(self):
        f = self.file('a.csv', 'id\n1\n')
        self.assertEqual('0', self.sql('select @@session.enable_file_sql', enabled=False)[0])
        self.sql(f'select * from read_csv({f})', enabled=False, error=1235)

    def test_official_csv_output(self):
        source = Path(__file__).resolve().parents[4] / 'tools/deploy/mysql_test/test_suite/file_sql/data/basic.csv'
        f = self.file('a.csv', source.read_bytes())
        output, _ = self.sql(f"select id,name,score,active,day,created,replace(note,char(10),'<NL>'),id__2 from read_csv({f}) f order by id")
        self.assertEqual('1\tAlice\t98.5\t1\t2026-08-01\t2026-08-01 10:11:12\thello,<NL>world\t101\n'
                         '2\tBob\t87\t0\tNULL\tNULL\tplain\t102\n'
                         '3\tChen\t90.25\t1\t2026-08-03\t2026-08-03 12:13:14\tsay "hi"\t103', output)
        self.assertEqual('3\t6\t91.92\t2', self.sql(f'select count(*),sum(id),round(avg(score),2),sum(active) from read_csv({f}, header=true, sample_size=-1) as f')[0])

    def test_star_aliases_and_projection(self):
        f = self.file('a.csv', 'id,name,third\n1,Alice,tail\n2,Bob,end\n')
        for alias in ['', ' f', ' AS f']:
            self.assertEqual('1\tAlice\ttail\n2\tBob\tend', self.sql(f'select * from read_csv({f}){alias} order by id')[0])
        self.assertEqual('tail\t1\nend\t2', self.sql(f'select third,id from read_csv({f}) f order by id')[0])
        self.sql(f'select nonexistent from read_csv({f})', error=1054)

    def test_no_header(self):
        f = self.file('a.csv', '1,Alice\n2,Bob')
        self.assertEqual('1\tAlice\n2\tBob', self.sql(f'select * from read_csv({f},header=false) order by column1')[0])

    def test_bom_in_both_header_modes(self):
        for header, content in [(True, b'\xef\xbb\xbfid,text\r\n1,abc\r\n'), (False, b'\xef\xbb\xbf1,abc')]:
            f = self.file(str(header) + '.csv', content)
            self.assertEqual('1\tabc', self.sql(f'select * from read_csv({f},header={str(header).lower()})')[0])

    def test_lf_crlf_and_final_record(self):
        for i, suffix in enumerate(['\n', '\r\n', '\r']):
            f = self.file(str(i) + '.csv', suffix.join(['id,text', '1,abc', '2,xyz']))
            self.assertEqual('1\tabc\n2\txyz', self.sql(f'select * from read_csv({f}) order by id')[0])

    def test_multiline_quotes_and_escaping(self):
        f = self.file('a.csv', 'id,text\r\n1,"a,b\r\nc"\r\n2,"say ""hi"""\r\n')
        self.assertEqual('1\t612C620D0A63\n2\t7361792022686922', self.sql(f'select id,hex(text) from read_csv({f}) order by id')[0])

    def test_custom_delimiter_quote_escape_null(self):
        f = self.file('a.csv', "id|text|optional\n1|'it\\'s|ok'|NA\n2|'slash\\\\x'|'NA'\n")
        opts = f"delimiter='|', quote={literal(chr(39))}, escape={literal(chr(92))}, nullstr='NA'"
        self.assertEqual("1\tit's|ok\tNULL\n2\tslash\\x\tNA", self.sql(f'select * from read_csv({f},{opts}) order by id')[0])

    def test_custom_quote_defaults_escape_to_quote(self):
        f = self.file('a.csv', "id|text\n1|'it''s'\n")
        self.assertEqual("1\tit's", self.sql(f'select * from read_csv({f},delim={literal(chr(124))},quote={literal(chr(39))})')[0])

    def test_quoted_empty_and_null_literals(self):
        f = self.file('a.csv', 'id,emptyq,emptyn,nullq,nulln\n1,"",,"NULL",NULL\n')
        self.assertEqual('0\t0\t1\tNULL\t1', self.sql(f'select emptyq is null,length(emptyq),emptyn is null,nullq,nulln is null from read_csv({f})')[0])

    def test_empty_null_marker(self):
        f = self.file('a.csv', 'id,a,b,c\n1,,"",NULL\n')
        self.assertEqual('1\t0\t0\tNULL', self.sql(f"select a is null,b is null,length(b),c from read_csv({f},nullstr='')")[0])

    def test_unicode_and_embedded_nul(self):
        text = '中文😀e\u0301\x00尾'
        f = self.file('a.csv', 'id,text\n1,"' + text + '"\n')
        self.assertEqual(text.encode().hex().upper(), self.sql(f'select hex(text) from read_csv({f})')[0])

    def test_header_names(self):
        f = self.file('a.csv', 'id,id,ID__2,\n1,2,3,4\n')
        self.assertEqual('1\t2\t3\t4', self.sql(f'select id,id__2,ID__2__2,column4 from read_csv({f})')[0])

    def test_header_only(self):
        f = self.file('a.csv', 'id,text\n')
        self.assertEqual('0', self.sql(f'select count(*) from read_csv({f})')[0])

    def test_empty_file(self):
        f = self.file('a.csv', b'')
        self.sql(f'select * from read_csv({f})', error=1210, contains='CSV header is missing')

    def test_bad_field_counts(self):
        for i, data in enumerate(['id,text\n1\n', 'id,text\n1,a,extra\n']):
            f = self.file(str(i) + '.csv', data)
            self.sql(f'select * from read_csv({f})', error=1210, contains='line 2')

    def test_bad_quote_diagnostics(self):
        for i, (data, reason) in enumerate([
            ('id,text\n1,"unterminated', 'unterminated'),
            ('id,text\n1,"ok"x\n', 'after closing'),
            ('id,text\n1,a"b\n', 'unquoted')]):
            f = self.file(str(i) + '.csv', data)
            _, err = self.sql(f'select * from read_csv({f})', error=1210, contains=reason)
            self.assertIn('line 2', err); self.assertIn('column 2', err)

    def test_utf8_rejection(self):
        for i, data in enumerate([b'id,text\n1,\xff\n', b'id,\xed\xa0\x80\n1,abc\n', b'id,text\n1,\xf4\x90\x80\x80\n']):
            f = self.file(str(i) + '.csv', data)
            self.sql(f'select * from read_csv({f})', error=1210, contains='UTF-8')

    def test_invalid_options(self):
        f = self.file('a.csv', 'id\n1\n')
        for option in ["delimiter='xx'", "delimiter=''", "delimiter=char(10)", "quote='xx'", "nullstr=1", "header='yes'", 'header=null', 'unknown_option=true', 'sample_size=10', 'sample_size=0']:
            _, err = self.sql(f'select * from read_csv({f},{option})', error=1235) if option.startswith(('unknown_', 'sample_')) else self.raw_error(f'select * from read_csv({f},{option})')
            self.assertNotIn('Internal error', err)
        self.sql(f"select * from read_csv({f},'xml')", error=1064)

    def raw_error(self, query):
        result = subprocess.run([OPTIONS.client, '--protocol=tcp', '--connect-timeout=5', '-h127.0.0.1', '-P'+str(OPTIONS.port), '-uroot', '--password=', '-e', 'set enable_file_sql=ON;' + query], text=True, capture_output=True, timeout=30)
        self.assertNotEqual(0, result.returncode); return result.stdout, result.stderr

    def test_duplicate_options(self):
        f = self.file('a.csv', 'id\n1\n')
        self.sql(f'select * from read_csv({f},header=true,HEADER=false)', error=1210)
        self.sql(f"select * from read_csv({f},delim='|',delimiter=';')", error=1210)

    def test_record_and_column_limits(self):
        f = self.file('big.csv', 'id,text\n1,' + 'x' * (16*1024*1024 + 1))
        self.raw_error(f'select * from read_csv({f})')
        f = self.file('wide.csv', ','.join(['a']*1025))
        self.raw_error(f'select * from read_csv({f})')
        self.assertEqual('1', self.sql('select 1')[0])

    def test_many_batches_and_full_schema_pass(self):
        content = 'id,text\n' + ''.join(f'{i},value-{i}\n' for i in range(1003))
        f = self.file('a.csv', content)
        rows = self.sql(f'select id,text from read_csv({f}) order by id')[0].splitlines()
        self.assertEqual([f'{i}\tvalue-{i}' for i in range(1003)], rows)
        self.assertEqual('1003\t502503', self.sql(f'select count(*),sum(id) from read_csv({f})')[0])

    def test_batch_byte_limit_with_long_strings(self):
        f = self.file('a.csv', 'id,text\n' + ''.join(f'{i},' + chr(97+i)*1100000 + '\n' for i in range(9)))
        self.assertEqual('\n'.join(f'{i}\t1100000\t{chr(97+i).encode().hex().upper()}' for i in range(9)), self.sql(f'select id,length(text),hex(right(text,1)) from read_csv({f}) order by id')[0])

    def test_seeded_csv_writer_roundtrip(self):
        randomizer = random.Random(20261112)
        alphabet = ['plain', 'a,b', 'say "hi"', 'line1\nline2', 'cr\r\nlf', '中文😀', '', 'NULL', '\\x', ' tail ']
        rows = [(i, ''.join(randomizer.choice(alphabet) for _ in range(1,5))) for i in range(513)]
        out = io.StringIO(newline=''); writer = csv.writer(out, quoting=csv.QUOTE_ALL, lineterminator='\r\n')
        writer.writerow(['id','text']); writer.writerows(rows)
        f = self.file('a.csv', out.getvalue())
        self.assertEqual('\n'.join(f'{i}\t{text.encode().hex().upper()}' for i,text in rows), self.sql(f'select id,hex(text) from read_csv({f}) order by id')[0])

    def test_full_file_validation_before_limit(self):
        f = self.file('a.csv', 'id,text\n1,ok\n2,good\n3,bad,extra\n')
        self.sql(f'select * from read_csv({f},sample_size=-1) limit 1', error=1210, contains='line 4')

    def test_repeated_queries_and_disable_after_use(self):
        f = self.file('a.csv', 'id,text\n1,Alice\n')
        self.assertEqual('1\n1', self.sql(f'select count(*) from read_csv({f});select count(*) from read_csv({f})')[0])
        self.sql(f'select count(*) from read_csv({f});set enable_file_sql=OFF;select count(*) from read_csv({f})', error=1235)

    def test_schema_refresh_between_statements(self):
        f = self.file('a.csv', 'id,text\n1,old\n')
        self.assertEqual('1\told', self.sql(f'select * from read_csv({f})')[0])
        path = next(self.directory.glob(self.id().split('.')[-1] + '-a.csv'))
        path.write_text('id,text\n2,new\n3,more\n')
        self.assertEqual('2\tnew\n3\tmore', self.sql(f'select * from read_csv({f}) order by id')[0])

    def test_ordinary_sql_unchanged(self):
        self.assertEqual('ab\t3\t1', self.sql("select concat('a','b'),1+2,json_length('[1]')")[0])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--client', required=True)
    parser.add_argument('--port', type=int, default=2887)
    parser.add_argument('--fixture-root', required=True)
    OPTIONS, rest = parser.parse_known_args()
    unittest.main(argv=[__file__] + rest, verbosity=2)
