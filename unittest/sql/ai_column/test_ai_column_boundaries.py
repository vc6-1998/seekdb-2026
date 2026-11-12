"""Focused integration boundaries for the native AI COLUMN implementation.

Uses an already running isolated seekdb; the caller supplies its client and port.
"""
import argparse
import json
import subprocess
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ARGS = None
EVENTS = []
LOCK = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_args):
        pass

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
        messages = body.get('messages', [])
        user = next((m['content'] for m in messages if m['role'] == 'user'), '')
        system = next((m['content'] for m in messages if m['role'] == 'system'), '')
        fail = self.path == '/fail'
        if user.startswith('numeric:'):
            content = user[len('numeric:'):]
        elif 'base-10 integer' in system:
            content = 'not-an-integer' if user == 'bad-integer' else '7'
        elif 'valid JSON value' in system:
            content = json.dumps({'input': user})
        else:
            content = 'mock:' + user
        payload = {'error': {'message': 'boundary failure'}} if fail else {
            'choices': [{'message': {'role': 'assistant', 'content': content}}]}
        with LOCK:
            EVENTS.append((self.path, user))
        raw = json.dumps(payload).encode()
        self.send_response(400 if fail else 200)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)


def sql(statement, error=None):
    proc = subprocess.run([ARGS.client, '-h127.0.0.1', '-P' + str(ARGS.port),
                           '-uroot', '--batch', '--raw', '--skip-column-names'],
                          input=statement, text=True, capture_output=True, timeout=30)
    if error is None:
        if proc.returncode:
            raise AssertionError(proc.stderr)
    elif proc.returncode == 0 or 'ERROR ' + str(error) not in proc.stderr:
        raise AssertionError('Expected error %s: %s' % (error, proc.stderr))
    return proc.stdout.strip()


def wait_ready(query):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        if sql(query) == '1':
            return
        time.sleep(0.1)
    raise AssertionError('Timed out: ' + query)


class AiColumnBoundaries(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        sql("DELETE FROM oceanbase.__all_ai_column_task WHERE database_name='ai_column_boundaries'")
        sql('DROP DATABASE IF EXISTS ai_column_boundaries; CREATE DATABASE ai_column_boundaries;')
        for name, path in [('boundary_ok', '/complete'), ('boundary_fail', '/fail')]:
            sql("CALL DBMS_AI_SERVICE.CREATE_AI_MODEL('%s', '%s');" % (
                name, json.dumps({'type': 'completion', 'model_name': 'boundary'})))
            config = json.dumps({'ai_model_name': name,
                                 'url': 'http://127.0.0.1:%s%s' % (cls.server.server_port, path),
                                 'access_key': 'synthetic-boundary-key', 'provider': 'openai',
                                 'request_model_name': 'boundary'})
            sql("CALL DBMS_AI_SERVICE.CREATE_AI_MODEL_ENDPOINT('%s_ep', '%s');" % (name, config))

    @classmethod
    def tearDownClass(cls):
        sql('DROP DATABASE ai_column_boundaries;')
        for name in ['boundary_ok', 'boundary_fail']:
            sql("CALL DBMS_AI_SERVICE.DROP_AI_MODEL_ENDPOINT('%s_ep');" % name)
            sql("CALL DBMS_AI_SERVICE.DROP_AI_MODEL('%s');" % name)
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join(timeout=5)

    def test_ordinary_write_with_failed_ai_and_readonly_results(self):
        sql("""CREATE TABLE ai_column_boundaries.failed (
          id BIGINT PRIMARY KEY, title VARCHAR(100), body VARCHAR(100),
          answer VARCHAR(200) AI COLUMN (AI_COMPLETE('boundary_fail',body))
          WITH(sync_mode='async', max_retries=0));
          INSERT INTO ai_column_boundaries.failed(id,title,body) VALUES(1,'before','failure');""")
        wait_ready("SELECT COUNT(*)=0 FROM oceanbase.__all_ai_column_task WHERE database_name='ai_column_boundaries' AND table_name='failed'")
        self.assertEqual(sql("SET SESSION ai_column_strict_read=ON; UPDATE ai_column_boundaries.failed SET title='after' WHERE id=1; SELECT title FROM ai_column_boundaries.failed"), 'after')
        sql('SET SESSION ai_column_strict_read=ON; SELECT answer FROM ai_column_boundaries.failed', error=11120)
        sql("UPDATE ai_column_boundaries.failed SET answer='forged' WHERE id=1", error=1235)
        sql("INSERT INTO ai_column_boundaries.failed(id,answer) VALUES(2,'forged')", error=1235)

    def test_group_mixed_terminal_outcomes(self):
        sql("""CREATE TABLE ai_column_boundaries.mixed (
          id BIGINT PRIMARY KEY, body VARCHAR(100),
          good VARCHAR(200) AI COLUMN(AI_COMPLETE('boundary_ok',body)) WITH(max_retries=0),
          bad JSON AI COLUMN(AI_COMPLETE('boundary_fail',body)) WITH(max_retries=0));
          INSERT INTO ai_column_boundaries.mixed(id,body) VALUES(1,'mixed');""")
        wait_ready("SELECT COUNT(*)=0 FROM oceanbase.__all_ai_column_task WHERE database_name='ai_column_boundaries' AND table_name='mixed'")
        self.assertEqual(sql("SELECT good='mock:mixed' AND bad IS NULL FROM ai_column_boundaries.mixed"), '1')
        self.assertEqual(sql('SET SESSION ai_column_strict_read=ON; SELECT good FROM ai_column_boundaries.mixed'), 'mock:mixed')
        sql('SET SESSION ai_column_strict_read=ON; SELECT bad FROM ai_column_boundaries.mixed', error=11120)

    def test_malformed_integer_is_terminal(self):
        sql("""CREATE TABLE ai_column_boundaries.numeric_result (
          id BIGINT PRIMARY KEY, body VARCHAR(100),
          answer BIGINT AI COLUMN(AI_COMPLETE('boundary_ok',body)) WITH(max_retries=0));
          INSERT INTO ai_column_boundaries.numeric_result(id,body) VALUES(1,'bad-integer');""")
        wait_ready("SELECT COUNT(*)=0 FROM oceanbase.__all_ai_column_task WHERE database_name='ai_column_boundaries' AND table_name='numeric_result'")
        self.assertEqual(sql('SELECT answer IS NULL FROM ai_column_boundaries.numeric_result'), '1')
        with LOCK:
            self.assertEqual(EVENTS.count(('/complete', 'bad-integer')), 1)

    def test_added_and_modified_definition_backfills_existing_rows(self):
        sql("""CREATE TABLE ai_column_boundaries.evolving(id BIGINT PRIMARY KEY,body VARCHAR(100));
          INSERT INTO ai_column_boundaries.evolving VALUES(1,'existing');
          ALTER TABLE ai_column_boundaries.evolving ADD COLUMN answer VARCHAR(200)
          AI COLUMN(AI_COMPLETE('boundary_ok',body)) WITH(max_retries=0);""")
        wait_ready("SELECT answer='mock:existing' FROM ai_column_boundaries.evolving")
        meta = "SELECT state_column_id,request_column_id,result_spec_column_id FROM oceanbase.__all_ai_column a JOIN oceanbase.__all_table t ON a.table_id=t.table_id WHERE t.table_name='evolving'"
        before = sql(meta)
        sql("""ALTER TABLE ai_column_boundaries.evolving MODIFY COLUMN answer VARCHAR(200)
          AI COLUMN(AI_COMPLETE('boundary_ok',concat('changed:',body))) WITH(max_retries=0);""")
        wait_ready("SELECT answer='mock:changed:existing' FROM ai_column_boundaries.evolving")
        self.assertEqual(before, sql(meta))
        self.assertIn('changed:', sql('USE ai_column_boundaries; SHOW AI COLUMNS FROM evolving'))
        with LOCK:
            self.assertEqual(EVENTS.count(('/complete', 'existing')), 1)
            self.assertEqual(EVENTS.count(('/complete', 'changed:existing')), 1)

    def test_declaration_rejects_executable_model_or_config(self):
        for expr in ["AI_COMPLETE(concat('boundary','_ok'),body)",
                     "AI_COMPLETE('boundary_ok' OR (SELECT 1),body)",
                     "AI_COMPLETE('boundary_ok',body,(SELECT JSON_OBJECT()))"]:
            sql("CREATE TABLE ai_column_boundaries.unsafe(id BIGINT PRIMARY KEY,body VARCHAR(100),answer VARCHAR(100) AI COLUMN(%s))" % expr, error=1210)

    def test_numeric_and_datetime_conversion_boundaries(self):
        sql("""CREATE TABLE ai_column_boundaries.conversions (
          id BIGINT PRIMARY KEY, small_input VARCHAR(100), decimal_input VARCHAR(100),
          float_input VARCHAR(100), time_input VARCHAR(100),
          small_result TINYINT AI COLUMN(AI_COMPLETE('boundary_ok',small_input)) WITH(max_retries=0),
          decimal_result DECIMAL(4,2) AI COLUMN(AI_COMPLETE('boundary_ok',decimal_input)) WITH(max_retries=0),
          float_result DOUBLE AI COLUMN(AI_COMPLETE('boundary_ok',float_input)) WITH(max_retries=0),
          time_result DATETIME AI COLUMN(AI_COMPLETE('boundary_ok',time_input)) WITH(max_retries=0));
          INSERT INTO ai_column_boundaries.conversions(id,small_input,decimal_input,float_input,time_input)
          VALUES(1,'numeric:256','numeric:123.45','numeric:1.25','numeric:invalid-date'),
          (2,'numeric:127','numeric:99.99','numeric:2.5','numeric:2026-11-13 01:02:03');""")
        wait_ready("SELECT COUNT(*)=0 FROM oceanbase.__all_ai_column_task WHERE table_id IN (SELECT t.table_id FROM oceanbase.__all_table t JOIN oceanbase.__all_database d ON d.database_id=t.database_id WHERE d.database_name='ai_column_boundaries' AND t.table_name='conversions')")
        self.assertEqual(sql("SELECT small_result IS NULL AND decimal_result IS NULL AND float_result=1.25 AND time_result IS NULL FROM ai_column_boundaries.conversions WHERE id=1"), '1')
        self.assertEqual(sql("SELECT small_result=127 AND decimal_result=99.99 AND float_result=2.5 AND time_result='2026-11-13 01:02:03' FROM ai_column_boundaries.conversions WHERE id=2"), '1')
        sql('SET SESSION ai_column_strict_read=ON; SELECT small_result FROM ai_column_boundaries.conversions', error=11120)

    def test_composite_quoted_primary_key(self):
        key = "a'b\\c"
        literal = "X'%s'" % key.encode().hex()
        sql("""CREATE TABLE ai_column_boundaries.composite_key (
          tenant_id BIGINT, id VARCHAR(100), body VARCHAR(100), PRIMARY KEY(tenant_id,id),
          answer VARCHAR(200) AI COLUMN(AI_COMPLETE('boundary_ok',body)) WITH(max_retries=0));
          INSERT INTO ai_column_boundaries.composite_key(tenant_id,id,body) VALUES(3,%s,'composite');""" % literal)
        wait_ready("SELECT answer='mock:composite' FROM ai_column_boundaries.composite_key")
        self.assertEqual(sql('SELECT id=%s FROM ai_column_boundaries.composite_key' % literal), '1')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--client', required=True)
    parser.add_argument('--port', type=int, default=2887)
    ARGS, remaining = parser.parse_known_args()
    unittest.main(argv=['test_ai_column_boundaries'] + remaining)
