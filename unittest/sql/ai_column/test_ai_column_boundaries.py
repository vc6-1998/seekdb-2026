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
        if 'base-10 integer' in system:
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
