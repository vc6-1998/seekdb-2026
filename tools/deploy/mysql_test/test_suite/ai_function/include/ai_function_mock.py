#!/usr/bin/env python3
"""Local protocol and malformed-response fixtures for AI function SQL tests."""
import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


def directory(port):
    return Path('/tmp/seekdb_ai_function_mock_%d' % port)


def stop(port):
    pid_file = directory(port) / 'server.pid'
    if pid_file.exists():
        try:
            pid = int(pid_file.read_text())
            os.kill(pid, signal.SIGTERM)
            for _ in range(50):
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    break
                time.sleep(0.02)
        except ProcessLookupError:
            pass
        pid_file.unlink(missing_ok=True)


def start(port):
    work = directory(port)
    work.mkdir(parents=True, exist_ok=True)
    stop(port)
    (work / 'requests.jsonl').write_text('')
    (work / 'assertions.jsonl').write_text('')
    with (work / 'server.out').open('w') as output:
        process = subprocess.Popen([sys.executable, __file__, 'serve', str(port)],
                                   stdin=subprocess.DEVNULL, stdout=output, stderr=output,
                                   start_new_session=True)
    (work / 'server.pid').write_text(str(process.pid))
    for _ in range(100):
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=0.05):
                return
        except OSError:
            if process.poll() is not None:
                break
            time.sleep(0.03)
    raise RuntimeError('mock did not start on port %d' % port)


def serve(port):
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, *_):
            pass

        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers['Content-Length'])))
            status = 200
            response = {}
            try:
                assert isinstance(body.get('model'), str) and body['model']
                if self.path.endswith('/embeddings') or self.path.endswith('/api/embed'):
                    values = body.get('input')
                    assert isinstance(values, list) and values
                    assert all(isinstance(value, str) for value in values)
                    dimension = body.get('dimensions', 768)
                    assert isinstance(dimension, int) and dimension > 0
                    vectors = [[float(sum(value.encode('utf-8')) % 997)] + [0.25] * (dimension - 1)
                               for value in values]
                    if '/bad-dimension/' in self.path:
                        vectors[0] = vectors[0][:-1]
                    if '/bad-element/' in self.path:
                        vectors[0][0] = 'invalid'
                    if '/overflow-element/' in self.path:
                        vectors[0][0] = 1e308
                    if '/empty-vector/' in self.path:
                        vectors[0] = []
                    if '/inconsistent/' in self.path and len(vectors) > 1:
                        vectors[-1] = vectors[-1][:-1]
                    if self.path.endswith('/api/embed'):
                        response = {'embeddings': vectors}
                    else:
                        data = [{'index': i, 'embedding': vector} for i, vector in enumerate(vectors)]
                        if '/bad-index/' in self.path:
                            data[-1]['index'] = len(data)
                        if '/duplicate-index/' in self.path and len(data) > 1:
                            data[-1]['index'] = data[0]['index']
                        if '/missing-index/' in self.path:
                            data[0].pop('index')
                        response = {'data': list(reversed(data))}
                    if '/bad-type/' in self.path:
                        response = {'data': {}, 'embeddings': {}}
                elif self.path.endswith('/rerank'):
                    documents = body.get('documents')
                    assert isinstance(documents, list) and 0 < len(documents) <= 20
                    assert all(isinstance(value, str) for value in documents)
                    query = body.get('query')
                    scores = [{'index': i, 'relevance_score': float(value == query)}
                              for i, value in enumerate(documents)]
                    if '/integer-score/' in self.path:
                        for score in scores:
                            score['relevance_score'] = int(score['relevance_score'])
                    if '/bad-index/' in self.path:
                        scores[-1]['index'] = len(scores)
                    if '/duplicate-index/' in self.path and len(scores) > 1:
                        scores[-1]['index'] = scores[0]['index']
                    if '/bad-score/' in self.path:
                        scores[0]['relevance_score'] = 'invalid'
                    if '/bool-score/' in self.path:
                        scores[0]['relevance_score'] = False
                    if '/missing-result/' in self.path:
                        scores.pop()
                    response = {'results': list(reversed(scores))}
                    if '/bad-type/' in self.path:
                        response = {'results': {}}
                else:
                    if self.path.endswith('/api/generate'):
                        assert body.get('stream') is False
                        content = body.get('prompt')
                        assert isinstance(content, str) and content
                        response = {'response': content}
                    else:
                        messages = body.get('messages')
                        assert isinstance(messages, list) and messages
                        content = messages[-1]['content']
                        assert isinstance(content, str) and content
                        response = {'choices': [{'message': {'content': content}}]}
                    if '/bad-type/' in self.path:
                        response = {'response': 42, 'choices': [{'message': {'content': 42}}]}
                    if '/empty/' in self.path:
                        response = {'response': '', 'choices': [{'message': {'content': ''}}]}
                    if '/missing/' in self.path:
                        response = {}
                if '/http-error/' in self.path:
                    status, response = 400, {'error': {'message': 'injected failure'}}
                if '/root-array/' in self.path:
                    response = []
            except AssertionError:
                status, response = 400, {'error': {'message': 'invalid request protocol'}}
            event = {'path': self.path, 'body': body, 'status': status,
                     'authorization': self.headers.get('Authorization', '')}
            with lock:
                with (directory(port) / 'requests.jsonl').open('a') as output:
                    output.write(json.dumps(event, ensure_ascii=False) + '\n')
            payload = (b'{broken' if '/invalid-json/' in self.path else
                       json.dumps(response, ensure_ascii=False).encode('utf-8'))
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    ThreadingHTTPServer(('127.0.0.1', port), Handler).serve_forever()


def assert_requests(port, kind):
    events = [json.loads(line) for line in (directory(port) / 'requests.jsonl').read_text().splitlines()]
    if kind == 'batch':
        events = [event for event in events if event['path'].endswith('/embeddings')]
        assert any(len(event['body']['input']) > 1 for event in events), events
        assert all(None not in event['body']['input'] for event in events), events
    elif kind == 'ollama':
        events = [event for event in events if '/api/' in event['path']]
        assert events and all(not event['authorization'] for event in events), events
        assert all(event['body'].get('stream') is False for event in events if event['path'].endswith('/generate'))
    elif kind == 'config':
        assert any(event['body'].get('temperature') == 0.2 and event['body'].get('max_tokens') == 16
                   for event in events), events
    elif kind == 'ollama-config':
        assert any(event['body'].get('options', {}).get('temperature') == 0.2
                   and event['body'].get('options', {}).get('num_predict') == 16 for event in events), events
    elif kind in ('filtered', 'limit'):
        values = [value for event in events for value in event['body'].get('input', [])]
        assert values == (['third'] if kind == 'filtered' else ['first']), values
    elif kind == 'no-requests':
        assert not events, events
    elif kind == 'multi-batch':
        batches = [event['body']['input'] for event in events if 'input' in event['body']]
        assert len(batches) >= 3 and any(len(batch) > 1 for batch in batches), batches
        assert all(0 < len(batch) <= 64 and None not in batch for batch in batches), batches
    elif kind == 'groups':
        assert any(event['path'].endswith('/api/embed') and event['body'].get('dimensions') == 4
                   and len(event['body']['input']) == 2 for event in events), events
        assert any(event['path'].endswith('/embeddings') and event['body'].get('dimensions') == 3
                   and len(event['body']['input']) == 2 for event in events), events
    else:
        raise ValueError(kind)
    summary = {'assertion': kind, 'request_count': len(events), 'requests': [
        {'path': event['path'], 'model': event['body'].get('model'),
         'dimensions': event['body'].get('dimensions'),
         'input_count': len(event['body'].get('input', []))}
        for event in events]}
    with (directory(port) / 'assertions.jsonl').open('a') as output:
        output.write(json.dumps(summary) + '\n')
    print('mock_%s=ok' % kind)


if __name__ == '__main__':
    mode, port = sys.argv[1], int(sys.argv[2])
    if mode == 'start':
        start(port)
    elif mode == 'stop':
        stop(port)
    elif mode == 'serve':
        serve(port)
    elif mode == 'assert':
        assert_requests(port, sys.argv[3])
    elif mode == 'reset':
        (directory(port) / 'requests.jsonl').write_text('')
    else:
        raise ValueError(mode)
