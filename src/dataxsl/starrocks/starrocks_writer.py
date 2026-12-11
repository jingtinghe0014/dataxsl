"""Process-local, per-batch StarRocks Stream Load writer."""
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, time
from decimal import Decimal
import json
import logging
from time import perf_counter, sleep
from urllib.parse import quote, urljoin, urlsplit
from uuid import uuid4

import pandas as pd
import pymysql
import requests

from dataxsl.config import validate_schema
from dataxsl.register import PluginRegistry
from dataxsl.runtime import ProcessingCancelled
from dataxsl.transform import COLUMN_TYPES_SCHEMA, convert_value
from dataxsl.utils import resolve_secret
from dataxsl.writer import Writer

logger = logging.getLogger(__name__)


class _RetryableLoadError(RuntimeError):
    """Contains only a sanitized transport failure, never a server body or credential."""


NAME = {'type': 'string', 'pattern': r'^[A-Za-z_][A-Za-z0-9_]*$'}
TEXT = {'type': 'string', 'minLength': 1, 'pattern': r'^[^\x00\r\n]+$'}
POSITIVE = {'type': 'number', 'exclusiveMinimum': 0}
PORT = {'type': 'integer', 'minimum': 1, 'maximum': 65535}
SQL = {'anyOf': [{'type': 'null'}, {'type': 'string', 'pattern': r'\S'},
                 {'type': 'array', 'items': {'type': 'string', 'pattern': r'\S'}}]}
STARROCKS_WRITER_SCHEMA = {
    'type': 'object', 'required': ['db_config', 'table', 'column'], 'additionalProperties': False,
    'properties': {
        'table': NAME,
        'column': {'type': 'array', 'minItems': 1, 'uniqueItems': True, 'items': NAME},
        'writerMode': {'const': 'insert'},
        'db_config': {
            'type': 'object', 'required': ['host', 'user', 'password', 'database'],
            'additionalProperties': False,
            'properties': {
                'host': {'type': 'string', 'pattern': r'^[A-Za-z0-9_.:\-]+$'},
                'user': TEXT, 'password': {'type': 'string'}, 'database': NAME,
                'port': PORT, 'http_port': PORT, 'scheme': {'enum': ['http', 'https']},
            },
        },
        'pre_sql': SQL, 'post_sql': SQL, 'session': SQL,
        'additive_attr': {'type': ['object', 'null'],
                          'additionalProperties': {'type': ['string', 'number', 'boolean', 'null']}},
        'column_types': COLUMN_TYPES_SCHEMA,
        'connect_timeout': POSITIVE, 'read_timeout': POSITIVE,
        'load_timeout': {'type': 'integer', 'minimum': 1},
        'max_retry': {'type': 'integer', 'minimum': 0, 'maximum': 20},
        'backoff_factor': {'type': 'number', 'minimum': 0, 'maximum': 60},
        'label_prefix': {'type': 'string', 'pattern': r'^[A-Za-z][A-Za-z0-9_-]{0,39}$'},
        'verify': {'anyOf': [{'type': 'boolean'}, TEXT]},
    },
}


def sql_list(value):
    return [] if value is None else [value] if isinstance(value, str) else value


def json_value(value):
    # Decimal must not pass through float (financial values would lose precision).
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError('Nonfinite decimal')
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat(sep=' ')
    if isinstance(value, (date, time)):
        return value.isoformat()
    if hasattr(value, 'item'):
        return value.item()
    raise TypeError('Unsupported Stream Load value')


@PluginRegistry.register_writer('starrocks_writer')
class StarRocksWriter(Writer):
    schema = STARROCKS_WRITER_SCHEMA

    def __init__(self, **config):
        self.config = {
            'writerMode': 'insert', 'pre_sql': None, 'post_sql': None, 'session': None,
            'additive_attr': {}, 'column_types': {}, 'connect_timeout': 10,
            'read_timeout': 660, 'load_timeout': 600, 'max_retry': 3,
            'backoff_factor': 1, 'label_prefix': 'dataxsl', 'verify': True,
            **deepcopy(config),
        }
        self.rows_written = 0
        self.timings = {}
        self._password = None
        self._url = None

    def validate(self):
        validate_schema(self.config, self.schema, 'writer.parameter')
        if set(self.config['column_types']) - set(self.config['column']):
            raise ValueError('column_types must refer to target columns')
        if self.config['read_timeout'] <= self.config['load_timeout']:
            raise ValueError('read_timeout must exceed load_timeout (seconds)')
        db = self.config['db_config']
        if ':' in db['user']:
            raise ValueError('StarRocks Basic authentication user must not contain a colon')
        self._password = resolve_secret(db['password'])
        # requests Basic authentication encodes credentials as Latin-1.
        try:
            (db['user'] + ':' + self._password).encode('latin-1')
        except UnicodeEncodeError:
            raise ValueError('StarRocks HTTP credentials must be Latin-1 encodable') from None
        host = f"[{db['host']}]" if ':' in db['host'] else db['host']
        self._url = (f"{db.get('scheme', 'http')}://{host}:{db.get('http_port', 8030)}"
                     f"/api/{quote(db['database'], safe='')}/{quote(self.config['table'], safe='')}/_stream_load")

    def validate_columns(self, columns):
        columns = list(columns)
        for name in self.config['additive_attr'] or {}:
            if columns.count(name) > 1:
                raise ValueError('Ambiguous additive column')
            if name not in columns:
                columns.append(name)
        if len(columns) != len(self.config['column']):
            raise ValueError('Source/target column count mismatch; check reader output and writer.column')

    def _batch_payload(self, rows):
        if not isinstance(rows, pd.DataFrame):
            raise TypeError('Writer expects DataFrame batches')
        self.validate_columns(rows.columns)
        frame = rows.copy()
        for name, value in (self.config['additive_attr'] or {}).items():
            frame[name] = value
        records = []
        for offset, row in enumerate(frame.itertuples(index=False, name=None), 1):
            record = {}
            for column, value in zip(self.config['column'], row):
                try:
                    record[column] = convert_value(value, self.config['column_types'].get(column))
                except Exception:
                    raise ValueError(f'Field conversion failed at batch row {offset}, target {column}') from None
            records.append(record)
        try:
            return json.dumps(records, ensure_ascii=False, allow_nan=False,
                              default=json_value, separators=(',', ':')).encode('utf-8')
        except (TypeError, ValueError, UnicodeError):
            raise ValueError('Stream Load JSON serialization failed; check column types') from None

    @contextmanager
    def _timed(self, stage):
        started = perf_counter()
        try:
            yield
        finally:
            self.timings[stage] = self.timings.get(stage, 0.0) + perf_counter() - started

    def _execute_sql(self, statements):
        statements = sql_list(statements)
        if not statements:
            return
        db = self.config['db_config']
        connection = None
        try:
            connection = pymysql.connect(
                host=db['host'], port=db.get('port', 9030), user=db['user'],
                password=self._password, database=db['database'], charset='utf8mb4',
                autocommit=True, connect_timeout=self.config['connect_timeout'],
                read_timeout=self.config['read_timeout'], write_timeout=self.config['read_timeout'])
            with connection.cursor() as cursor:
                for statement in sql_list(self.config['session']) + statements:
                    cursor.execute(statement)
        except pymysql.MySQLError:
            raise RuntimeError('StarRocks SQL phase failed; inspect server logs') from None
        finally:
            if connection is not None:
                connection.close()

    def pre_deal(self):
        self._execute_sql(self.config['pre_sql'])

    def post_deal(self):
        self._execute_sql(self.config['post_sql'])

    @staticmethod
    def _endpoint_context(url, redirects):
        parsed = urlsplit(url)
        host = parsed.hostname or ''
        host = f'[{host}]' if ':' in host else host
        port = parsed.port or (443 if parsed.scheme == 'https' else 80)
        stage = 'initial endpoint' if redirects == 0 else f'redirect target (hop {redirects})'
        return f'{stage} {parsed.scheme}://{host}:{port}'

    def _request(self, session, url, payload, headers, redirects):
        try:
            return session.put(url, data=payload, headers=headers, allow_redirects=False,
                               timeout=(self.config['connect_timeout'], self.config['read_timeout']),
                               verify=self.config['verify'])
        except (requests.Timeout, requests.ConnectionError) as exc:
            raise _RetryableLoadError(
                f'{type(exc).__name__} at {self._endpoint_context(url, redirects)}') from None

    def _put(self, session, payload, headers):
        url = self._url
        for redirects in range(4):
            # FE redirects to BE/CN on another host. Explicitly preserve PUT, body and auth.
            with self._request(session, url, payload, headers, redirects) as response:
                if response.status_code in (307, 308):
                    target = urljoin(url, response.headers.get('Location', ''))
                    parsed, original = urlsplit(target), urlsplit(self._url)
                    if (redirects == 3 or not response.headers.get('Location') or
                            parsed.scheme not in ('http', 'https') or not parsed.hostname or
                            parsed.username is not None or parsed.password is not None or
                            (original.scheme == 'https' and parsed.scheme != 'https') or
                            parsed.path != original.path or parsed.query or parsed.fragment):
                        raise RuntimeError('Invalid StarRocks Stream Load redirect')
                    url = target
                    continue
                if response.status_code in (408, 429, 500, 502, 503, 504):
                    raise _RetryableLoadError(
                        f'HTTP {response.status_code} at {self._endpoint_context(url, redirects)}')
                if response.status_code in (401, 403):
                    stage = 'initial endpoint' if redirects == 0 else f'redirect target (hop {redirects})'
                    raise RuntimeError(
                        f'StarRocks Stream Load HTTP {response.status_code} at {stage}; '
                        'check HTTP credentials and INSERT privilege on the target table '
                        '(successful SQL login/pre_sql does not prove load permission)')
                if response.status_code != 200:
                    raise RuntimeError(f'StarRocks Stream Load HTTP {response.status_code}')
                try:
                    result = response.json()
                except ValueError:
                    raise RuntimeError('Invalid StarRocks Stream Load JSON response; outcome may be uncertain') from None
                if not isinstance(result, dict):
                    raise RuntimeError('Invalid StarRocks Stream Load response')
                return result
        raise RuntimeError('StarRocks redirect limit exceeded')

    def _load_batch(self, session, payload, count, queue):
        label = f"{self.config['label_prefix']}_{uuid4().hex}"
        headers = {'Content-Type': 'application/json', 'Expect': '100-continue',
                   'format': 'json', 'strip_outer_array': 'true',
                   'columns': ','.join(self.config['column']),
                   'strict_mode': 'true', 'max_filter_ratio': '0',
                   'timeout': str(self.config['load_timeout']), 'label': label}
        for attempt in range(self.config['max_retry'] + 1):
            last_reason = 'No load result returned'
            stop = getattr(queue, 'stop', None)
            if stop is not None and stop.is_set():
                raise ProcessingCancelled('StarRocks load cancelled')
            try:
                result = self._put(session, payload, headers)
            except _RetryableLoadError as exc:
                last_reason = str(exc)
                result = None
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_reason = type(exc).__name__
                result = None
            except requests.RequestException:
                raise RuntimeError(f'StarRocks Stream Load request failed; label={label}') from None
            if result is not None:
                if result.get('Label') != label:
                    raise RuntimeError(f'StarRocks response label mismatch; label={label}')
                status = result.get('Status')
                if status in ('Success', 'Publish Timeout'):
                    expected = {'NumberTotalRows': count, 'NumberLoadedRows': count,
                                'NumberFilteredRows': 0, 'NumberUnselectedRows': 0}
                    if any(type(result.get(key)) is not int or result[key] != value
                           for key, value in expected.items()):
                        raise RuntimeError(f'StarRocks loaded row count mismatch; label={label}; batch may be committed')
                    if status == 'Publish Timeout':
                        logger.warning('StarRocks batch committed; visibility pending, label=%s', label)
                    return
                if status == 'Label Already Exists':
                    # Only our own retry of these exact bytes can reuse this random label.
                    if attempt > 0 and result.get('ExistingJobStatus') == 'FINISHED':
                        return
                    if attempt == 0 or result.get('ExistingJobStatus') != 'RUNNING':
                        raise RuntimeError(f'StarRocks label not confirmed finished; label={label}')
                    last_reason = 'Label Already Exists; ExistingJobStatus=RUNNING'
                else:
                    # Never include response Message/ErrorURL: they may contain source values.
                    raise RuntimeError(f'StarRocks Stream Load rejected; label={label}; inspect server logs')
            if attempt < self.config['max_retry']:
                delay = min(60, self.config['backoff_factor'] * 2 ** attempt)
                logger.warning('StarRocks Stream Load attempt=%s/%s failed: %s; retry_in=%.1fs; label=%s',
                               attempt + 1, self.config['max_retry'] + 1, last_reason, delay, label)
                if stop is not None:
                    if stop.wait(delay):
                        raise ProcessingCancelled('StarRocks load cancelled')
                else:
                    sleep(delay)
        raise RuntimeError(f'StarRocks retry limit exceeded; label={label}; '
                           f'attempts={self.config["max_retry"] + 1}; last_error={last_reason}; '
                           'outcome may be uncertain')

    def write_parallel(self, queue):
        self.rows_written = 0
        self.timings = {}
        # No live sessions in the parent or in spawn-serialized plugin state.
        with requests.Session() as session:
            session.trust_env = False
            session.auth = (self.config['db_config']['user'], self._password)
            while True:
                rows = queue.get()
                if rows is None:
                    break
                with self._timed('transform_seconds'):
                    payload = self._batch_payload(rows)
                if len(rows):
                    with self._timed('execute_seconds'):
                        self._load_batch(session, payload, len(rows), queue)
                    self.rows_written += len(rows)
        return 0, None
