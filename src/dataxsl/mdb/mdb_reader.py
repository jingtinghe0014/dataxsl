"""Read an Access table in bounded batches using a process-local ODBC connection."""
from contextlib import contextmanager
from copy import deepcopy
from ctypes.util import find_library
import importlib
import logging
import os
from pathlib import Path
import re
import sys
import sysconfig
from time import perf_counter

import pandas as pd

from dataxsl.config import validate_schema
from dataxsl.reader import Reader
from dataxsl.register import PluginRegistry
from dataxsl.runtime import ProcessingCancelled
from dataxsl.transform import TYPES, convert_value
from dataxsl.utils import resolve_secret

logger = logging.getLogger(__name__)
TEXT = {'type': 'string', 'minLength': 1, 'pattern': r'^[^\x00\r\n]+$'}
MDB_READER_SCHEMA = {
    'type': 'object', 'required': ['path', 'table'], 'additionalProperties': False,
    'properties': {
        'path': TEXT, 'table': TEXT,
        'driver': {'anyOf': [{'type': 'null'}, TEXT]},
        'password': {'type': ['string', 'null']},
        'chunk_size': {'type': 'integer', 'minimum': 1},
        'connect_timeout': {'type': 'integer', 'minimum': 1},
        'query_timeout': {'type': ['integer', 'null'], 'minimum': 1},
        'use_cols': {'anyOf': [{'type': 'null'}, {
            'type': 'array', 'minItems': 1, 'uniqueItems': True,
            'items': {'type': 'integer', 'minimum': 0}}]},
        'column': {'type': ['array', 'null'], 'items': {
            'type': 'object', 'required': ['index'], 'additionalProperties': False,
            'properties': {
                'index': {'anyOf': [{'type': 'integer', 'minimum': 0},
                                    {'type': 'string', 'pattern': r'^[0-9]+$'}]},
                'type': {'enum': sorted(TYPES)}, 'format': {'type': 'string'},
            },
        }},
    },
}


def load_odbc():
    try:
        return importlib.import_module('pyodbc')
    except (ImportError, OSError):
        raise RuntimeError('MDB Reader requires dataxsl[mdb] and an Access/MDBTools ODBC driver') from None


def odbc_value(value):
    return '{' + value.replace('}', '}}') + '}'


def find_mdbtools_library():
    """Look in the current Python architecture's library paths, Unicode first."""
    if sys.platform == 'darwin':
        directories = [Path(prefix) / 'opt/mdbtools/lib/odbc'
                       for prefix in ('/opt/homebrew', '/usr/local')]
        suffix = '.dylib'
    elif sys.platform.startswith('linux'):
        directories = []
        multiarch = sysconfig.get_config_var('MULTIARCH')
        if multiarch:
            directories.extend(Path(root) / multiarch / 'odbc' for root in ('/usr/lib', '/lib'))
        directories.extend(Path(root) / 'odbc' for root in
                           ('/usr/lib64', '/usr/lib', '/usr/local/lib64', '/usr/local/lib', '/lib64', '/lib'))
        directories.extend(Path(root) for root in ('/usr/lib64', '/usr/lib', '/usr/local/lib64', '/usr/local/lib'))
        suffix = '.so'
    else:
        return None
    for name in ('mdbodbcW', 'mdbodbc'):
        for directory in directories:
            library = directory / f'lib{name}{suffix}'
            if library.is_file():
                return str(library)
        library = find_library(name)
        if library:
            return library
    return None


def database_error(stage, error):
    state = error.args[0] if error.args else ''
    suffix = f' (SQLSTATE {state})' if isinstance(state, str) and re.fullmatch(r'[A-Z0-9]{5}', state) else ''
    return RuntimeError(f'MDB {stage} failed{suffix}; check file, table and ODBC driver configuration')


@PluginRegistry.register_reader('mdb_reader')
class MDBReader(Reader):
    schema = MDB_READER_SCHEMA

    def __init__(self, **config):
        self.config = {'driver': 'auto', 'password': None, 'chunk_size': 1000,
                       'connect_timeout': 10, 'query_timeout': None,
                       'use_cols': None, 'column': None, **deepcopy(config)}
        if isinstance(self.config.get('path'), Path):
            self.config['path'] = str(self.config['path'])
        self._driver = None
        self._password = None
        self._mdbtools = False
        self._connection = self._cursor = None
        self._columns = None
        self._indexes = []
        self._converters = []
        self._source_width = 0
        self.init_timings = {}
        self.timings = {}

    def _resolve_driver(self, odbc):
        driver = self.config['driver']
        if driver is None or driver.lower() == 'auto':
            driver = os.environ.get('DATAXSL_MDB_DRIVER') or 'auto'
            validate_schema(driver, TEXT, 'DATAXSL_MDB_DRIVER')
        if driver.lower() == 'auto':
            installed = odbc.drivers()
            access_names = ('Microsoft Access Driver (*.mdb, *.accdb)', 'Microsoft Access Driver (*.mdb)')
            mdbtools_names = ('MDBToolsW', 'MDBTools Unicode', 'MDBTools', 'MDBToolsODBC')
            preferred = access_names + mdbtools_names if sys.platform == 'win32' else mdbtools_names + access_names
            driver = next((candidate for name in preferred for candidate in installed
                           if name.lower() == candidate.lower()), None)
            if driver is None:
                driver = find_mdbtools_library()
        if driver is None:
            raise RuntimeError('No Access/MDBTools ODBC driver found; install the platform ODBC driver '
                               'and configure reader.parameter.driver or DATAXSL_MDB_DRIVER')
        if ('/' in driver or '\\' in driver) and not Path(driver).is_file():
            raise ValueError('reader.parameter.driver must name an existing driver library')
        self._driver = driver
        self._mdbtools = any(name in driver.lower() for name in ('mdbtools', 'mdbodbc'))
        if self._mdbtools:
            # MDBTools parses DBQ literally; braces are not unescaped by this driver.
            if any(char in str(Path(self.config['path']).resolve()) for char in ';{}\r\n\x00'):
                raise ValueError('MDBTools file path cannot contain semicolons, braces or control characters')
            if self.config['password'] is not None:
                raise ValueError('MDBTools password authentication is unsupported; use the Access ODBC driver')
            if self.config['query_timeout'] is not None:
                raise ValueError('MDBTools query_timeout is unsupported; omit it or use the Access ODBC driver')

    def validate(self):
        validate_schema(self.config, self.schema, 'reader.parameter')
        path = Path(self.config['path'])
        if path.suffix.lower() not in {'.mdb', '.accdb'} or not path.is_file():
            raise ValueError('reader.path must name an existing .mdb or .accdb file')
        # A single table identifier only; no arbitrary SQL, filters, or write statements.
        if any(char in self.config['table'] for char in '[]'):
            raise ValueError('MDB table name must not contain square brackets')
        columns = self.config['column'] or []
        if len({int(item['index']) for item in columns}) != len(columns):
            raise ValueError('reader.parameter.column contains duplicate indexes')
        if any('format' in item and 'type' not in item for item in columns):
            raise ValueError('reader.parameter.column format requires type')
        self._resolve_driver(load_odbc())  # Fail missing dependencies before writer pre_sql; no DB connection.

    def pre_deal(self):
        if self.config['password'] is not None:
            self._password = resolve_secret(self.config['password'])

    def post_deal(self):
        pass

    def output_columns(self):
        return self._columns

    def _connect(self, odbc):
        path = str(Path(self.config['path']).resolve())
        connection_string = f'DRIVER={odbc_value(self._driver)};DBQ={path if self._mdbtools else odbc_value(path)};'
        options = {'autocommit': True, 'timeout': self.config['connect_timeout']}
        if not self._mdbtools:
            # MDBTools opens with MDB_NOFLAGS (read-only), but does not implement SQL_ATTR_ACCESS_MODE.
            options['readonly'] = True
            if self.config['password'] is not None:
                if self._password is None:
                    self.pre_deal()
                if '\x00' in self._password:
                    raise ValueError('MDB password must not contain NUL')
                connection_string += f'PWD={odbc_value(self._password)};'
        return odbc.connect(connection_string, **options)

    def prepare_read(self):
        if self._connection is not None:
            raise RuntimeError('MDB reader is already prepared')
        started = perf_counter()
        odbc = load_odbc()
        try:
            if self._driver is None:
                self.validate()
            self._connection = self._connect(odbc)
            if self.config['query_timeout'] is not None:
                self._connection.timeout = self.config['query_timeout']
            self._cursor = self._connection.cursor()
            self._cursor.arraysize = self.config['chunk_size']
            self._cursor.execute(f'SELECT * FROM [{self.config["table"]}]')
            if not self._cursor.description:
                raise ValueError('MDB table did not return column metadata')
            names = [entry[0] for entry in self._cursor.description]
            self._source_width = len(names)
            self._indexes = self.config['use_cols'] if self.config['use_cols'] is not None else list(range(len(names)))
            if max(self._indexes) >= len(names):
                raise ValueError('MDB use_cols index exceeds source column count')
            self._columns = [names[index] for index in self._indexes]
            self._converters = []
            for item in self.config['column'] or []:
                index = int(item['index'])
                if index >= len(self._columns):
                    raise ValueError('MDB column index exceeds output column count')
                if 'type' in item:
                    self._converters.append((index, {k: v for k, v in item.items() if k != 'index'}))
        except odbc.Error as error:
            self._close(suppress_errors=True)
            raise database_error('initialization', error) from None
        except BaseException:
            self._close(suppress_errors=True)
            raise
        finally:
            self.init_timings = {'prepare_seconds': perf_counter() - started}

    @contextmanager
    def _timed(self, stage):
        started = perf_counter()
        try:
            yield
        finally:
            self.timings[stage] = self.timings.get(stage, 0.0) + perf_counter() - started

    def read_parallel(self, queue):
        self.timings = {}
        row_number = 0
        odbc = load_odbc()
        try:
            if self._cursor is None:
                self.prepare_read()
            while True:
                stop = getattr(queue, 'stop', None)
                if stop is not None and stop.is_set():
                    raise ProcessingCancelled('Job cancelled')
                with self._timed('fetch_seconds'):
                    rows = self._cursor.fetchmany(self.config['chunk_size'])
                if not rows:
                    break
                with self._timed('transform_seconds'):
                    records = []
                    for row in rows:
                        row_number += 1
                        if len(row) != self._source_width:
                            raise ValueError('MDB row width differs from table metadata')
                        selected = [row[index] for index in self._indexes]
                        for index, spec in self._converters:
                            try:
                                selected[index] = convert_value(selected[index], spec)
                            except Exception:
                                raise ValueError(f'MDB conversion failed at source row {row_number}, '
                                                 f'output column index {index}, type {spec["type"]}') from None
                        records.append(selected)
                with self._timed('dataframe_seconds'):
                    frame = pd.DataFrame(records, columns=self._columns, dtype=object)
                with self._timed('enqueue_seconds'):
                    queue.put(frame)
                # MDBTools can restart the scan on another fetch after a partial
                # fetchmany result has already consumed SQL_NO_DATA.
                if len(rows) < self.config['chunk_size']:
                    break
            return 0, None
        except odbc.Error as error:
            raise database_error('reading', error) from None
        finally:
            with self._timed('close_seconds'):
                self._close(suppress_errors=sys.exc_info()[0] is not None)

    def _close(self, suppress_errors=False):
        resources = (self._cursor, self._connection)
        self._cursor = self._connection = None
        errors = []
        for resource in resources:
            if resource is not None:
                try:
                    resource.close()
                except Exception as error:
                    errors.append(error)
                    logger.error('Failed to close MDB resource: %s', type(error).__name__)
        if errors and not suppress_errors:
            raise RuntimeError('Failed to close MDB reader resources') from None

    def cleanup(self):
        self._close()
