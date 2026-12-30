"""Stream headerless, delimiter-separated records in bounded batches."""
import codecs
from copy import deepcopy
from itertools import batched
from pathlib import Path

import pandas as pd

from dataxsl.config import validate_schema
from dataxsl.reader import Reader
from dataxsl.register import PluginRegistry
from dataxsl.runtime import ProcessingCancelled
from dataxsl.transform import TYPES, convert_value


TXT_READER_SCHEMA = {
    'type': 'object', 'required': ['path', 'fieldDelimiter'], 'additionalProperties': False,
    'properties': {
        'path': {'type': 'string', 'minLength': 1},
        'encode': {'type': 'string', 'minLength': 1},
        'fieldDelimiter': {'type': 'string', 'minLength': 1, 'pattern': r'^[^\r\n]+\Z'},
        'chunk_size': {'type': 'integer', 'minimum': 1},
        'column': {'type': 'array', 'minItems': 1, 'items': {
            'type': 'object', 'required': ['index'], 'additionalProperties': False,
            'properties': {
                'index': {'anyOf': [{'type': 'integer', 'minimum': 0},
                                    {'type': 'string', 'pattern': r'^[0-9]+\Z'}]},
                'type': {'enum': sorted(TYPES)}, 'format': {'type': 'string'},
            },
        }},
    },
}


@PluginRegistry.register_reader('txt_reader')
class TxtReader(Reader):
    schema = TXT_READER_SCHEMA

    def __init__(self, **config):
        self.config = {'encode': 'utf-8', 'chunk_size': 1000, **deepcopy(config)}
        if isinstance(self.config.get('path'), Path):
            self.config['path'] = str(self.config['path'])
        self._columns = None
        self._width = 0
        self._encoding = None

    def validate(self):
        validate_schema(self.config, self.schema, 'reader.parameter')
        if not Path(self.config['path']).is_file():
            raise ValueError('reader.path must name an existing file')
        specs = self.config.get('column', [])
        indexes = [int(spec['index']) for spec in specs]
        if len(set(indexes)) != len(indexes):
            raise ValueError('reader.parameter.column contains duplicate indexes')
        if any('format' in spec and 'type' not in spec for spec in specs):
            raise ValueError('reader.parameter.column format requires type')

        # Probe only the first record before writer pre_sql. No open file crosses spawn.
        try:
            encoding = codecs.lookup(self.config['encode']).name
            if encoding == 'utf-8':
                encoding = 'utf-8-sig'
            with open(self.config['path'], encoding=encoding) as source:
                line_number, fields = next(self._fields(source), (0, []))
        except LookupError:
            raise ValueError('Invalid configuration at reader.parameter.encode') from None
        if fields and max(indexes, default=-1) >= len(fields):
            raise ValueError(f'Text column index exceeds source width at line {line_number}')
        self._encoding = encoding
        self._width = len(fields)
        self._columns = indexes or list(range(self._width)) or None

    def pre_deal(self):
        pass

    def post_deal(self):
        pass

    def output_columns(self):
        return self._columns

    def _fields(self, source):
        delimiter = self.config['fieldDelimiter']
        for line_number, line in enumerate(source, 1):
            line = line.removesuffix('\n')
            if line:
                yield line_number, line.split(delimiter)

    def _records(self, source, stop):
        converters = [(position, spec) for position, spec in enumerate(self.config.get('column', []))
                      if spec.get('type', 'string') != 'string']
        for line_number, fields in self._fields(source):
            if stop is not None and stop.is_set():
                raise ProcessingCancelled('Job cancelled')
            if len(fields) != self._width:
                raise ValueError(f'Text row width changed at line {line_number}: '
                                 f'expected {self._width}, got {len(fields)}')
            row = [fields[index] or None for index in self._columns]
            for position, spec in converters:
                try:
                    row[position] = convert_value(row[position], spec)
                except Exception:
                    raise ValueError(f'Text conversion failed at line {line_number}, '
                                     f'column index {spec["index"]}, type {spec["type"]}') from None
            yield row

    def read_parallel(self, queue):
        if self._encoding is None:
            self.validate()
        with open(self.config['path'], encoding=self._encoding) as source:
            records = self._records(source, getattr(queue, 'stop', None))
            for batch in batched(records, self.config['chunk_size']):
                queue.put(pd.DataFrame(batch, columns=self._columns, dtype=object))
        return 0, None
