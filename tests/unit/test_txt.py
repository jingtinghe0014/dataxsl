from datetime import date
from decimal import Decimal
from pathlib import Path
import pickle
from queue import Queue
from tempfile import TemporaryDirectory
from threading import Event
import unittest
from unittest.mock import patch

from jsonschema import Draft7Validator

from dataxsl.config import load_job
from dataxsl.core import DataProcessor
from dataxsl.mysql.mysql_writer import MySQLWriter
from dataxsl.register import PluginRegistry
from dataxsl.runtime import ProcessingCancelled
from dataxsl.txt.txt_reader import TXT_READER_SCHEMA, TxtReader

ROOT = Path(__file__).resolve().parents[2]


class TxtReaderTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / 'input.txt'
        self.path.write_bytes(b'0001|0012|a\r\n0002|0034|b\r\n0003|0056|c')

    def reader(self, **options):
        return TxtReader(**{'path': self.path, 'fieldDelimiter': '|', **options})

    def test_registration_selection_batching_and_spawn_serialization(self):
        Draft7Validator.check_schema(TXT_READER_SCHEMA)
        self.assertIs(PluginRegistry.get_reader('txt_reader'), TxtReader)
        reader = self.reader(chunk_size=2, column=[{'index': '2'}, {'index': 0, 'type': 'string'}])
        reader.validate()
        self.assertEqual(reader.output_columns(), [2, 0])
        reader = pickle.loads(pickle.dumps(reader))
        queue = Queue()
        self.assertEqual(reader.read_parallel(queue), (0, None))
        first, last = queue.get_nowait(), queue.get_nowait()
        self.assertEqual(first.columns.tolist(), [2, 0])
        self.assertEqual(first.values.tolist(), [['a', '0001'], ['b', '0002']])
        self.assertEqual(last.values.tolist(), [['c', '0003']])
        self.assertTrue(queue.empty())

    def test_bom_blank_lines_spaces_empty_fields_and_literal_delimiter(self):
        self.path.write_bytes('\ufeff中文||  a  ||\r\n\n||"b"||NA\n'.encode())
        queue = Queue()
        self.reader(fieldDelimiter='||').read_parallel(queue)
        self.assertEqual(queue.get_nowait().values.tolist(),
                         [['中文', '  a  ', None], [None, '"b"', 'NA']])

    def test_encoding_and_types(self):
        self.path.write_bytes('文本|20241231|1.20|true|\n'.encode('gbk'))
        reader = self.reader(encode='gbk', column=[
            {'index': 0}, {'index': 1, 'type': 'date', 'format': 'yyyyMMdd'},
            {'index': 2, 'type': 'decimal'}, {'index': 3, 'type': 'boolean'},
            {'index': 4, 'type': 'int'}])
        queue = Queue()
        reader.read_parallel(queue)
        self.assertEqual(queue.get_nowait().values.tolist(),
                         [['文本', date(2024, 12, 31), Decimal('1.20'), True, None]])

    def test_invalid_options_and_out_of_range_columns(self):
        cases = [{'chunk_size': True}, {'chunk_size': 0}, {'encode': 'unknown-codec'},
                 {'path': self.path.parent}, {'fieldDelimiter': ''}, {'fieldDelimiter': '|\n'},
                 {'column': []}, {'column': [{'index': 0}, {'index': '00'}]},
                 {'column': [{'index': -1}]}, {'column': [{'index': 3}]},
                 {'column': [{'index': 0, 'format': '%Y'}]}, {'unknown': 1}]
        for options in cases:
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.reader(**options).validate()

    def test_reports_physical_line_without_data(self):
        for row, message in [('private', 'width changed at line 3'),
                             ('2|private', 'line 3, column index 1, type int')]:
            self.path.write_text(f'1|2\n\n{row}\n', encoding='utf-8')
            reader = self.reader(column=[{'index': 1, 'type': 'int'}])
            with self.subTest(row=row), self.assertRaisesRegex(ValueError, message) as error:
                reader.read_parallel(Queue())
            self.assertNotIn('private', str(error.exception))

    def test_cancellation_and_empty_file(self):
        queue = Queue()
        queue.stop = Event()
        queue.stop.set()
        with self.assertRaises(ProcessingCancelled):
            self.reader().read_parallel(queue)
        queue.stop.clear()
        self.path.write_bytes(b'')
        reader = self.reader(column=[{'index': 2}])
        reader.read_parallel(queue)
        self.assertEqual(reader.output_columns(), [2])
        self.assertTrue(queue.empty())

    def test_mismatched_mapping_rejected_before_writer_pre_sql(self):
        writer = MySQLWriter(table='target', db_config={'host': 'localhost'},
                             column=['a', 'b', 'CJRQ'], additive_attr={'CJRQ': '20241231'},
                             pre_sql=['truncate table target'])
        with patch.object(writer, 'pre_deal') as pre_deal, self.assertLogs('dataxsl.core'):
            with self.assertRaisesRegex(ValueError, 'column count mismatch'):
                DataProcessor(self.reader(), writer).start()
        pre_deal.assert_not_called()

    def test_local_tpa_job_reader(self):
        job = ROOT / 'tests/data_json/tpa/EAST2_JRCPXXB_TPA.json'
        if not job.is_file():
            self.skipTest('Local TPA job unavailable')
        config = load_job(job, ['bizDate=20241231', 'password=offline'])
        spec = config['job']['content'][0]['reader']
        source = Path(spec['parameter']['path'])
        if not source.is_file():
            self.skipTest('Local TPA sample unavailable')
        reader = PluginRegistry.get_reader(spec['name'])(**spec['parameter'])
        queue = Queue()
        reader.validate()
        reader.read_parallel(queue)
        rows = [line.split('\x01') for line in source.read_text(encoding='utf-8').splitlines()]
        self.assertEqual(len(rows), 9)
        self.assertEqual(len({len(row) for row in rows}), 1)
        indexes = [int(item['index']) for item in spec['parameter']['column']]
        self.assertLess(max(indexes), len(rows[0]))
        self.assertEqual(reader.output_columns(), indexes)
        frames = [queue.get_nowait() for _ in range(queue.qsize())]
        self.assertEqual([row for frame in frames for row in frame.values.tolist()],
                         [[row[i] for i in indexes] for row in rows])
