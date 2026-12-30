"""DataXSL synchronous plugins. Importing the package does not open log files."""
from .logging_config import LoggingManager

__version__ = '1.1.3'
get_logger = LoggingManager.get_logger

# Import only implemented plugins; unsupported names fail registry lookup.
from .excel import excel_reader
from .mysql import mysql_writer
from .postgresql import postgresql_writer
from .oracle import oracle_writer
from .restapi import restapi_reader
from .mdb import mdb_reader
from .txt import txt_reader
from .starrocks import starrocks_writer

__all__ = ['__version__', 'LoggingManager', 'get_logger', 'excel_reader', 'mysql_writer', 'postgresql_writer', 'oracle_writer', 'restapi_reader', 'mdb_reader', 'txt_reader', 'starrocks_writer']
