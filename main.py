"""Repository entry point; the installed wheel provides the same CLI."""
from pathlib import Path
import sys

# Prefer this checkout when running the repository entry point.
sys.path.insert(0, str(Path(__file__).resolve().parent / 'src'))

from dataxsl.cli import DATA_XSL_VERSION, main, print_copyright


if __name__ == '__main__':
    sys.exit(main())
