"""Allow ``python -m easy_etl_pg``."""

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
