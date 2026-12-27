"""Lets `python -m us311` work where the `us311` command is not on the path."""

import sys

from .cli import main

if __name__ == "__main__":
    sys.exit(main())
