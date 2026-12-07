"""Explicit UTF-8 for project entry points and their child Python processes.
Does not change input parsing rules or replace invalid input characters.
"""
from __future__ import annotations
import os
import sys
sys.dont_write_bytecode = True


def configure_utf8():
    os.environ.update(PYTHONUTF8='1', PYTHONIOENCODING='utf-8', PYTHONDONTWRITEBYTECODE='1')
    for stream in (sys.stdout, sys.stderr):
        reconfigure = getattr(stream, 'reconfigure', None)
        if reconfigure is not None:
            reconfigure(encoding='utf-8', errors='strict')
