"""Make `src/` importable from both Databricks notebooks and local scripts."""
import os
import sys

try:
    _here = os.path.dirname(os.path.abspath(__file__))
except NameError:
    _here = os.getcwd()

_src = os.path.abspath(os.path.join(_here, ".."))
if _src not in sys.path:
    sys.path.insert(0, _src)
