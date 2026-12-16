# Configuration file for the Sphinx documentation builder.
#
# Build with:  make html   (from the .doc folder)  or  make.bat html
import re
import sys
from pathlib import Path

DOC_DIR = Path(__file__).resolve().parent
REPO_ROOT = DOC_DIR.parent
sys.path.insert(0, str(REPO_ROOT))


def _read_version():
    """Single source of truth for the version is setup.py."""
    text = (REPO_ROOT / "setup.py").read_text(encoding="utf-8")
    match = re.search(r"""version\s*=\s*['"]([^'"]+)['"]""", text)
    return match.group(1) if match else "unknown"


# -- Project information -----------------------------------------------------
project = "Census Data Collector"
author = "Joshua Larsen"
copyright = "U.S. Geological Survey"
release = _read_version()
version = release

# -- General configuration ---------------------------------------------------
extensions = [
    "sphinx.ext.autodoc",
    "sphinx.ext.napoleon",
    "sphinx.ext.viewcode",
    "sphinx.ext.intersphinx",
]

templates_path = []
# main.rst is pulled into index.rst with an include directive, so it must
# not be built as a separate page.
exclude_patterns = ["_build", "Thumbs.db", ".DS_Store", "main.rst"]

# Dependencies are mocked so the docs build does not need the full
# geospatial stack installed.
autodoc_mock_imports = [
    "geopandas",
    "shapely",
    "shapefile",
    "geojson",
    "pycrs",
    "scipy",
    "bs4",
    "ray",
    "simplejson",
]
autodoc_member_order = "bysource"
napoleon_numpy_docstring = True
napoleon_google_docstring = False

_INTERSPHINX = {
    "python": ("https://docs.python.org/3", None),
    "numpy": ("https://numpy.org/doc/stable/", None),
    "pandas": ("https://pandas.pydata.org/docs/", None),
}


def _reachable(url, timeout=5):
    import urllib.request

    try:
        urllib.request.urlopen(url, timeout=timeout).close()
        return True
    except Exception:
        return False


# Unreachable inventories (offline, or behind a proxy that intercepts SSL)
# produce warnings that fail a strict (-W) build, so only enable the
# external links when every inventory can be fetched.
if all(_reachable(f"{url.rstrip('/')}/objects.inv") for url, _ in _INTERSPHINX.values()):
    intersphinx_mapping = _INTERSPHINX
else:
    intersphinx_mapping = {}
    print("conf.py: intersphinx inventories unreachable; external links disabled.")
intersphinx_timeout = 10

# -- API page generation -----------------------------------------------------
# Excluded from the API docs (not public API).
APIDOC_EXCLUDES = [
    str(REPO_ROOT / "censusdc" / "utils" / "old_servers.py"),
    str(REPO_ROOT / "censusdc" / "utils" / "ray.py"),
]


def run_apidoc(app=None):
    """Generate .doc/source/censusdc.*.rst with sphinx-apidoc."""
    from sphinx.ext import apidoc

    apidoc.main(
        [
            "-f",
            "-T",
            "-e",
            "-M",
            "-o",
            str(DOC_DIR / "source"),
            str(REPO_ROOT / "censusdc"),
            *APIDOC_EXCLUDES,
        ]
    )


def setup(app):
    app.connect("builder-inited", run_apidoc)


# -- HTML output -------------------------------------------------------------
html_theme = "furo"
html_title = f"Census Data Collector {release}"
html_static_path = ["_static"]
