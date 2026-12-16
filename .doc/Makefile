# Minimal makefile for Sphinx documentation
#
# Usage (from the .doc folder):
#   make html     generate API pages and build HTML into _build/html
#   make apidoc   only (re)generate the API pages in source/
#   make clean    remove _build and generated source/

SPHINXOPTS    ?= -W --keep-going
SPHINXBUILD   ?= python -m sphinx
SOURCEDIR     = .
BUILDDIR      = _build

.PHONY: help apidoc html clean

help:
	@$(SPHINXBUILD) -M help "$(SOURCEDIR)" "$(BUILDDIR)" $(SPHINXOPTS)

apidoc:
	python -c "import conf; conf.run_apidoc()"

html: apidoc
	$(SPHINXBUILD) -b html $(SPHINXOPTS) "$(SOURCEDIR)" "$(BUILDDIR)/html"

clean:
	python -c "import shutil; [shutil.rmtree(p, ignore_errors=True) for p in ('$(BUILDDIR)', 'source')]"
