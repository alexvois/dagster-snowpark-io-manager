PYTHON ?= $(or $(wildcard .venv/bin/python),python)

.PHONY: install test demo

install:
	$(PYTHON) -m pip install -e '.[dev]'

test:
	$(PYTHON) -m pytest -q

demo:
	$(PYTHON) -m examples.local_pipeline
