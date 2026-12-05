.PHONY: run test compile clean demo-archive demo-transient

PYTHON ?= python3
PORT ?= 8000
DB ?= observatory.db

run:
	OBSERVATORY_DB=$(DB) $(PYTHON) server.py --host 0.0.0.0 --port $(PORT)

module-run:
	$(PYTHON) -m observatory --port $(PORT)

test:
	$(PYTHON) tests/selftest.py
	$(PYTHON) tests/objective_check.py
	$(PYTHON) tests/archive_selftest.py
	$(PYTHON) tests/transient_selftest.py

demo-archive:
	./examples/archive_demo.sh

demo-transient:
	./examples/transient_demo.sh

compile:
	$(PYTHON) -m py_compile server.py main.py app.py observatory/*.py \
		tests/selftest.py tests/objective_check.py tests/archive_selftest.py \
		tests/transient_selftest.py examples/site_sim.py

clean:
	rm -f observatory.db observatory.db-wal observatory.db-shm
	find . -type d -name __pycache__ -prune -exec rm -rf {} +
