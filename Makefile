PY ?= python3

.PHONY: test unit e2e demo drills exchange handler top verify monitoring clean

test: unit e2e

unit:
	$(PY) -m unittest -v tests.test_protocol_book_arbiter

e2e:
	$(PY) -m unittest -v tests.test_end_to_end

drills:
	$(PY) scripts/gameday.py line-b-outage
	$(PY) scripts/gameday.py double-line-burst
	$(PY) scripts/gameday.py slow-line-a

exchange:
	$(PY) -m feedguard exchange

handler:
	$(PY) -m feedguard handler

top:
	$(PY) -m feedguard top

verify:
	$(PY) -m feedguard verify

monitoring:
	docker compose up -d

clean:
	find . -name __pycache__ -prune -exec rm -rf {} +
