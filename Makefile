PY ?= python3

.PHONY: test unit e2e drills exchange handler gateway oms top verify verify-orders capture dashboard monitoring clean

test: unit e2e

unit:
	$(PY) -m unittest -v tests.test_protocol_book_arbiter tests.test_fix_session

e2e:
	$(PY) -m unittest -v tests.test_end_to_end tests.test_orders_end_to_end

drills:
	$(PY) scripts/gameday.py line-b-outage
	$(PY) scripts/gameday.py double-line-burst
	$(PY) scripts/gameday.py slow-line-a
	$(PY) scripts/gameday.py hung-gateway
	$(PY) scripts/gameday.py session-drop-resend
	$(PY) scripts/gameday.py feed-kill-switch

exchange:
	$(PY) -m feedguard exchange

handler:
	$(PY) -m feedguard handler

gateway:
	$(PY) -m feedguard gateway

oms:
	$(PY) -m feedguard oms

top:
	$(PY) -m feedguard top

verify-orders:
	$(PY) -m feedguard verify-orders

capture:
	$(PY) scripts/capture.py

dashboard:
	$(PY) scripts/make_dashboard.py

verify:
	$(PY) -m feedguard verify

monitoring:
	docker compose up -d

clean:
	find . -name __pycache__ -prune -exec rm -rf {} +
