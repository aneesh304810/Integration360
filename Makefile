.PHONY: install test serve observe pull sources image
install:
	python -m venv .venv && .venv/bin/pip install -e ".[test]"
test:
	.venv/bin/pytest -q
serve:
	.venv/bin/integration360 serve --port 8080
observe:
	.venv/bin/integration360 observe
pull:
	.venv/bin/integration360 pull --since-minutes 30
sources:
	.venv/bin/integration360 sources
image:
	docker build -f deploy/Dockerfile -t integration360:dev .
