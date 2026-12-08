.PHONY: test demo filing bench fuzz serve clean

PYTHON ?= python3
export PYTHONPATH := src

test:
	$(PYTHON) -m unittest discover -s tests -p "test_*.py" -v

demo:
	$(PYTHON) -m arbitration_exhibit_nlp.cli demo

filing:
	$(PYTHON) -m arbitration_exhibit_nlp.cli filing

bench:
	$(PYTHON) -m arbitration_exhibit_nlp.cli bench --items 600

fuzz:
	$(PYTHON) -m arbitration_exhibit_nlp.cli fuzz --seed 42 --iterations 40

serve:
	$(PYTHON) -m arbitration_exhibit_nlp.cli serve --host 0.0.0.0 --port 8000

clean:
	find . -type d -name "__pycache__" -prune -exec rm -rf {} +
	find . -type f -name "*.pyc" -delete
