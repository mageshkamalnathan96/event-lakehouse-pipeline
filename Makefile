# Quick commands (Linux, macOS, WSL2, Codespaces)
install:  ## create a virtual environment and install dependencies
	python -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt
test:     ## run all tests on a small generated dataset (~1 minute)
	python -m pytest -q
demo:     ## quick end-to-end run on 200k events
	python -m lakehouse.run --rows 200000 --days 7
full:     ## full run on 5 million events (~4-5 minutes on 2 cores)
	python -m lakehouse.run --rows 5000000 --days 30
lint-infra: ## validate the AWS CloudFormation template
	cfn-lint infra/cloudformation.yml
