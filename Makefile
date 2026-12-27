# Local quality checks. None of these touch any cloud account.
.PHONY: check lint test security fmt validate dbt-parse

check: lint test security fmt dbt-parse

lint:
	ruff check scripts tests
	ruff format --check scripts tests

test:
	pytest -q tests

security:
	checkov -d terraform --framework terraform --compact --quiet

fmt:
	terraform fmt -check -recursive terraform

validate:
	cd terraform/environments/dev && terraform init -backend=false && terraform validate
	cd terraform/environments/trial-managed && terraform init -backend=false && terraform validate

dbt-parse:
	cd dbt && dbt parse
