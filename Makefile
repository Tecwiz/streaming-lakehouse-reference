# Local quality checks. None of these touch any cloud account.
.PHONY: check lint test security fmt validate dbt-parse dbt-parse-fabric

check: lint test security fmt dbt-parse

lint:
	ruff check scripts tests azure/scripts
	ruff format --check scripts tests azure/scripts

test:
	pytest -q tests

security:
	checkov -d terraform -d azure/terraform --framework terraform --compact --quiet

fmt:
	terraform fmt -check -recursive terraform
	terraform fmt -check -recursive azure/terraform

validate:
	cd terraform/environments/dev && terraform init -backend=false && terraform validate
	cd terraform/environments/trial-managed && terraform init -backend=false && terraform validate
	cd azure/terraform && terraform init -backend=false && terraform validate

dbt-parse:
	cd dbt && dbt parse

# Needs dbt-fabric and an ODBC driver manager (unixodbc). Not part of `make check`.
dbt-parse-fabric:
	cd azure/dbt && dbt parse
