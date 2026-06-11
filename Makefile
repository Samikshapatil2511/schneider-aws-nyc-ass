# NYC Taxi Data Pipeline - Makefile

.PHONY: help install test lint format clean deploy terraform-init terraform-plan terraform-apply terraform-destroy run-pipeline

help:
	@echo "NYC Taxi Data Pipeline - Available Commands:"
	@echo ""
	@echo "Development:"
	@echo "  install         Install Python dependencies"
	@echo "  test            Run unit tests"
	@echo "  lint            Run linting checks"
	@echo "  format          Format code with black and isort"
	@echo "  clean           Clean up temporary files"
	@echo ""
	@echo "Infrastructure:"
	@echo "  terraform-init    Initialize Terraform"
	@echo "  terraform-plan    Plan Terraform changes"
	@echo "  terraform-apply   Apply Terraform changes"
	@echo "  terraform-destroy Destroy Terraform resources"
	@echo ""
	@echo "Deployment:"
	@echo "  deploy          Deploy ETL pipeline to AWS"
	@echo "  run-pipeline    Run the ETL pipeline"

install:
	@echo "Installing Python dependencies..."
	pip install -r requirements.txt

test:
	@echo "Running unit tests..."
	python -m pytest etl/tests/ -v

test-setup:
	@echo "Testing project setup..."
	python scripts/test_setup.py

lint:
	@echo "Running linting checks..."
	flake8 etl/ --max-line-length=88 --extend-ignore=E203,W503

format:
	@echo "Formatting code..."
	black etl/ --line-length=88
	isort etl/ --profile=black --line-length=88

clean:
	@echo "Cleaning up temporary files..."
	find . -type f -name "*.pyc" -delete
	find . -type d -name "__pycache__" -delete
	find . -type d -name ".pytest_cache" -exec rm -rf {} +
	find . -type d -name ".mypy_cache" -exec rm -rf {} +
	find . -type d -name "htmlcov" -exec rm -rf {} +
	find . -type f -name ".coverage" -delete
	find . -type d -name ".terraform" -exec rm -rf {} +
	find . -type f -name "*.tfstate*" -delete

terraform-init:
	@echo "Initializing Terraform..."
	cd terraform && terraform init

terraform-plan:
	@echo "Planning Terraform changes..."
	cd terraform && terraform plan

terraform-apply:
	@echo "Applying Terraform changes..."
	cd terraform && terraform apply -auto-approve

terraform-destroy:
	@echo "Destroying Terraform resources..."
	cd terraform && terraform destroy -auto-approve

deploy:
	@echo "Deploying ETL pipeline..."
	python scripts/deploy_pipeline.py

run-pipeline:
	@echo "Running ETL pipeline..."
	aws glue start-job-run --job-name nyc-taxi-etl-job

setup-dev:
	@echo "Setting up development environment..."
	python -m venv venv
	@echo "Please activate the virtual environment:"
	@echo "  source venv/bin/activate  # On Unix/macOS"
	@echo "  venv\\Scripts\\activate     # On Windows"
	@echo "Then run: make install"

check-aws:
	@echo "Checking AWS configuration..."
	aws sts get-caller-identity

logs:
	@echo "Fetching CloudWatch logs..."
	aws logs tail /aws-glue/jobs/nyc-taxi-etl-job --follow

status:
	@echo "Checking pipeline status..."
	aws glue get-job-runs --job-name nyc-taxi-etl-job --max-items 5

setup-full:
	@echo "Setting up complete pipeline..."
	make setup-dev
	make install
	make terraform-init
	make terraform-plan
	@echo "Review the plan above and run 'make terraform-apply' to deploy infrastructure"
	@echo "Then run 'make deploy' to deploy the ETL pipeline" 