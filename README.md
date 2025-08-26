# NYC Taxi Data Pipeline

A data pipeline that processes NYC Yellow Taxi data using AWS Glue and PySpark. The infrastructure is managed with Terraform.

## What This Does

This project takes NYC taxi trip data from Azure Open Datasets and processes it through three stages:
- **Bronze**: Raw data with basic metadata
- **Silver**: Cleaned and validated data  
- **Gold**: Monthly aggregated metrics for 2025

## Architecture

```
Azure Data → AWS Glue → S3 (Iceberg) → Analytics
```

## Setup

### Prerequisites
- AWS CLI installed and configured
- Terraform installed
- Python 3.8+

### Quick Start

1. Clone the repo:
   ```bash
   git clone <repo-url>
   cd ass-nyc
   ```

2. Set up Python environment:
   ```bash
   python -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. Deploy infrastructure:
   ```bash
   cd terraform
   terraform init
   terraform plan
   terraform apply
   ```

4. Deploy the pipeline:
   ```bash
   cd ..
   python scripts/deploy_pipeline.py
   ```

5. Run the job:
   ```bash
   aws glue start-job-run --job-name nyc-taxi-etl-job
   ```

## Project Structure

```
ass-nyc/
├── README.md
├── terraform/           # AWS infrastructure
├── etl/                # ETL code
│   ├── jobs/           # Main ETL job
│   ├── utils/          # Helper functions
│   └── tests/          # Unit tests
├── scripts/            # Deployment scripts
├── requirements.txt    # Python dependencies
└── Makefile           # Common commands
```

## Configuration

Set these environment variables:
```bash
export AWS_REGION=us-east-1
export S3_BUCKET_NAME=nyc-taxi-data-pipeline
export GLUE_JOB_NAME=nyc-taxi-etl-job
```

## What Gets Generated

The pipeline creates monthly metrics for 2025 including:
- Total trips per month
- Average trip distance and fare
- Tip amounts and payment types
- Top pickup/dropoff locations
- Vendor performance

## Monitoring

- Check job status: `aws glue get-job-runs --job-name nyc-taxi-etl-job`
- View logs: `aws logs tail /aws-glue/jobs/nyc-taxi-etl-job --follow`
- S3 Console: Look for your bucket name
- Glue Console: Check job runs

## Troubleshooting

Common issues:
1. **AWS credentials not configured**: Run `aws configure`
2. **S3 bucket already exists**: Change bucket name in variables.tf
3. **Glue job fails**: Check CloudWatch logs for errors
4. **Memory issues**: Reduce number of workers in main.tf

## Development

- Run tests: `python -m pytest etl/tests/`
- Format code: `black etl/`
- Lint code: `flake8 etl/`

## Cleanup

To remove all resources:
```bash
cd terraform
terraform destroy
```

## Notes

- The pipeline filters for 2025 data only
- Data is stored in Iceberg format for better performance
- CloudWatch alarms will notify on job failures
- S3 lifecycle policies automatically archive old data 
