#!/usr/bin/env python3

import os
import sys
import boto3
import logging
from pathlib import Path
from typing import Dict, Any, Optional
from botocore.exceptions import ClientError, NoCredentialsError

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class PipelineDeployer:
    
    def __init__(self, region: str = 'us-east-1'):
        self.region = region
        self.s3_client = boto3.client('s3', region_name=region)
        self.glue_client = boto3.client('glue', region_name=region)
        
        self.s3_bucket = os.environ.get('S3_BUCKET_NAME', 'nyc-taxi-data-pipeline')
        self.scripts_bucket = f"{self.s3_bucket}-scripts"
        self.job_name = os.environ.get('GLUE_JOB_NAME', 'nyc-taxi-etl-job')
        
        logger.info(f"Initialized deployer for region: {region}")
        logger.info(f"S3 Bucket: {self.s3_bucket}")
        logger.info(f"Scripts Bucket: {self.scripts_bucket}")
        logger.info(f"Glue Job: {self.job_name}")
    
    def upload_scripts_to_s3(self) -> bool:
        try:
            logger.info("Uploading ETL scripts to S3...")
            
            scripts_to_upload = [
                'etl/jobs/nyc_taxi_etl.py',
                'etl/utils/data_quality.py',
                'etl/utils/config.py'
            ]
            
            missing_scripts = []
            for script_path in scripts_to_upload:
                if os.path.exists(script_path):
                    s3_key = f"scripts/{os.path.basename(script_path)}"
                    
                    logger.info(f"Uploading {script_path} to s3://{self.scripts_bucket}/{s3_key}")
                    
                    self.s3_client.upload_file(
                        script_path,
                        self.scripts_bucket,
                        s3_key,
                        ExtraArgs={'ContentType': 'text/plain'}
                    )
                    
                    logger.info(f"Successfully uploaded {script_path}")
                else:
                    logger.error(f"Required script file not found: {script_path}")
                    missing_scripts.append(script_path)
            
            if missing_scripts:
                logger.error(f"Deployment cannot proceed: missing scripts {missing_scripts}")
                return False
            
            return True
            
        except NoCredentialsError:
            logger.error("AWS credentials not found. Please configure AWS CLI or set environment variables.")
            return False
        except ClientError as e:
            logger.error(f"Failed to upload scripts to S3: {str(e)}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error uploading scripts: {str(e)}")
            return False
    
    def update_glue_job(self) -> bool:
        try:
            logger.info(f"Updating Glue job: {self.job_name}")
            
            response = self.glue_client.get_job(JobName=self.job_name)
            job = response['Job']
            
            script_location = f"s3://{self.scripts_bucket}/scripts/nyc_taxi_etl.py"
            
            job['Command']['ScriptLocation'] = script_location
            
            job['DefaultArguments'] = {
                '--job-language': 'python',
                '--job-bookmark-option': 'job-bookmark-enable',
                '--enable-continuous-cloudwatch-log': 'true',
                '--enable-metrics': 'true',
                '--additional-python-modules': 'pyiceberg==0.5.0',
                '--conf': 'spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions',
                '--conf': f'spark.sql.catalog.glue_catalog=org.apache.iceberg.aws.glue.GlueCatalog',
                '--conf': f'spark.sql.catalog.glue_catalog.warehouse=s3://{self.s3_bucket}/warehouse',
                '--conf': 'spark.sql.catalog.glue_catalog.catalog-impl=org.apache.iceberg.aws.glue.GlueCatalog',
                '--conf': 'spark.sql.catalog.glue_catalog.io-impl=org.apache.iceberg.aws.s3.S3FileIO',
                '--conf': f'spark.sql.catalog.glue_catalog.s3.region={self.region}',
                '--conf': f'spark.sql.catalog.glue_catalog.s3.endpoint=https://s3.{self.region}.amazonaws.com',
                '--S3_BUCKET': self.s3_bucket
            }
            
            self.glue_client.update_job(
                JobName=self.job_name,
                JobUpdate=job
            )
            
            logger.info(f"Successfully updated Glue job: {self.job_name}")
            return True
            
        except ClientError as e:
            if e.response['Error']['Code'] == 'EntityNotFoundException':
                logger.error(f"Glue job not found: {self.job_name}")
                logger.info("Please create the job first using Terraform")
            else:
                logger.error(f"Failed to update Glue job: {str(e)}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error updating Glue job: {str(e)}")
            return False
    
    def create_s3_folders(self) -> bool:
        try:
            logger.info("Creating S3 folder structure...")
            
            folders = [
                'bronze/',
                'silver/',
                'gold/',
                'warehouse/',
                'logs/',
                'temp/'
            ]
            
            for folder in folders:
                self.s3_client.put_object(
                    Bucket=self.s3_bucket,
                    Key=folder
                )
                logger.info(f"Created folder: {folder}")
            
            return True
            
        except ClientError as e:
            logger.error(f"Failed to create S3 folders: {str(e)}")
            return False
        except Exception as e:
            logger.error(f"Unexpected error creating S3 folders: {str(e)}")
            return False
    
    def validate_deployment(self) -> bool:
        try:
            logger.info("Validating deployment...")
            
            try:
                self.s3_client.head_bucket(Bucket=self.s3_bucket)
                logger.info(f"S3 data bucket exists: {self.s3_bucket}")
            except ClientError:
                logger.error(f"S3 data bucket not found: {self.s3_bucket}")
                return False
            
            try:
                self.s3_client.head_bucket(Bucket=self.scripts_bucket)
                logger.info(f"S3 scripts bucket exists: {self.scripts_bucket}")
            except ClientError:
                logger.error(f"S3 scripts bucket not found: {self.scripts_bucket}")
                return False
            
            try:
                response = self.glue_client.get_job(JobName=self.job_name)
                logger.info(f"Glue job exists: {self.job_name}")
                logger.info(f"Job status: {response['Job']['LastRun']['JobRunState'] if 'LastRun' in response['Job'] else 'Never run'}")
            except ClientError as e:
                if e.response['Error']['Code'] == 'EntityNotFoundException':
                    logger.error(f"Glue job not found: {self.job_name}")
                    return False
                else:
                    logger.error(f"Failed to check Glue job: {str(e)}")
                    return False
            
            try:
                response = self.s3_client.list_objects_v2(
                    Bucket=self.scripts_bucket,
                    Prefix='scripts/'
                )
                
                if 'Contents' in response:
                    script_count = len(response['Contents'])
                    logger.info(f"Found {script_count} scripts in S3")
                else:
                    logger.warning("No scripts found in S3")
                    return False
                    
            except ClientError as e:
                logger.error(f"Failed to check scripts in S3: {str(e)}")
                return False
            
            logger.info("Deployment validation passed")
            return True
            
        except Exception as e:
            logger.error(f"Validation failed: {str(e)}")
            return False
    
    def deploy(self) -> bool:
        try:
            logger.info("Starting pipeline deployment...")
            
            if not self.create_s3_folders():
                logger.error("Failed to create S3 folders")
                return False
            
            if not self.upload_scripts_to_s3():
                logger.error("Failed to upload scripts to S3")
                return False
            
            if not self.update_glue_job():
                logger.error("Failed to update Glue job")
                return False
            
            if not self.validate_deployment():
                logger.error("Deployment validation failed")
                return False
            
            logger.info("Pipeline deployment completed successfully!")
            return True
            
        except Exception as e:
            logger.error(f"Deployment failed: {str(e)}")
            return False


def main():
    try:
        region = os.environ.get('AWS_REGION', 'us-east-1')
        
        deployer = PipelineDeployer(region)
        
        success = deployer.deploy()
        
        if success:
            logger.info("=== DEPLOYMENT SUMMARY ===")
            logger.info(f"Region: {region}")
            logger.info(f"S3 Data Bucket: {deployer.s3_bucket}")
            logger.info(f"S3 Scripts Bucket: {deployer.scripts_bucket}")
            logger.info(f"Glue Job: {deployer.job_name}")
            logger.info("")
            logger.info("Next steps:")
            logger.info("1. Run the Glue job: aws glue start-job-run --job-name nyc-taxi-etl-job")
            logger.info("2. Monitor progress in AWS Glue console")
            logger.info("3. Check CloudWatch logs for execution details")
            sys.exit(0)
        else:
            logger.error("Deployment failed")
            sys.exit(1)
            
    except KeyboardInterrupt:
        logger.info("Deployment cancelled by user")
        sys.exit(1)
    except Exception as e:
        logger.error(f"Unexpected error during deployment: {str(e)}")
        sys.exit(1)


if __name__ == "__main__":
    main() 