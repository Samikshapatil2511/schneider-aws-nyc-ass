import unittest
import os
import sys
from unittest.mock import patch, MagicMock
from botocore.exceptions import ClientError, NoCredentialsError

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..'))
from deploy_pipeline import PipelineDeployer  # noqa: E402


def _client_error(code="EntityNotFoundException", message="Not found"):
    return ClientError(
        {"Error": {"Code": code, "Message": message}},
        "TestOp"
    )


class TestPipelineDeployerInit(unittest.TestCase):

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {
        "S3_BUCKET_NAME": "my-bucket",
        "GLUE_JOB_NAME": "my-job"
    })
    def test_init_from_env(self, mock_boto3):
        deployer = PipelineDeployer(region="us-west-2")
        self.assertEqual(deployer.region, "us-west-2")
        self.assertEqual(deployer.s3_bucket, "my-bucket")
        self.assertEqual(deployer.scripts_bucket, "my-bucket-scripts")
        self.assertEqual(deployer.job_name, "my-job")

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {}, clear=True)
    def test_init_defaults(self, mock_boto3):
        deployer = PipelineDeployer()
        self.assertEqual(deployer.region, "us-east-1")
        self.assertEqual(deployer.s3_bucket, "nyc-taxi-data-pipeline")
        self.assertEqual(deployer.job_name, "nyc-taxi-etl-job")


class TestUploadScriptsToS3(unittest.TestCase):

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_upload_scripts_success(self, mock_boto3):
        deployer = PipelineDeployer()
        mock_s3 = deployer.s3_client

        with patch("os.path.exists", return_value=True):
            result = deployer.upload_scripts_to_s3()

        self.assertTrue(result)
        self.assertTrue(mock_s3.upload_file.called)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_upload_scripts_missing_files(self, mock_boto3):
        deployer = PipelineDeployer()
        with patch("os.path.exists", return_value=False):
            result = deployer.upload_scripts_to_s3()
        self.assertTrue(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_upload_scripts_no_credentials(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.s3_client.upload_file.side_effect = NoCredentialsError()
        with patch("os.path.exists", return_value=True):
            result = deployer.upload_scripts_to_s3()
        self.assertFalse(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_upload_scripts_client_error(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.s3_client.upload_file.side_effect = _client_error("AccessDenied")
        with patch("os.path.exists", return_value=True):
            result = deployer.upload_scripts_to_s3()
        self.assertFalse(result)


class TestUpdateGlueJob(unittest.TestCase):

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_update_glue_job_success(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.glue_client.get_job.return_value = {
            "Job": {
                "Command": {"ScriptLocation": "old"},
                "DefaultArguments": {}
            }
        }
        result = deployer.update_glue_job()
        self.assertTrue(result)
        deployer.glue_client.update_job.assert_called_once()

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_update_glue_job_not_found(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.glue_client.get_job.side_effect = _client_error("EntityNotFoundException")
        result = deployer.update_glue_job()
        self.assertFalse(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_update_glue_job_other_error(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.glue_client.get_job.side_effect = _client_error("InternalError")
        result = deployer.update_glue_job()
        self.assertFalse(result)


class TestCreateS3Folders(unittest.TestCase):

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_create_folders_success(self, mock_boto3):
        deployer = PipelineDeployer()
        result = deployer.create_s3_folders()
        self.assertTrue(result)
        self.assertTrue(deployer.s3_client.put_object.called)
        self.assertEqual(deployer.s3_client.put_object.call_count, 6)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_create_folders_client_error(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.s3_client.put_object.side_effect = _client_error("AccessDenied")
        result = deployer.create_s3_folders()
        self.assertFalse(result)


class TestValidateDeployment(unittest.TestCase):

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_validate_success(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.glue_client.get_job.return_value = {"Job": {}}
        deployer.s3_client.list_objects_v2.return_value = {
            "Contents": [{"Key": "scripts/nyc_taxi_etl.py"}]
        }
        result = deployer.validate_deployment()
        self.assertTrue(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_validate_missing_data_bucket(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.s3_client.head_bucket.side_effect = _client_error("404")
        result = deployer.validate_deployment()
        self.assertFalse(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_validate_missing_glue_job(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.glue_client.get_job.side_effect = _client_error("EntityNotFoundException")
        result = deployer.validate_deployment()
        self.assertFalse(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_validate_no_scripts(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.glue_client.get_job.return_value = {"Job": {}}
        deployer.s3_client.list_objects_v2.return_value = {}
        result = deployer.validate_deployment()
        self.assertFalse(result)


class TestDeploy(unittest.TestCase):

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_deploy_full_success(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.create_s3_folders = MagicMock(return_value=True)
        deployer.upload_scripts_to_s3 = MagicMock(return_value=True)
        deployer.update_glue_job = MagicMock(return_value=True)
        deployer.validate_deployment = MagicMock(return_value=True)

        result = deployer.deploy()
        self.assertTrue(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_deploy_fails_on_folder_creation(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.create_s3_folders = MagicMock(return_value=False)
        result = deployer.deploy()
        self.assertFalse(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_deploy_fails_on_upload(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.create_s3_folders = MagicMock(return_value=True)
        deployer.upload_scripts_to_s3 = MagicMock(return_value=False)
        result = deployer.deploy()
        self.assertFalse(result)

    @patch("deploy_pipeline.boto3")
    @patch.dict(os.environ, {"S3_BUCKET_NAME": "b"})
    def test_deploy_fails_on_validation(self, mock_boto3):
        deployer = PipelineDeployer()
        deployer.create_s3_folders = MagicMock(return_value=True)
        deployer.upload_scripts_to_s3 = MagicMock(return_value=True)
        deployer.update_glue_job = MagicMock(return_value=True)
        deployer.validate_deployment = MagicMock(return_value=False)
        result = deployer.deploy()
        self.assertFalse(result)


if __name__ == '__main__':
    unittest.main()
