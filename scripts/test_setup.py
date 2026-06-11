#!/usr/bin/env python3

import os
import sys
import importlib
from pathlib import Path

def test_imports():
    print("Testing imports...")
    
    try:
        import boto3
        print("✓ boto3 imported successfully")
    except ImportError as e:
        print(f"✗ boto3 import failed: {e}")
        return False
    
    try:
        import pyspark
        print("✓ pyspark imported successfully")
    except ImportError as e:
        print(f"✗ pyspark import failed: {e}")
        return False
    
    try:
        import pandas
        print("✓ pandas imported successfully")
    except ImportError as e:
        print(f"✗ pandas import failed: {e}")
        return False
    
    return True

def test_project_structure():
    print("\nTesting project structure...")
    
    required_files = [
        'README.md',
        'requirements.txt',
        'Makefile',
        '.gitignore',
        'etl/__init__.py',
        'etl/jobs/__init__.py',
        'etl/jobs/nyc_taxi_etl.py',
        'etl/utils/__init__.py',
        'etl/utils/config.py',
        'etl/utils/data_quality.py',
        'etl/tests/__init__.py',
        'etl/tests/unit/__init__.py',
        'etl/tests/unit/test_data_quality.py',
        'terraform/main.tf',
        'terraform/variables.tf',
        'terraform/outputs.tf',
        'scripts/setup.py',
        'scripts/deploy_pipeline.py',
        '.vscode/settings.json',
        '.vscode/extensions.json'
    ]
    
    missing_files = []
    
    for file_path in required_files:
        if os.path.exists(file_path):
            print(f"✓ {file_path}")
        else:
            print(f"✗ {file_path} - MISSING")
            missing_files.append(file_path)
    
    if missing_files:
        print(f"\nMissing files: {missing_files}")
        return False
    
    return True

def test_python_modules():
    print("\nTesting Python modules...")
    
    sys.path.insert(0, os.path.abspath('.'))
    
    try:
        from etl.utils import config
        print("✓ etl.utils.config imported successfully")
    except ImportError as e:
        print(f"✗ etl.utils.config import failed: {e}")
        return False
    
    try:
        from etl.utils import data_quality
        print("✓ etl.utils.data_quality imported successfully")
    except ImportError as e:
        print(f"✗ etl.utils.data_quality import failed: {e}")
        return False
    
    try:
        from etl.tests.unit import test_data_quality
        print("✓ etl.tests.unit.test_data_quality imported successfully")
    except ImportError as e:
        print(f"✗ etl.tests.unit.test_data_quality import failed: {e}")
        return False
    
    return True

def test_terraform_config():
    print("\nTesting Terraform configuration...")
    
    try:
        with open('terraform/main.tf', 'r') as f:
            content = f.read()
            if 'aws_glue_job' in content:
                print("✓ Glue job resource found in main.tf")
            else:
                print("✗ Glue job resource not found in main.tf")
                return False
    except Exception as e:
        print(f"✗ Error reading terraform/main.tf: {e}")
        return False
    
    try:
        with open('terraform/variables.tf', 'r') as f:
            content = f.read()
            if 'variable "aws_region"' in content:
                print("✓ AWS region variable found in variables.tf")
            else:
                print("✗ AWS region variable not found in variables.tf")
                return False
    except Exception as e:
        print(f"✗ Error reading terraform/variables.tf: {e}")
        return False
    
    return True

def main():
    print("NYC Taxi Data Pipeline - Project Structure Test")
    print("=" * 50)
    
    all_tests_passed = True
    
    if not test_project_structure():
        all_tests_passed = False
    
    if not test_terraform_config():
        all_tests_passed = False
    
    if not test_imports():
        all_tests_passed = False
    
    if not test_python_modules():
        all_tests_passed = False
    
    print("\n" + "=" * 50)
    if all_tests_passed:
        print("✓ All tests passed! Project structure is correct.")
        print("\nNext steps:")
        print("1. Run: python scripts/setup.py")
        print("2. Follow the setup instructions")
        print("3. Deploy with: make terraform-init && make terraform-apply")
    else:
        print("✗ Some tests failed. Please fix the issues above.")
        sys.exit(1)

if __name__ == "__main__":
    main() 