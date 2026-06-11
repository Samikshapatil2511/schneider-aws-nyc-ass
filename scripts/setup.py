#!/usr/bin/env python3

import os
import sys
import shlex
import subprocess
from pathlib import Path

def run_command(command, description):
    print(f"\n{description}...")
    try:
        args = shlex.split(command) if isinstance(command, str) else command
        result = subprocess.run(args, check=True, capture_output=True, text=True)
        print(f"✓ {description} completed successfully")
        return True
    except subprocess.CalledProcessError as e:
        print(f"✗ {description} failed: {e}")
        print(f"Error output: {e.stderr}")
        return False

def check_prerequisites():
    print("Checking prerequisites...")
    
    required_tools = {
        'python': 'python --version',
        'pip': 'pip --version',
        'aws': 'aws --version',
        'terraform': 'terraform --version'
    }
    
    missing_tools = []
    
    for tool, command in required_tools.items():
        try:
            subprocess.run(shlex.split(command), check=True, capture_output=True)
            print(f"✓ {tool} is installed")
        except (subprocess.CalledProcessError, FileNotFoundError):
            print(f"✗ {tool} is not installed")
            missing_tools.append(tool)
    
    if missing_tools:
        print(f"\nMissing tools: {', '.join(missing_tools)}")
        print("Please install the missing tools before continuing.")
        return False
    
    return True

def setup_environment():
    print("\nSetting up environment...")
    
    env_vars = {
        'AWS_REGION': 'us-east-1',
        'S3_BUCKET_NAME': 'nyc-taxi-data-pipeline',
        'GLUE_JOB_NAME': 'nyc-taxi-etl-job',
        'ENVIRONMENT': 'dev'
    }
    
    env_file = Path('.env')
    if not env_file.exists():
        print("Creating .env file...")
        with open(env_file, 'w') as f:
            for key, value in env_vars.items():
                f.write(f"{key}={value}\n")
        print("✓ .env file created")
    else:
        print("✓ .env file already exists")

def setup_python_environment():
    print("\nSetting up Python environment...")
    
    if not Path('venv').exists():
        if not run_command('python -m venv venv', 'Creating virtual environment'):
            return False
    
    print("\nActivating virtual environment...")
    if os.name == 'nt':  # Windows
        activate_script = 'venv\\Scripts\\activate'
    else:  # Unix/Linux/macOS
        activate_script = 'source venv/bin/activate'
    
    print(f"Please run: {activate_script}")
    print("Then run: pip install -r requirements.txt")
    
    return True

def main():
    print("NYC Taxi Data Pipeline - Setup Script")
    print("=" * 50)
    
    if not check_prerequisites():
        sys.exit(1)
    
    setup_environment()
    
    if not setup_python_environment():
        sys.exit(1)
    
    print("\n" + "=" * 50)
    print("Setup completed!")
    print("\nNext steps:")
    print("1. Activate virtual environment:")
    print("   - Windows: venv\\Scripts\\activate")
    print("   - Unix/Linux/macOS: source venv/bin/activate")
    print("2. Install dependencies: pip install -r requirements.txt")
    print("3. Configure AWS credentials: aws configure")
    print("4. Deploy infrastructure: make terraform-init && make terraform-apply")
    print("5. Deploy pipeline: make deploy")
    print("6. Run pipeline: make run-pipeline")

if __name__ == "__main__":
    main() 