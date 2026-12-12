"""Use the same temporary workload role for Flink and its S3 assertions."""

import json
import os
import re
import subprocess


ROLE_ARN = re.compile(r"arn:aws(?:-[a-z]+)*:iam::([0-9]{12}):role/[!-~]+")


class AwsState:
    def __init__(self, bucket, region, role_arn, credentials_file):
        self.bucket = bucket
        self.region = region
        self.credentials_file = credentials_file
        self.owner = ROLE_ARN.fullmatch(role_arn).group(1)
        cli_options = {
            "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true",
            "AWS_EC2_METADATA_DISABLED": "true",
            "AWS_CLI_AUTO_PROMPT": "off",
        }
        credentials = self.aws(
            "sts", "assume-role", "--role-arn", role_arn,
            "--role-session-name", "pulsestream-recovery",
            "--duration-seconds", "3600", "--query", "Credentials", "--output", "json",
            env={**os.environ, **cli_options},
        )
        session = json.loads(credentials)
        credentials_file.write_text(
            "[default]\n"
            f"aws_access_key_id = {session['AccessKeyId']}\n"
            f"aws_secret_access_key = {session['SecretAccessKey']}\n"
            f"aws_session_token = {session['SessionToken']}\n",
            encoding="utf-8",
        )
        # Only this file is mounted, read-only. The host directory is private
        # and the Flink user inside the container must be able to read it.
        credentials_file.chmod(0o444)
        self.session_env = {
            **{key: value for key, value in os.environ.items() if not key.startswith("AWS_")},
            **cli_options,
            "AWS_CONFIG_FILE": os.devnull,
            "AWS_SHARED_CREDENTIALS_FILE": str(credentials_file),
            "AWS_PROFILE": "default",
        }
        self.s3("head-bucket")

    def aws(self, *args, env):
        return subprocess.run(
            ["aws", "--region", self.region, "--no-cli-pager", *args],
            env=env, check=True, text=True, stdout=subprocess.PIPE, timeout=60,
        ).stdout

    def s3(self, operation, *args):
        return self.aws(
            "s3api", operation, "--bucket", self.bucket, "--expected-bucket-owner", self.owner,
            *args, env=self.session_env,
        )
