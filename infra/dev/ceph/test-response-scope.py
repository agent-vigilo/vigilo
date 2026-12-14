"""Check two restricted principals on the local development gateway.

Run inside the Ceph container. The test owns a fresh bucket, its policy,
two generated users and two keys. Never change the configured bucket.
"""

from contextlib import ExitStack, closing
import json
import os
import subprocess
import unittest
import uuid

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from bucket import client


def user_command(action, uid, *args):
    return subprocess.check_output(
        ["radosgw-admin", "user", action, "--uid", uid, *args],
        env={**os.environ, "CEPH_CONF": "/var/lib/ceph/dev/ceph.conf"},
        timeout=25,
    )


def principal(stack):
    uid = "scope" + uuid.uuid4().hex
    record = user_command("create", uid, "--display-name", uid)
    stack.callback(user_command, "rm", uid)
    key = json.loads(record)["keys"][0]
    s3 = boto3.client(
        "s3",
        region_name="us-east-1",
        endpoint_url="http://127.0.0.1:3900",
        aws_access_key_id=key["access_key"],
        aws_secret_access_key=key["secret_key"],
        config=Config(
            signature_version="s3v4",
            connect_timeout=3,
            read_timeout=4,
            retries={"total_max_attempts": 1},
        ),
    )
    return uid, stack.enter_context(closing(s3))


class ResponseScope(unittest.TestCase):
    def test_identical_responses_are_isolated(self):
        with ExitStack() as stack:
            owner = stack.enter_context(closing(client()))
            bucket = "evidence-" + uuid.uuid4().hex
            owner.create_bucket(Bucket=bucket)
            stack.callback(owner.delete_bucket, Bucket=bucket)
            rules = []
            clients = []
            keys = []
            for _ in range(2):
                uid, s3 = principal(stack)
                clients.append(s3)
                prefix = f"tenants/{uuid.uuid4()}/runs/{uuid.uuid4()}/shards/0/responses/"
                keys.append(prefix + "binding/attempt/digest")
                rules.append({
                    "Effect": "Allow",
                    "Principal": {"AWS": "arn:aws:iam:::user/" + uid},
                    "Action": ["s3:GetObject", "s3:PutObject"],
                    "Resource": f"arn:aws:s3:::{bucket}/{prefix}*",
                })
            owner.put_bucket_policy(
                Bucket=bucket, Policy=json.dumps({"Version": "2012-10-17", "Statement": rules})
            )
            stack.callback(owner.delete_bucket_policy, Bucket=bucket)
            for s3, key in zip(clients, keys):
                stack.callback(owner.delete_object, Bucket=bucket, Key=key)
                s3.put_object(Bucket=bucket, Key=key, Body=b"one-two", IfNoneMatch="*")
                with closing(s3.get_object(Bucket=bucket, Key=key, Range="bytes=4-6")["Body"]) as body:
                    self.assertEqual(body.read(4), b"two")
            for s3, key, other in zip(clients, keys, reversed(keys)):
                for method, args in [
                    (s3.get_object, {"Key": other}),
                    (s3.get_object, {"Key": other, "Range": "bytes=4-6"}),
                    (s3.put_object, {"Key": other, "Body": b"wrong", "IfNoneMatch": "*"}),
                    (s3.delete_object, {"Key": key}),
                ]:
                    with self.assertRaises(ClientError) as caught:
                        method(Bucket=bucket, **args)
                    self.assertEqual(caught.exception.response["ResponseMetadata"]["HTTPStatusCode"], 403)
                with closing(s3.get_object(Bucket=bucket, Key=key)["Body"]) as body:
                    self.assertEqual(body.read(8), b"one-two")


if __name__ == "__main__":
    unittest.main(verbosity=2)
