"""SigV4 against AWS's published example ("Signature Version 4 signing process": IAM ListUsers, 2015-08-30)."""

from __future__ import annotations

from pulse.offline.s3sign import EMPTY_SHA256, signature


def test_matches_the_aws_documentation_example() -> None:
    signed, sig = signature(
        method="GET",
        path="/",
        query="Action=ListUsers&Version=2010-05-08",
        headers={"content-type": "application/x-www-form-urlencoded; charset=utf-8", "host": "iam.amazonaws.com",
                 "x-amz-date": "20150830T123600Z"},
        payload_sha256=EMPTY_SHA256,
        region="us-east-1",
        service="iam",
        secret_key="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
        amz_date="20150830T123600Z",
    )  # fmt: skip
    assert signed == "content-type;host;x-amz-date"
    assert sig == "5d672d79c15b13162d9279b0855cfba6789a8edb4c82c400e06b5924a6f2b5d7"
