import boto3
from botocore.client import Config
from botocore.exceptions import ClientError
from config import settings

def get_s3_client(endpoint_url: str | None = None):
    return boto3.client("s3",
            endpoint_url = endpoint_url or settings.s3_endpoint,
            aws_access_key_id = settings.s3_access_key,
            aws_secret_access_key = settings.s3_secret_key,
            region_name = "us-east-1",
            config = Config(signature_version = "s3v4", s3 = {"addressing_style": "path"}),
    )

def ensure_bucket(client = None) -> None:
    s3 = client or get_s3_client()
    try:
        s3.head_bucket(Bucket = settings.s3_bucket)
    except ClientError:
        s3.create_bucket(Bucket = settings.s3_bucket)

def upload_file(local_path: str, object_key: str, content_type: str = "video/mp4") -> None:
    s3 = get_s3_client()
    s3.upload_file(
        local_path,
        settings.s3_bucket,
        object_key,
        ExtraArgs = {"ContentType": content_type}
    )

def presigned_url(object_key: str, expires_in: int = 3600) -> str:
    s3 = get_s3_client(settings.s3_public_endpoint or settings.s3_endpoint)
    return s3.generate_presigned_url(
        "get_object",
        Params = {"Bucket": settings.s3_bucket, "Key": object_key},
        ExpiresIn = expires_in
    )