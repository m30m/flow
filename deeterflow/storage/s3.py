import asyncio

import boto3
import structlog

log = structlog.get_logger(__name__)


class S3Writer:
    """Thin async wrapper around boto3 for Parquet uploads.

    boto3 is synchronous; all calls run in a thread pool via
    asyncio.to_thread so they don't block the event loop.
    """

    def __init__(
        self,
        bucket: str,
        endpoint_url: str,
        access_key: str,
        secret_key: str,
        region: str,
    ) -> None:
        self._bucket = bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            region_name=region,
        )

    async def ensure_bucket(self) -> None:
        def _create() -> None:
            try:
                self._client.create_bucket(Bucket=self._bucket)
                log.info("s3_bucket_created", bucket=self._bucket)
            except self._client.exceptions.BucketAlreadyOwnedByYou:
                pass
            except Exception as e:
                if "BucketAlreadyExists" not in str(e):
                    raise

        await asyncio.to_thread(_create)

    async def put(self, key: str, data: bytes) -> None:
        await asyncio.to_thread(
            self._client.put_object,
            Bucket=self._bucket,
            Key=key,
            Body=data,
        )
        log.info("s3_put", key=key, bytes=len(data))
