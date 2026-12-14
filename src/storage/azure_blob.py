import logging
from pathlib import Path
from typing import Optional

from azure.core.exceptions import ResourceNotFoundError
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient

logger = logging.getLogger(__name__)


class AzureBlobStore:
    """Landing store backed by an Azure Blob Storage container.

    DefaultAzureCredential tries several login methods in order and uses the
    first that works: `az login` on a laptop, the OIDC token from azure/login
    in GitHub Actions. No storage key is ever stored.
    """

    def __init__(self, account: str, container: str):
        service = BlobServiceClient(
            account_url=f'https://{account}.blob.core.windows.net',
            credential=DefaultAzureCredential(),
        )
        self.container = service.get_container_client(container)

    def exists(self, key: str) -> bool:
        return self.container.get_blob_client(key).exists()

    def upload(self, local_path: Path, key: str) -> None:
        with open(local_path, 'rb') as fh:
            self.container.upload_blob(key, fh, overwrite=True, max_concurrency=4)
        logger.info(f'Uploaded {key}')

    def download(self, key: str, local_path: Path) -> Path:
        local_path = Path(local_path)
        local_path.parent.mkdir(parents=True, exist_ok=True)
        with open(local_path, 'wb') as fh:
            self.container.download_blob(key, max_concurrency=4).readinto(fh)
        return local_path

    def read_text(self, key: str) -> Optional[str]:
        try:
            return self.container.download_blob(key).readall().decode('utf-8')
        except ResourceNotFoundError:
            return None

    def write_text(self, key: str, content: str) -> None:
        self.container.upload_blob(key, content.encode('utf-8'), overwrite=True)
