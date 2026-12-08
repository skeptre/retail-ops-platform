import os

from src.storage.base import LandingStore
from src.storage.local import LocalStore


def get_store() -> LandingStore:
    """Pick the landing store from LANDING_MODE (local or azure)."""
    mode = os.getenv('LANDING_MODE', 'local').lower()
    if mode == 'local':
        return LocalStore(os.getenv('LANDING_DIR', 'data/landing'))
    if mode == 'azure':
        from src.storage.azure_blob import AzureBlobStore

        account = os.getenv('AZURE_STORAGE_ACCOUNT')
        if not account:
            raise ValueError('LANDING_MODE=azure needs AZURE_STORAGE_ACCOUNT')
        return AzureBlobStore(account, os.getenv('AZURE_STORAGE_CONTAINER', 'datalake'))
    raise ValueError(f'Unknown LANDING_MODE "{mode}" (use local or azure)')
