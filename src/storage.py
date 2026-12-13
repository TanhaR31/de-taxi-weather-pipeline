"""Saves downloaded files into the raw layer: a local folder, or Azure when configured."""
import os
import shutil
from pathlib import Path

import config


def save_raw(local_file, relative_name):
    """Store local_file in the raw layer as raw/<relative_name>. Same name -> overwritten, never duplicated."""
    if config.USE_AZURE:
        from azure.storage.blob import BlobServiceClient

        service = BlobServiceClient(
            account_url=f"https://{config.AZURE_ACCOUNT}.blob.core.windows.net",
            credential=config.AZURE_KEY,
        )
        blob = service.get_blob_client(config.AZURE_CONTAINER, f"raw/{relative_name}")
        with open(local_file, "rb") as f:
            blob.upload_blob(f, overwrite=True)
        return f"{config.RAW_DIR}/{relative_name}"

    target = Path(config.LOCAL_DATA_DIR) / "raw" / relative_name
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.with_name(target.name + ".tmp")
    shutil.copyfile(local_file, tmp)
    os.replace(tmp, target)  # a half-copied file is never visible under the final name
    return str(target)