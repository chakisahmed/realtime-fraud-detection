import os
import shutil
from src.config import CHECKPOINT_DIR


def get_checkpoint_path(query_name):
    """
    Returns the checkpoint path for a given query name.
    """
    return os.path.join(CHECKPOINT_DIR, query_name)


def clean_checkpoints(query_name):
    """
    Removes checkpoints for a fresh start (Development only).
    """
    path = get_checkpoint_path(query_name)
    if os.path.exists(path):
        shutil.rmtree(path)
        print(f"Cleaned checkpoints at {path}")
