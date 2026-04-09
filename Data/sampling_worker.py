"""
Worker function for parallel CSV sampling.

Separated into a .py module because Windows multiprocessing (spawn)
requires top-level functions to be importable / picklable.
Uses vectorized pandas operations instead of iterrows() for speed.
"""

import pandas as pd
import numpy as np
from pathlib import Path


def process_file_group(args):
    """
    Read a group of CSV files, separate attack/benign data,
    and return sampled DataFrames using vectorized operations.

    Parameters (passed as a single tuple for ProcessPoolExecutor):
        file_list       : list[str]  – paths to CSV files this worker handles
        chunk_size      : int        – rows per chunk when reading CSV
        label_column    : str        – name of the label column
        benign_labels   : list[str]  – labels considered benign (case-insensitive)
        target_attack   : int        – max attack samples to keep
        target_benign   : int        – max benign samples to keep
        seed            : int        – random seed for reproducibility
    """
    (file_list, chunk_size, label_column, benign_labels,
     target_attack, target_benign, seed) = args

    rng = np.random.RandomState(seed)
    benign_lower = set(l.lower() for l in benign_labels)

    attack_parts = []
    benign_parts = []
    attack_count = 0
    benign_count = 0
    rows_processed = 0
    priority_seen = 0
    non_priority_seen = 0
    errors = []

    for file_path in file_list:
        try:
            for chunk in pd.read_csv(
                file_path, chunksize=chunk_size, low_memory=False
            ):
                rows_processed += len(chunk)
                is_benign = (
                    chunk[label_column]
                    .astype(str)
                    .str.lower()
                    .isin(benign_lower)
                )

                attack = chunk.loc[~is_benign]
                benign = chunk.loc[is_benign]
                priority_seen += len(attack)
                non_priority_seen += len(benign)

                if len(attack) > 0:
                    attack_parts.append(attack)
                    attack_count += len(attack)
                if len(benign) > 0:
                    benign_parts.append(benign)
                    benign_count += len(benign)

                # Periodic trim to control memory
                if attack_count > target_attack * 3 and len(attack_parts) > 1:
                    combined = pd.concat(attack_parts, ignore_index=True)
                    attack_parts = [
                        combined.sample(n=target_attack, random_state=rng)
                    ]
                    attack_count = target_attack

                if benign_count > target_benign * 3 and len(benign_parts) > 1:
                    combined = pd.concat(benign_parts, ignore_index=True)
                    benign_parts = [
                        combined.sample(n=target_benign, random_state=rng)
                    ]
                    benign_count = target_benign

        except Exception as e:
            errors.append(f"{Path(file_path).name}: {str(e)[:80]}")

    # Final combine and sample
    attack_df = (
        pd.concat(attack_parts, ignore_index=True)
        if attack_parts else pd.DataFrame()
    )
    benign_df = (
        pd.concat(benign_parts, ignore_index=True)
        if benign_parts else pd.DataFrame()
    )
    # Final trim to target sizes
    if len(attack_df) > target_attack:
        attack_df = attack_df.sample(n=target_attack, random_state=rng)
    if len(benign_df) > target_benign:
        benign_df = benign_df.sample(n=target_benign, random_state=rng)

    # Return results and stats for this worker
    return {
        'attack_df': attack_df,
        'benign_df': benign_df,
        'priority_seen': priority_seen,
        'non_priority_seen': non_priority_seen,
        'rows_processed': rows_processed,
        'files_count': len(file_list),
        'errors': errors,
    }
