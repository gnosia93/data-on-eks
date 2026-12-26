"""모듈 04: RayJob 동작 확인용 스크립트.

Ray Data 로 1,000만 개 숫자를 만들어 여러 worker 에서 나눠 처리하고,
각 행이 어느 파드(worker)에서 처리됐는지 집계해 출력한다.
"""

import socket

import numpy as np
import ray
from job_runner import run


def square(batch: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
    batch["square"] = batch["id"] ** 2
    batch["host"] = np.full(len(batch["id"]), socket.gethostname())
    return batch


def main() -> None:
    ray.init()
    print("cluster resources:", ray.cluster_resources())

    ds = ray.data.range(10_000_000, override_num_blocks=64).map_batches(square).materialize()

    print(f"sum of squares = {ds.sum('square')}")
    print("rows processed per pod:")
    for row in ds.groupby("host").count().sort("host").take_all():
        print(f"  {row['host']:<50} {row['count()']:>12,}")
    print(ds.stats())


if __name__ == "__main__":
    run(main)
