"""Lab C: GPU 로 텍스트 임베딩 생성 + 시맨틱 검색 맛보기.

  1. Spark 가 만든 curated/imdb_chunks 를 읽는다
  2. GPU worker 마다 임베딩 모델(actor)을 하나씩 올려 청크를 벡터화   -> embeddings/imdb/<run_id>/
     (num_gpus=1 actor 가 GPU 개수만큼 뜨고, 배치를 나눠 처리한다)
  3. 몇 개의 질의를 같은 모델로 임베딩한 뒤 코사인 유사도 Top-K 를 분산 계산해 출력

RAG 파이프라인의 "문서 → 청크 → 임베딩" 오프라인 단계에 해당한다.
"""

import argparse
import sys
import os
import json
import time

import boto3
import numpy as np
import ray

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
from job_runner import run  # noqa: E402

# bge 계열은 "질의" 쪽에만 아래 instruction 을 붙이도록 권장한다.
QUERY_INSTRUCTION = "Represent this sentence for searching relevant passages: "

DEFAULT_QUERIES = [
    "a heartwarming story that made me cry",
    "terrible acting and a boring plot, waste of money",
    "stunning visual effects and an epic space battle",
    "a scary horror movie with a twist ending",
]


class Embedder:
    def __init__(self, model_name: str, encode_batch_size: int):
        import torch
        from sentence_transformers import SentenceTransformer

        self.device = "cuda" if torch.cuda.is_available() else "cpu"
        self.model = SentenceTransformer(model_name, device=self.device)
        if self.device == "cuda":
            self.model.half()  # fp16 으로 처리량 ↑
        self.encode_batch_size = encode_batch_size
        print(f"Embedder ready on {self.device}: {torch.cuda.get_device_name(0) if self.device == 'cuda' else ''}")

    def __call__(self, batch: dict[str, np.ndarray]) -> dict[str, np.ndarray]:
        vectors = self.model.encode(
            batch["text"].tolist(),
            batch_size=self.encode_batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        batch["embedding"] = vectors.astype(np.float32)
        return batch


@ray.remote(num_gpus=1)
def embed_queries(model_name: str, queries: list[str]) -> np.ndarray:
    import torch
    from sentence_transformers import SentenceTransformer

    model = SentenceTransformer(model_name, device="cuda" if torch.cuda.is_available() else "cpu")
    return model.encode([QUERY_INSTRUCTION + q for q in queries], normalize_embeddings=True, convert_to_numpy=True)


def top_k(batch: dict[str, np.ndarray], qvec: np.ndarray, k: int) -> dict[str, np.ndarray]:
    scores = batch["embedding"] @ qvec  # 정규화된 벡터의 내적 = 코사인 유사도
    idx = np.argsort(-scores)[:k]
    return {
        "score": scores[idx],
        "chunk_id": batch["chunk_id"][idx],
        "sentiment": batch["sentiment"][idx],
        "text": batch["text"][idx],
    }


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--run-id", required=True)
    parser.add_argument("--model", default="BAAI/bge-base-en-v1.5")
    parser.add_argument("--num-gpus", type=int, default=4, help="임베딩 actor 수 (= 사용할 GPU 수)")
    parser.add_argument("--batch-size", type=int, default=1024)
    parser.add_argument("--top-k", type=int, default=3)
    args = parser.parse_args()

    base = f"s3://{args.bucket}"
    ray.init()
    print("cluster resources:", ray.cluster_resources())

    chunks = ray.data.read_parquet(
        f"{base}/curated/imdb_chunks/", columns=["chunk_id", "review_id", "sentiment", "text"]
    )
    # 작은 parquet 파일들은 읽을 때 블록 1~3개로 합쳐진다. 블록 하나는 actor 하나가 처리하므로
    # 그대로 두면 GPU 1장만 일한다. GPU 수보다 넉넉하게 블록을 나눠 모든 GPU 에 일을 나눠 준다.
    chunks = chunks.repartition(args.num_gpus * 8)

    start = time.time()
    embedded = chunks.map_batches(
        Embedder,
        fn_constructor_kwargs={"model_name": args.model, "encode_batch_size": 256},
        batch_size=args.batch_size,
        batch_format="numpy",
        concurrency=args.num_gpus,
        num_gpus=1,
    ).materialize()
    elapsed = time.time() - start
    rows = embedded.count()
    dim = int(embedded.take(1)[0]["embedding"].shape[0])

    embedded.write_parquet(f"{base}/embeddings/imdb/{args.run_id}/")

    # 시맨틱 검색 데모
    qvecs = ray.get(embed_queries.remote(args.model, DEFAULT_QUERIES))
    results = {}
    print("=" * 100)
    for query, qvec in zip(DEFAULT_QUERIES, qvecs):
        hits = embedded.map_batches(
            top_k, fn_kwargs={"qvec": qvec, "k": args.top_k}, batch_format="numpy", batch_size=8192
        ).take_all()
        hits = sorted(hits, key=lambda h: -h["score"])[: args.top_k]
        results[query] = [
            {"score": round(float(h["score"]), 4), "sentiment": str(h["sentiment"]), "text": str(h["text"])[:300]}
            for h in hits
        ]
        print(f"\nQ: {query}")
        for h in results[query]:
            print(f"  [{h['score']:.3f}] ({h['sentiment']}) {h['text'][:140]}...")
    print("=" * 100)

    summary = {
        "run_id": args.run_id,
        "model": args.model,
        "embedding_dim": dim,
        "chunks": rows,
        "gpus": args.num_gpus,
        "embed_seconds": round(elapsed, 1),
        "chunks_per_second": round(rows / max(elapsed, 1e-6)),
        "output": f"{base}/embeddings/imdb/{args.run_id}/",
        "search_demo": results,
    }
    boto3.client("s3").put_object(
        Bucket=args.bucket,
        Key=f"metrics/embeddings/{args.run_id}.json",
        Body=json.dumps(summary, indent=2, ensure_ascii=False).encode(),
        ContentType="application/json",
    )
    print(json.dumps({k: v for k, v in summary.items() if k != "search_demo"}, indent=2))
    print(embedded.stats())


if __name__ == "__main__":
    run(main)
