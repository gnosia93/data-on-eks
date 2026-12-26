# 08. Lab C: GPU 임베딩 (`reviews_embedding`)

IMDB 영화 리뷰 5만 건을 **Spark 로 정제, 청크 분할**하고, **Ray Data 로 GPU 4장에 나눠 임베딩**한 뒤
간단한 **시맨틱 검색**까지 해 봅니다. RAG 파이프라인의 오프라인 인덱싱 단계와 같은 구조입니다.

## 1. 흐름

```
ingest_imdb_raw ──► spark_chunk_reviews ──► ray_gpu_embeddings ──► show_search_demo
  HF parquet 2개     HTML 제거, 중복 제거      CPU head + GPU worker × 4
                     200단어/40 overlap 청크    BAAI/bge-base-en-v1.5 (768차원, fp16)
```

### Spark: UDF 없이 청크 분할

[`reviews_clean.py`](../pipelines/spark/jobs/reviews_clean.py)

```sql
transform(
  sequence(0, greatest(size(words) - 40 - 1, 0), 160),        -- 시작 위치: 0, 160, 320, ...
  i -> array_join(slice(words, i + 1, 200), ' ')              -- 200단어씩 자르기
)
```

Python UDF 는 JVM 과 Python 사이 직렬화 비용이 들지만, 고차 함수는 JVM 안에서 끝납니다.

### Ray: GPU actor 풀

[`embed_reviews.py`](../pipelines/ray/jobs/embeddings/embed_reviews.py)

```python
chunks.repartition(4 * 8).map_batches(   # 블록을 GPU 수보다 넉넉하게 나눈다 (아래 참고)
    Embedder,                    # __init__ 에서 SentenceTransformer 를 GPU 에 1번 로드
    concurrency=4,               # actor 4개
    num_gpus=1,                  # actor 당 GPU 1장 → GPU worker 4대에 하나씩
    batch_size=1024,
    batch_format="numpy",
)
```

- **`repartition` 이 없으면 GPU 1장만 일합니다.** 청크 parquet 는 작아서 읽으면 블록 1개(8.3만 행)가 되고,
  블록 하나는 actor 하나가 처리하기 때문입니다. 실측: repartition 없음 **571 chunks/s** (Embedder 1 task) →
  `repartition(32)` **1,911 chunks/s** (32 tasks, GPU 4장). Ray Dashboard 나 `ds.stats()` 의
  `MapBatches(Embedder): N tasks executed` 로 확인할 수 있습니다.
- head 와 submitter 는 **CPU 이미지**, GPU worker 만 **GPU 이미지**(torch + 모델 가중치 내장)를 씁니다.
  Ray 와 Python 버전만 같으면 이미지가 달라도 됩니다.
- GPU worker 파드에는 `RayJobOperator` 가 `nodeSelector: karpenter.sh/nodepool=gpu`, `nvidia.com/gpu` toleration,
  `resources.limits["nvidia.com/gpu"]=1` 을 자동으로 넣습니다.

## 2. 실행 전 확인

```bash
# GPU 이미지가 ECR 에 있는지
aws ecr describe-images --repository-name ${CLUSTER_NAME}/ray-gpu --query 'imageDetails[].imageSizeInBytes'

# 쿼터 (G 인스턴스 온디맨드 vCPU ≥ 32)
aws service-quotas get-service-quota --service-code ec2 --quota-code L-DB2E81BA --query 'Quota.Value'
```

## 3. 실행

1. `reviews_embedding` **unpause** → **Trigger**
2. GPU 노드가 뜨는 과정을 지켜봅니다.

```bash
kubectl get nodeclaims -l karpenter.sh/nodepool=gpu -w
kubectl get nodes -l workload=gpu -L node.kubernetes.io/instance-type
kubectl -n nvidia-device-plugin get pods -o wide        # GPU 노드마다 1개
kubectl describe node -l workload=gpu | grep -A2 "nvidia.com/gpu"
```

> 실측(ap-northeast-2, g6.2xlarge × 4): GPU 노드 부팅과 이미지(약 11GB) pull 까지 포함해 RayJob 시작부터 종료까지 약 5~6분.
> GPU 노드 부팅(약 2분)과 이미지 pull(약 3분) 때문에 Ray worker 가 Running 이 될 때까지 시간이 걸립니다.

## 4. 관찰 포인트

GPU 사용률:

```bash
POD=$(kubectl -n ray get pods -l ray.io/group=gpu -o name | head -1)
kubectl -n ray exec -it $POD -- nvidia-smi -l 2
```

`show_search_demo` 태스크 로그:

```
model=BAAI/bge-base-en-v1.5 dim=768 chunks=83,152 gpus=4 -> 1,911 chunks/s

Q: a heartwarming story that made me cry
  [0.645] (positive) Who will love my children has changed my heart, it made me cry all the way through, ...
  [0.639] (positive) I saw this movie as a child and it broke my heart! ...
Q: terrible acting and a boring plot, waste of money
  [0.707] (negative) it really is terrible, from start to finish you'll sit and watch this ridiculous idiot, ...
  [0.690] (negative) Terrible acting, lame plot, stupid story and just all around terrible movie ...
Q: stunning visual effects and an epic space battle
  [0.664] (positive) While a bit preachy on the topic of progress ..., this is still a stunning film ...
```

키워드가 일치하지 않아도 의미가 비슷한 리뷰가 검색되고, 질의의 긍정/부정 성격과 검색된 리뷰의 sentiment 가 대체로 맞는 것을 확인하세요.

## 5. 실습 과제

1. **GPU 스케일링**: `NUM_GPU_WORKERS` 를 1 / 2 / 4 로 바꿔 `chunks_per_second` 를 비교하세요. (`gpu` NodePool limit 은 GPU 8장)
2. **배치 크기**: `Embedder` 의 `encode_batch_size` 를 64 / 256 / 512 로 바꾸고 `nvidia-smi` 의 GPU 사용률과 메모리를 비교하세요.
3. **청크 크기**: Trigger 파라미터 `chunk_words` 를 100 / 200 / 400 으로 바꾸면 청크 수와 검색 결과가 어떻게 달라지나요?
4. **모델 교체**: `model` 파라미터를 `sentence-transformers/all-MiniLM-L6-v2` 로 바꿔 보세요.
   이미지에 없는 모델이라 실행 시 HuggingFace 에서 내려받습니다. 속도와 검색 품질을 비교하세요.
5. (심화) 임베딩 결과(`embeddings/imdb/<run>/`)를 OpenSearch 나 pgvector 에 적재하는 태스크를 DAG 에 추가해 보세요.

다음: [09. 관측과 트러블슈팅](09-observability-troubleshooting.md)
