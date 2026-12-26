"""IMDB 영화 리뷰를 정제하고 임베딩용 청크(chunk)로 쪼개는 Spark 잡.

raw/imdb/{train,test}.parquet  ->  curated/imdb_chunks/split=.../*.parquet

  1. HTML 태그(<br />) 제거, 공백 정리, 너무 짧은 리뷰 제거
  2. 본문 해시로 review_id 를 만들고 중복 리뷰 제거
  3. 단어 기준 슬라이딩 윈도우로 청크 분할 (UDF 없이 Spark SQL 고차 함수만 사용)
     chunk_words=200, overlap=40 이면 0~199, 160~359, 320~519 ... 단어씩 잘린다
"""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--chunk-words", type=int, default=200)
    parser.add_argument("--overlap", type=int, default=40)
    args = parser.parse_args()

    base = f"s3a://{args.bucket}"
    step = args.chunk_words - args.overlap
    assert step > 0, "chunk-words 는 overlap 보다 커야 한다"

    spark = SparkSession.builder.appName("reviews-clean").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    raw = spark.read.parquet(f"{base}/raw/imdb/").withColumn(
        "split",
        F.when(F.input_file_name().contains("train"), "train").otherwise("test"),
    )

    cleaned = (
        raw.withColumn("text", F.regexp_replace("text", r"<[^>]+>", " "))
        .withColumn("text", F.trim(F.regexp_replace("text", r"\s+", " ")))
        .filter(F.length("text") >= 50)
        .withColumn("review_id", F.substring(F.sha2("text", 256), 1, 16))
        .dropDuplicates(["review_id"])
        .withColumn("sentiment", F.when(F.col("label") == 1, "positive").otherwise("negative"))
        .withColumn("words", F.split("text", " "))
        .withColumn("word_count", F.size("words"))
    )

    chunk_expr = f"""
      transform(
        sequence(0, greatest(size(words) - {args.overlap} - 1, 0), {step}),
        i -> array_join(slice(words, i + 1, {args.chunk_words}), ' ')
      )
    """
    chunks = cleaned.select(
        "review_id",
        "sentiment",
        "split",
        "word_count",
        F.posexplode(F.expr(chunk_expr)).alias("chunk_idx", "text"),
    ).withColumn("chunk_id", F.concat_ws("-", "review_id", "chunk_idx"))

    (
        chunks.repartition(64)
        .write.mode("overwrite")
        .partitionBy("split")
        .parquet(f"{base}/curated/imdb_chunks/")
    )

    out = spark.read.parquet(f"{base}/curated/imdb_chunks/")
    print("=" * 60)
    print(f"raw reviews     : {raw.count():,}")
    print(f"unique reviews  : {out.select('review_id').distinct().count():,}")
    print(f"chunks          : {out.count():,}")
    out.groupBy("split", "sentiment").count().orderBy("split", "sentiment").show()
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
