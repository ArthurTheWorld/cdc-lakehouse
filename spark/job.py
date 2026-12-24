"""Consumo CDC -> Delta Lake com MERGE idempotente.

O problema que este job resolve
-------------------------------
O Kafka entrega o evento, mas o lake precisa refletir o *estado atual* da
tabela: um pedido que mudou 10 vezes é uma linha no lake, não 10. E se o
job reiniciar e reprocessar o mesmo lote, o resultado tem que ser o mesmo.

Solução: cada micro-lote é aplicado com um `MERGE` por chave primária.
- op 'c'/'u'/'r' -> upsert
- op 'd'         -> delete
Como o merge é por chave, reprocessar é inofensivo: o estado final converge.

Evolução de schema
------------------
`spark.databricks.delta.schema.autoMerge.enabled=true` faz o merge aceitar
colunas novas que apareceram na origem. É o teste que prova que adicionar
uma coluna no Postgres não derruba o pipeline.
"""

from __future__ import annotations

import os

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

from merge_sql import montar_merge

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPICO = os.getenv("TOPICO", "loja.loja.pedidos")
DELTA_PATH = os.getenv("DELTA_PATH", "/data/delta/pedidos")
CHECKPOINT = os.getenv("CHECKPOINT", "/data/checkpoints/pedidos")


def criar_spark() -> SparkSession:
    return (
        SparkSession.builder.appName("cdc-pedidos-delta")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .getOrCreate()
    )


def aplicar_lote(lote, batch_id: int) -> None:
    """Recebe o batch (DataFrame com a coluna `raw`) e aplica no Delta.

    Assinatura obrigatória do `foreachBatch`: (DataFrame, batch_id).
    """
    spark = lote.sparkSession

    # Primeiro escolhe o último evento de cada pedido, seja qual for a operação,
    # e só depois decide entre gravar e apagar. Tratar upserts e deletes em
    # separado deixaria duas linhas para o pedido alterado e apagado no mesmo lote.
    def campo(caminho: str):
        return F.get_json_object("raw", caminho)

    eventos = lote.where(F.col("raw").isNotNull()).select(
        campo("$.op").alias("_op"),
        campo("$.source.lsn").cast("long").alias("_lsn"),
        F.to_timestamp(campo("$.source.ts_ms").cast("long") / 1000).alias("_evento_em"),
        # Delete só traz `before`; insert e snapshot, só `after`.
        F.coalesce(campo("$.after"), campo("$.before")).alias("_linha"),
    )
    ultimo_primeiro = Window.partitionBy(
        F.get_json_object("_linha", "$.pedido_id")
    ).orderBy(F.col("_lsn").desc())
    finais = (
        eventos.where(F.col("_op").isin("c", "u", "r", "d"))
        .withColumn("_rn", F.row_number().over(ultimo_primeiro))
        .where(F.col("_rn") == 1)
        .cache()
    )

    try:
        if finais.isEmpty():
            return

        # O schema vem do próprio lote: é o que deixa uma coluna nova chegar ao Delta.
        schema = spark.read.json(finais.select("_linha").rdd.map(lambda r: r[0])).schema
        staged = finais.select(
            F.from_json("_linha", schema).alias("linha"), "_op", "_lsn", "_evento_em"
        ).select(
            "linha.*",
            "_op",
            "_lsn",
            "_evento_em",
            F.current_timestamp().alias("_ingerido_em"),
        )

        if not os.path.exists(f"{DELTA_PATH}/_delta_log"):
            # Primeira carga: cria a tabela com o schema do lote, sem os apagados.
            print(f"[batch {batch_id}] criando tabela Delta em {DELTA_PATH}")
            staged.where(F.col("_op") != "d").write.format("delta").save(DELTA_PATH)
            return

        print(f"[batch {batch_id}] aplicando MERGE ({finais.count()} linhas)")
        staged.createOrReplaceTempView("staged")
        spark.sql(montar_merge(DELTA_PATH))
    finally:
        finais.unpersist()


def main() -> None:
    spark = criar_spark()
    spark.sparkContext.setLogLevel("WARN")

    print(f"lendo {TOPICO} de {BOOTSTRAP} -> {DELTA_PATH}")

    fluxo = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", BOOTSTRAP)
        .option("subscribe", TOPICO)
        .option("startingOffsets", os.getenv("STARTING_OFFSETS", "earliest"))
        .option("failOnDataLoss", "false")
        .load()
        .select(F.col("value").cast("string").alias("raw"))
        .writeStream.foreachBatch(aplicar_lote)
        .option("checkpointLocation", CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start()
    )

    fluxo.awaitTermination()


if __name__ == "__main__":
    main()
