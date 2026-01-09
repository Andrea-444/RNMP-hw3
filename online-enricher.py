from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.ml import PipelineModel
from pyspark.sql import Row
import json

def row_to_json(row: Row) -> str:
    return json.dumps(row.asDict(), default=str)

if __name__ == '__main__':
    spark = SparkSession.builder \
        .appName("Diabetes Online Inference") \
        .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0"
    ) \
        .getOrCreate()

    df_kafka = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "health_data") \
        .option("startingOffsets", "latest") \
        .load()

    static_df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .csv("offline.csv") \
        .drop("Diabetes_binary")

    health_schema = static_df.schema

    df = df_kafka \
        .withColumn("value", F.col("value").cast("string")) \
        .withColumn("data", F.from_json(F.col("value"), health_schema)) \
        .select("data.*")

    model = PipelineModel.load(
        "models/best_model_Gradient_Boosted_Trees"
    )

    predictions = model.transform(df)

    predictions = predictions.select(
        "*",
        F.col("prediction").cast("int").alias("predicted_diabetes")
    )

    row_to_json_udf = F.udf(row_to_json)

    output_df = predictions.withColumn(
        "value",
        row_to_json_udf(F.struct(*predictions.columns))
    ).select("value")

    query = output_df.writeStream \
        .format("kafka") \
        .outputMode("append") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("topic", "health_data_predicted") \
        .option("checkpointLocation", "checkpoint_health") \
        .start()

    query.awaitTermination()