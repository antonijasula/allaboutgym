from pyspark.sql import SparkSession
from pyspark.sql import functions as F

KATEGORIJE = ["Sports Nutrition", "Creatine", "Vitamins, Minerals & Supplements"]

spark = SparkSession.builder.appName("priprema-podataka").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

#1. proizvodi koji su suplementi
proizvodi = (
    spark.read
    .schema("parent_asin STRING, title STRING, categories ARRAY<STRING>")
    .json("/data/meta_Health_and_Household.jsonl.gz")
    .filter(F.arrays_overlap("categories", F.array(*[F.lit(k) for k in KATEGORIJE])))
    .select("parent_asin", F.col("title").alias("naziv"))
    .dropDuplicates(["parent_asin"])
)

#2. sve recenzije, samo stupci koji nam trebaju
recenzije = (
    spark.read
    .schema("parent_asin STRING, rating DOUBLE, text STRING, timestamp LONG")
    .json("/data/Health_and_Household.jsonl.gz")
    .withColumn("vrijeme", F.timestamp_millis("timestamp"))
    .select("parent_asin", "rating", "text", "vrijeme")
)

#3. zadrži samo recenzije suplemenata i spremi ih kao Parquet
suplementi = recenzije.join(F.broadcast(proizvodi), "parent_asin")
suplementi.repartition(16).write.mode("overwrite").parquet("/data/recenzije")

print("Spremljeno recenzija:", spark.read.parquet("/data/recenzije").count())
spark.stop()