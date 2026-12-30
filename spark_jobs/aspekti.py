from pyspark.sql import SparkSession
from pyspark.sql import functions as F

ASPEKTI = {
    "okus": ["taste", "tastes", "tasted", "tasting", "tasty", "flavor", "flavors", "flavored", "sweet", "chalky", "aftertaste", "delicious"],
    "ucinak": ["work", "works", "worked", "working", "result", "results", "effect", "effects", "effective", "energy", "pump", "strength", "recovery", "focus", "help", "helps", "helped", "difference"],
    "cijena": ["price", "prices", "priced", "pricey", "overpriced", "expensive", "cheap", "cheaper", "value", "worth", "money", "cost", "costs", "affordable"],
    "dostava": ["shipping", "shipped", "ship", "delivery", "delivered", "arrive", "arrived", "package", "packaging", "damaged", "seal", "sealed"],
}
spark = SparkSession.builder.appName("aspekti").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

#1. mali uzorak: oko 100 tisuća recenzija
recenzije = spark.read.parquet("/data/recenzije").sample(fraction=0.018, seed=42)

#2. svaku recenziju podijeli na rečenice, svaka rečenica postaje svoj redak
recenice = (
    recenzije
    .select("parent_asin", "vrijeme", F.explode(F.split("text", r"[.!?\n]+|<br\s*/?>")).alias("recenica"))
    .withColumn("recenica", F.trim("recenica"))
    .filter(F.length("recenica") > 0)
)

#3. za svaki aspekt provjeri sadrži li rečenica neku od njegovih riječi
provjere = []
for aspekt, rijeci in ASPEKTI.items():
    uzorak = r"(?i)\b(" + "|".join(rijeci) + r")\b"
    provjere.append(F.when(F.col("recenica").rlike(uzorak), F.lit(aspekt)))

#4. zadrži samo rečenice koje govore o barem jednom aspektu
s_aspektom = recenice.withColumn("aspekt", F.explode(F.array_compact(F.array(*provjere))))

print("Recenzija:", recenzije.count())
print("Rečenica:", recenice.count())
s_aspektom.groupBy("aspekt").count().orderBy(F.desc("count")).show()

for aspekt in ASPEKTI:
    s_aspektom.filter(F.col("aspekt") == aspekt).select("aspekt", "recenica").show(3, truncate=90)

spark.stop()