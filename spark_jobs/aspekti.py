import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

ASPEKTI = {
    "okus": ["taste", "tastes", "tasted", "tasting", "tasty", "flavor", "flavors", "flavored", "sweet", "chalky", "aftertaste", "delicious"],
    "ucinak": ["work", "works", "worked", "working", "result", "results", "effect", "effects", "effective", "energy", "pump", "strength", "recovery", "focus", "help", "helps", "helped", "difference"],
    "cijena": ["price", "prices", "priced", "pricey", "overpriced", "expensive", "cheap", "cheaper", "value", "worth", "money", "cost", "costs", "affordable"],
    "dostava": ["shipping", "shipped", "ship", "delivery", "delivered", "arrive", "arrived", "package", "packaging", "damaged", "seal", "sealed"],
}

# riječi koje VADER ne poznaje, a važne su za recenzije suplemenata (od -4 do 4)
DODATNE_RIJECI = {
    # okus
    "tasty": 2.2, "bland": -1.5, "chalky": -1.9, "gritty": -1.5, "clumpy": -1.5, "clumps": -1.5,
    # ucinak
    "work": 1.5, "works": 1.9, "worked": 1.9, "nausea": -2.0, "nauseous": -2.0, "bloated": -1.7, "jittery": -1.5, "jitters": -1.5,
    # cijena
    "expensive": -1.9, "overpriced": -2.3, "pricey": -1.5, "affordable": 1.9, "reasonable": 1.5, "inexpensive": 1.5,
    # dostava
    "fast": 1.5, "quick": 1.2, "quickly": 1.2, "promptly": 1.5, "late": -1.5, "slow": -1.2, "leaking": -1.9, "expired": -2.2, "melted": -1.7,
        # opcenito
    "issue": -1.5, "issues": -1.5,
}

spark = SparkSession.builder.appName("aspekti").getOrCreate()
spark.sparkContext.setLogLevel("WARN")


@F.pandas_udf("double")
def ocijeni(recenice: pd.Series) -> pd.Series:
    vader = SentimentIntensityAnalyzer()
    vader.lexicon.update(DODATNE_RIJECI)
    return recenice.apply(lambda recenica: vader.polarity_scores(recenica)["compound"])


# 1. mali uzorak: oko 100 tisuća recenzija
recenzije = spark.read.parquet("/data/recenzije").sample(fraction=0.018, seed=42)

# 2. svaku recenziju podijeli na rečenice, svaka rečenica postaje svoj redak
recenice = (
    recenzije
    .select("parent_asin", "vrijeme", F.explode(F.split("text", r"[.!?\n]+|<br\s*/?>")).alias("recenica"))
    .withColumn("recenica", F.trim("recenica"))
    .filter(F.length("recenica") > 0)
)

# 3. za svaki aspekt provjeri sadrži li rečenica neku od njegovih riječi
provjere = []
for aspekt, rijeci in ASPEKTI.items():
    uzorak = r"(?i)\b(" + "|".join(rijeci) + r")\b"
    provjere.append(F.when(F.col("recenica").rlike(uzorak), F.lit(aspekt)))

# 4. zadrži samo rečenice koje govore o barem jednom aspektu
s_aspektom = recenice.withColumn("aspekt", F.explode(F.array_compact(F.array(*provjere))))

# 5. ocijeni svaku rečenicu VADER-om, od -1 (negativno) do 1 (pozitivno)
ocijenjeno = s_aspektom.withColumn("ocjena", ocijeni("recenica")).cache()

# 6. za svaki aspekt izračunaj udio pozitivnih i negativnih rečenica
(
    ocijenjeno
    .groupBy("aspekt")
    .agg(
        F.count("*").alias("broj"),
        F.round(100 * F.avg((F.col("ocjena") > 0.05).cast("int")), 1).alias("pozitivno_%"),
        F.round(100 * F.avg((F.col("ocjena") < -0.05).cast("int")), 1).alias("negativno_%"),
    )
    .orderBy("aspekt")
    .show()
)

# 7. primjeri negativnih rečenica za svaki aspekt
for aspekt in ASPEKTI:
    (
        ocijenjeno
        .filter((F.col("aspekt") == aspekt) & (F.col("ocjena") < -0.05))
        .select("aspekt", "ocjena", "recenica")
        .show(3, truncate=80)
    )

spark.stop()