import gzip
import json

PROIZVODI = "data/meta_Health_and_Household.jsonl.gz"
RECENZIJE = "data/Health_and_Household.jsonl.gz"
KATEGORIJE = {"Sports Nutrition", "Creatine"}

# 1. zapamti oznake svih suplemenata
suplementi = set()
with gzip.open(PROIZVODI, "rt", encoding="utf-8") as datoteka:
    for redak in datoteka:
        proizvod = json.loads(redak)
        if KATEGORIJE & set(proizvod["categories"]):
            suplementi.add(proizvod["parent_asin"])

print("Broj suplemenata:", len(suplementi), flush=True)

# 2. prebroji recenzije tih proizvoda
ukupno = 0
relevantne = 0
with gzip.open(RECENZIJE, "rt", encoding="utf-8") as datoteka:
    for redak in datoteka:
        ukupno += 1
        recenzija = json.loads(redak)
        if recenzija["parent_asin"] in suplementi:
            relevantne += 1
        if ukupno % 1_000_000 == 0:
            print("Pročitano:", ukupno, "| relevantno:", relevantne, flush=True)

print()
print("Ukupno recenzija:", ukupno)
print("Recenzije suplemenata:", relevantne)