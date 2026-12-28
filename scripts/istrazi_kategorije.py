import gzip
import json
from collections import Counter

DATOTEKA = "data/meta_Health_and_Household.jsonl.gz"
KLJUCNE_RIJECI = ["protein powder", "whey", "creatine", "pre-workout", "pre workout"]

ukupno = 0
pronadeno = 0
kategorije = Counter()

with gzip.open(DATOTEKA, "rt", encoding="utf-8") as datoteka:
    for redak in datoteka:
        proizvod = json.loads(redak)
        ukupno += 1

        naziv = (proizvod["title"] or "").lower()
        if any(rijec in naziv for rijec in KLJUCNE_RIJECI):
            pronadeno += 1
            kategorije[" > ".join(proizvod["categories"])] += 1

print("Ukupno proizvoda:", ukupno)
print("Suplementi prema nazivu:", pronadeno)
print()
print("Najčešće kategorije:")
for kategorija, broj in kategorije.most_common(15):
    print(broj, "-", kategorija)