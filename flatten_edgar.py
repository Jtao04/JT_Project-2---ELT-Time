# flatten_edgar.py
import json
import pandas as pd

with open("/tmp/companyfacts.json") as f:
    companies = json.load(f)

rows = []
for company in companies:
    cik = company.get("cik")
    entity_name = company.get("entityName")
    facts = company.get("facts", {})
    for taxonomy, tags in facts.items():
        for tag, tag_data in tags.items():
            label = tag_data.get("label")
            units = tag_data.get("units", {})
            for unit, records in units.items():
                for rec in records:
                    rows.append({
                        "cik": cik,
                        "entity_name": entity_name,
                        "taxonomy": taxonomy,
                        "tag": tag,
                        "label": label,
                        "unit": unit,
                        "start": rec.get("start"),
                        "end": rec.get("end"),
                        "val": rec.get("val"),
                        "accn": rec.get("accn"),
                        "fy": rec.get("fy"),
                        "fp": rec.get("fp"),
                        "form": rec.get("form"),
                        "filed": rec.get("filed"),
                        "frame": rec.get("frame"),
                    })

df = pd.DataFrame(rows)
df.to_csv("/tmp/edgar_facts_flat.csv", index=False)
print(f"Flattened {len(rows)} fact rows from {len(companies)} companies")
print(df.head())
print(df.dtypes)