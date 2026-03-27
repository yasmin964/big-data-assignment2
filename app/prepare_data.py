from pyspark.sql import SparkSession
import re
import os

spark = SparkSession.builder \
    .appName('Data Preparation') \
    .master("local[*]") \
    .getOrCreate()

print("Reading parquet file...")

parquet_file = "app/i.parquet"

if not os.path.exists(parquet_file):
    print(f"ERROR: File {parquet_file} not found!")
    spark.stop()
    exit(1)

print(f"Reading: {parquet_file}")
df = spark.read.parquet(parquet_file)
total_count = df.count()
print(f"Total documents: {total_count}")

print("\nSampling 1000 documents...")
df_sampled = df.select(['id', 'title', 'text']).limit(1000)
df_valid = df_sampled.filter(df_sampled.text.isNotNull() & (df_sampled.text != ""))
valid_count = df_valid.count()
print(f"Valid documents: {valid_count}")

if valid_count == 0:
    print("ERROR: No valid documents found!")
    spark.stop()
    exit(1)

print("\nCollecting data...")
docs_list = df_valid.collect()
print(f"Collected {len(docs_list)} documents")

print("\nSaving documents...")
os.makedirs("data", exist_ok=True)

for row in docs_list:
    doc_id = str(row['id'])
    title = re.sub(r'[\\/*?:"<>|\s]', '_', row['title'])
    filename = f"data/{doc_id}_{title}.txt"
    with open(filename, "w", encoding='utf-8') as f:
        f.write(row['text'])

print(f"Saved {len(docs_list)} documents to data/")

print("\nCreating MapReduce input...")
with open("mr_input.txt", "w", encoding='utf-8') as f:
    for row in docs_list:
        doc_id = str(row['id'])
        title = row['title'].replace('\t', ' ').replace('\n', ' ').replace('\r', ' ')
        text = row['text'].replace('\t', ' ').replace('\n', ' ').replace('\r', ' ')
        f.write(f"{doc_id}\t{title}\t{text}\n")

print("Created mr_input.txt")

print(f"Documents: {len(os.listdir('data'))}")
print(f"MapReduce input: {os.path.getsize('mr_input.txt')} bytes")

spark.stop()