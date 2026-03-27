import subprocess
from cassandra.cluster import Cluster

def read_hdfs(path):
    result = subprocess.run(['hdfs', 'dfs', '-cat', path], capture_output=True, text=True)
    return result.stdout

print("Loading index to Cassandra")

# Read files
print("Reading index from HDFS...")
index_data = read_hdfs("/indexer/term_index.txt")
lines = [l for l in index_data.strip().split('\n') if l.strip()]
print(f"  Words: {len(lines)}")

print("Reading stats...")
stats_data = read_hdfs("/indexer/doc_stats.txt")
stats_parts = stats_data.strip().split('\t')
total_docs = int(stats_parts[0])
avg_length = float(stats_parts[1])
print(f"  Total docs: {total_docs}, Avg length: {avg_length:.2f}")

# Connect to Cassandra
print("\nConnecting to Cassandra...")
cluster = Cluster(['cassandra-server'])
session = cluster.connect()

# Drop and recreate keyspace
session.execute("DROP KEYSPACE IF EXISTS search_engine")
session.execute("""
    CREATE KEYSPACE search_engine 
    WITH REPLICATION = {'class': 'SimpleStrategy', 'replication_factor': 1}
""")
session.execute("USE search_engine")

# Create tables
print("Creating tables...")
session.execute("""
    CREATE TABLE vocabulary (
        word TEXT PRIMARY KEY,
        document_frequency INT
    )
""")

session.execute("""
    CREATE TABLE inverted_index (
        word TEXT,
        doc_id TEXT,
        term_frequency INT,
        PRIMARY KEY (word, doc_id)
    )
""")

session.execute("""
    CREATE TABLE doc_stats (
        doc_id TEXT PRIMARY KEY,
        doc_length INT
    )
""")

session.execute("""
    CREATE TABLE global_stats (
        stat_name TEXT PRIMARY KEY,
        stat_value TEXT
    )
""")

# Insert global stats
print("Inserting global stats...")
session.execute("INSERT INTO global_stats (stat_name, stat_value) VALUES ('total_docs', %s)", (str(total_docs),))
session.execute("INSERT INTO global_stats (stat_name, stat_value) VALUES ('avg_doc_length', %s)", (str(avg_length),))

# Insert vocabulary and inverted index
print("Inserting vocabulary and inverted index...")
word_count = 0
entry_count = 0

for line in lines:
    parts = line.split('\t')
    if len(parts) == 2:
        word = parts[0]
        postings = parts[1].split(',')
        df = len(postings)
        
        session.execute("INSERT INTO vocabulary (word, document_frequency) VALUES (%s, %s)", (word, df))
        word_count += 1
        
        for posting in postings:
            if ':' in posting:
                doc_id, tf = posting.split(':')
                session.execute("INSERT INTO inverted_index (word, doc_id, term_frequency) VALUES (%s, %s, %s)", 
                               (word, doc_id, int(tf)))
                entry_count += 1
        
        if word_count % 5000 == 0:
            print(f"  Processed {word_count} words, {entry_count} entries")

print(f"  Inserted {word_count} words, {entry_count} entries")

# Insert document stats
print("Inserting document stats...")
doc_stats_list = stats_parts[2].split(',')
for doc_stat in doc_stats_list:
    if ':' in doc_stat:
        doc_id, length = doc_stat.split(':')
        session.execute("INSERT INTO doc_stats (doc_id, doc_length) VALUES (%s, %s)", (doc_id, int(length)))

print(f"  Inserted {len(doc_stats_list)} documents")

# Verify
print("\nVerifying...")
rows = session.execute("SELECT COUNT(*) FROM vocabulary")
print(f"  Vocabulary: {rows.one()[0]} words")
rows = session.execute("SELECT COUNT(*) FROM inverted_index")
print(f"  Inverted index: {rows.one()[0]} entries")
rows = session.execute("SELECT COUNT(*) FROM doc_stats")
print(f"  Document stats: {rows.one()[0]} docs")
rows = session.execute("SELECT * FROM global_stats")
for row in rows:
    print(f"  {row.stat_name}: {row.stat_value}")

print("\n Data loaded successfully!")
cluster.shutdown()
