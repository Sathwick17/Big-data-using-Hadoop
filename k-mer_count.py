from pyspark import SparkConf, SparkContext
from pyspark.streaming import StreamingContext
from pyspark.storagelevel import StorageLevel  # <-- Add this import
import time
config = SparkConf().setMaster("local[2]").setAppName("KMerCounter")
context = SparkContext(conf=config)
stream = StreamingContext(context, 10)
input_stream = stream.socketTextStream(
    "localhost", 
    9999,
    storageLevel=StorageLevel.MEMORY_AND_DISK_2)
def get_kmers(text, length=3):
    text = text.strip().lower()
    return [text[i:i+length] for i in range(len(text) - length + 1) if len(text) >= length]
kmers = input_stream.flatMap(lambda text: get_kmers(text))
counts = kmers.countByValue()
def show_counts(timestamp, data):
    print(f"\n=== Counts at {timestamp} ===")
    for kmer, count in sorted(data.collect(), key=lambda x: (-x[1], x[0])):
        print(f"{kmer}: {count}")
counts.foreachRDD(show_counts)
stream.start()
print("Ready for input on port 9999...")
try:
    time.sleep(30)
except KeyboardInterrupt:
    pass
stream.stop(stopSparkContext=True, stopGraceFully=True)
print("Streaming stopped.")