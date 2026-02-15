from pyspark.sql import SparkSession
from pyspark.sql.functions import split, explode, col, lower

# Initialize Spark
spark = SparkSession.builder.appName("Q11_Spark_WordCount").getOrCreate()

# Load data from HDFS (the same file from Q7)
df = spark.read.text("hdfs://localhost:9000/input/q7/200.txt")

# Transform: Split lines into words, explode list into rows, lowercase
words = df.select(explode(split(col("value"), " ")).alias("word"))
words = words.select(lower(col("word")).alias("word")).filter(col("word") != "")

# Count and Sort
word_counts = words.groupBy("word").count().orderBy("count", ascending=False)

# Show top 20 results
word_counts.show(20)

spark.stop()
