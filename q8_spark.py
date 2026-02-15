from pyspark.sql import SparkSession
from pyspark.sql.functions import split, explode, col, lower

# 1. Start the Spark Session
spark = SparkSession.builder.appName("Question8").getOrCreate()

# 2. Load the file from HDFS (where you put it for Q7)
df = spark.read.text("hdfs://localhost:9000/input/q7/200.txt")

# 3. Basic Processing: Split lines into words and lowercase them
words = df.select(explode(split(col("value"), " ")).alias("word"))
words = words.select(lower(col("word")).alias("word")).filter(col("word") != "")

# 4. Count the words (Spark's version of WordCount)
word_counts = words.groupBy("word").count().orderBy("count", ascending=False)

# 5. Show the top 20 words
word_counts.show(20)

# 6. Stop Spark
spark.stop()
