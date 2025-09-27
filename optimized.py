import os
import time
import multiprocessing
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, month, broadcast
from pyspark import StorageLevel

# Start measuring total time
start = time.time()

# Initialize Spark session with tuning
spark = SparkSession.builder \
    .appName('Optimize I') \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.shuffle.partitions", str(multiprocessing.cpu_count() * 2)) \
    .getOrCreate()

# Setup file paths
base_path = os.getcwd()
project_path = ('/').join(base_path.split('/')[0:-3])
answers_input_path = os.path.join(project_path, 'data/answers')
questions_input_path = os.path.join(project_path, 'data/questions')

# Load only required columns from answers and questions
answersDF = spark.read.option('path', answers_input_path).load().select("question_id", "creation_date")
questionsDF = spark.read.option('path', questions_input_path).load().select("question_id", "creation_date", "title")

# Filter nulls early to reduce processing
answersDF = answersDF.filter(col("question_id").isNotNull())
questionsDF = questionsDF.filter(col("question_id").isNotNull())

# Cache or persist for reuse in aggregation and join
answersDF.persist(StorageLevel.MEMORY_AND_DISK)

# Aggregate: get number of answers per question per month
answers_month = (
    answersDF
    .withColumn('month', month("creation_date"))
    .groupBy("question_id", "month")
    .agg(count("*").alias("cnt"))
)
print("Aggregation time:", time.time() - start)

# Join with broadcast hint on the smaller dataset (questions)
join_start = time.time()
resultDF = (
    answers_month
    .join(broadcast(questionsDF), on="question_id", how="inner")
    .select("question_id", "creation_date", "title", "month", "cnt")
    .orderBy("question_id", "month")
)
resultDF.orderBy('question_id', 'month').show()
print("Join time:", time.time() - join_start)

# Optional: Show query plan for inspection
resultDF.explain(True)