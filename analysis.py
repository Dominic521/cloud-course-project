from pyspark.sql import SparkSession
from pyspark.sql.functions import col, isnan, isnull, count, mean, when, row_number, regexp_replace
from pyspark.sql.window import Window
from pyspark.sql.types import DoubleType
import time

spark = SparkSession.builder \
    .appName("DoubanMovieAnalysis") \
    .getOrCreate()

print("=" * 60)
print("豆瓣电影数据分析 - Spark 作业（真实数据）")
print("=" * 60)

# ==================== A-1 数据清洗 ====================
print("\n[A-1] 数据清洗")
print("-" * 40)

# 读取 CSV 文件（指定 schema 确保类型正确）
df = spark.read.option("header", "true") \
    .option("inferSchema", "true") \
    .csv("/tmp/data/douban_movies.csv")

# 将关键列转换为数值类型（处理脏数据）
df = df.withColumn("year", regexp_replace(col("year"), "[^0-9.]", "").cast(DoubleType())) \
       .withColumn("rating_score", regexp_replace(col("rating_score"), "[^0-9.]", "").cast(DoubleType()))

# 过滤无效数据（评分或年份为 null 或 NaN 的行）
df = df.filter(col("rating_score").isNotNull() & col("year").isNotNull() & (col("rating_score") >= 0) & (col("year") >= 1900))

print("1. Schema 信息:")
df.printSchema()

print("2. 前5行数据:")
df.select("movie_id", "title", "year", "rating_score", "genres").show(5, truncate=False)

print("3. 各字段缺失值数量:")
missing = df.select([count(when(isnull(c) | isnan(c), c)).alias(c) for c in df.columns])
missing.show()

# 清洗：删除评分缺失的行，用均值填充年份缺失
df_clean = df.dropna(subset=["rating_score"])
avg_year = df_clean.select(mean("year")).collect()[0][0]
df_clean = df_clean.fillna({"year": int(avg_year) if avg_year else 2000})

print(f"4. 清洗前记录数: {df.count()}")
print(f"   清洗后记录数: {df_clean.count()}")

print("5. 各字段基本统计信息（数值列）:")
df_clean.select("year", "rating_score").describe().show()

# ==================== A-2 SparkSQL 统计分析 ====================
print("\n[A-2] SparkSQL 统计分析")
print("-" * 40)

df_clean.createOrReplaceTempView("movies")

print("【查询1】各类型电影平均评分和数量（前10）")
spark.sql("""
    SELECT genres, COUNT(*) as cnt, ROUND(AVG(rating_score), 2) as avg_rating
    FROM movies
    WHERE genres IS NOT NULL
    GROUP BY genres
    ORDER BY cnt DESC
    LIMIT 10
""").show()

print("【查询2】评分最高的10部电影")
spark.sql("""
    SELECT title, rating_score, year
    FROM movies
    WHERE rating_score IS NOT NULL
    ORDER BY rating_score DESC
    LIMIT 10
""").show()

print("【查询3】各年份平均评分趋势（2000年后）")
spark.sql("""
    SELECT year, COUNT(*) as cnt, ROUND(AVG(rating_score), 2) as avg_rating
    FROM movies
    WHERE year >= 2000 AND year <= 2023
    GROUP BY year
    ORDER BY year
""").show(24)

print("【查询4】每年评分最高的3部电影")
windowSpec = Window.partitionBy("year").orderBy(col("rating_score").desc())
df_clean.select("title", "year", "rating_score", row_number().over(windowSpec).alias("rank")) \
    .filter(col("rank") <= 3) \
    .where(col("year") >= 2000) \
    .orderBy("year", "rank") \
    .show(30)

# ==================== A-3 性能测试 ====================
print("\n[A-3] 性能测试 (Spark)")
print("-" * 40)

start = time.time()
result = spark.sql("SELECT AVG(rating_score) FROM movies WHERE year > 2010").collect()
spark_time = time.time() - start
print(f"Spark 查询耗时: {spark_time:.3f} 秒")
print(f"查询结果: {result[0][0]}")

spark.stop()
print("\n作业完成！")