import sys
import time
from pyspark.sql import SparkSession
from pyspark.ml.feature import VectorAssembler, StringIndexer
from pyspark.ml.regression import LinearRegression
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.sql import Row
import datetime

spark = SparkSession.builder.appName("ClickHouseML").getOrCreate()

jdbc_url = "jdbc:clickhouse://clickhouse:8123/default"
driver = "com.clickhouse.jdbc.ClickHouseDriver"
properties = {"driver": driver}

print("Reading data from ClickHouse...")
df = spark.read.jdbc(url=jdbc_url, table="orders", properties=properties)
print(f"Loaded {df.count()} rows")

# Признаки: quantity, hour, day_of_week, country (категориальный)
indexer = StringIndexer(inputCol="country", outputCol="country_idx")
df = indexer.fit(df).transform(df)

assembler = VectorAssembler(inputCols=["quantity", "hour", "day_of_week", "country_idx"], outputCol="features")
data = assembler.transform(df).select("features", "revenue")

train, test = data.randomSplit([0.8, 0.2], seed=42)

lr = LinearRegression(featuresCol="features", labelCol="revenue")
model = lr.fit(train)

# Сохранение коэффициентов
coeffs = model.coefficients.toArray()
now = datetime.datetime.now()
coeff_df = spark.createDataFrame([
    Row(train_time=now,
        intercept=float(model.intercept),
        slope_quantity=float(coeffs[0]),
        slope_hour=float(coeffs[1]),
        slope_day_of_week=float(coeffs[2]))
])
coeff_df.write.jdbc(url=jdbc_url, table="model_coeffs", mode="append", properties=properties)

# Оценка RMSE
predictions = model.transform(test)
evaluator = RegressionEvaluator(labelCol="revenue", predictionCol="prediction", metricName="rmse")
rmse = evaluator.evaluate(predictions)
print(f"RMSE on test: {rmse}")

metrics_df = spark.createDataFrame([Row(train_time=now, rmse=float(rmse))])
metrics_df.write.jdbc(url=jdbc_url, table="model_metrics", mode="append", properties=properties)
print("Coefficients and RMSE saved to ClickHouse")

if len(sys.argv) > 1 and sys.argv[1] == '--long':
    print("Long run for fault tolerance demo...")
    time.sleep(30)

spark.stop()