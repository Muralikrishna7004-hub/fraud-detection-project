import os
from pyspark.sql import SparkSession
from pyspark.sql.types import *
from pyspark.sql.functions import *

if os.name == "nt":
    hadoop_home = os.environ.get("HADOOP_HOME", r"C:\hadoop")
    hadoop_bin = os.path.join(hadoop_home, "bin")
    winutils_path = os.path.join(hadoop_bin, "winutils.exe")
    hadoop_dll = os.path.join(hadoop_bin, "hadoop.dll")

    missing = []
    if not os.path.exists(winutils_path):
        missing.append("winutils.exe")
    if not os.path.exists(hadoop_dll):
        missing.append("hadoop.dll")

    if missing:
        raise EnvironmentError(
            f"Windows Spark requires the following native Hadoop binaries in {hadoop_bin}: {', '.join(missing)}. "
            "Install a matching Hadoop Windows native build and set HADOOP_HOME to its root folder."
        )

    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")

# Start Spark
spark = SparkSession.builder \
    .appName("FraudStreaming") \
    .getOrCreate()

# Define schema (VERY IMPORTANT)
schema = StructType([
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("merchant_id", StringType()),
    StructField("type", StringType()),
    StructField("amount", DoubleType()),
    StructField("oldbalanceOrg", DoubleType()),
    StructField("newbalanceOrig", DoubleType()),
    StructField("oldbalanceDest", DoubleType()),
    StructField("newbalanceDest", DoubleType())
])

# Read streaming data
df_stream = spark.readStream \
    .schema(schema) \
    .json("stream_input")

# Apply fraud logic
df_processed = df_stream.withColumn(
    "fraud_priority",
    when(col("amount") > 200000, "High")
    .when(col("amount") > 50000, "Medium")
    .otherwise("Low")
)

# Output to console
query = df_processed.writeStream \
    .format("console") \
    .outputMode("append") \
    .start()

query.awaitTermination()