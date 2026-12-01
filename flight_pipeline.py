import os
import sys
import time

start_time = time.time()

os.environ["HADOOP_HOME"] = "C:\\"  # Dummy path used to bypass Windows check
os.environ["spark.hadoop.fs.permissions.umask-mode"] = "000" # Full permission for users
# Forcing PySpark to use the correct path to Java
## os.environ["JAVA_HOME"] = r"C:\Java\jdk-17"
# Forcing PySpark to use the Python from venv
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, when, round
from pyspark.sql.functions import substring


print("Starting Spark...")
spark = SparkSession.builder \
    .appName("FlightDelays") \
    .getOrCreate()

print("1. Now Loading the CSV file...")
# reading csv file into a Spark DataFrame. The header=True option tells Spark to use the first row as column names.
df = spark.read.csv("flights.csv", header=True, inferSchema=True)

print("2. Cleaning the data...")
##Dropping rows only if they are missing airline name or delay time.
cleaned_df = df.dropna(subset=["AIRLINE", "DEP_DELAY"])

print("3. Doing basic math...")
# Creates a new column where if there is a delay of more than 15 mins mark 1 (delayed), else 0 (on time).
processed_df = cleaned_df.withColumn(
    "is_delayed", 
    when(col("DEP_DELAY") > 15, 1).otherwise(0)
)

print("4. Saving to Parquet format...")
# Saves the cleaned data into a folder called 'clean_flights.parquet'
processed_df.write.mode("overwrite").parquet("/app/clean_flights.parquet")

print("\n5. Analyzing the data...")
print("~~~TOP 15 WORST AIRLINES (By Average Delay)~~~")
# Groups by airline, does the math and then sorts from worst to best
worst_airlines = processed_df.groupBy("AIRLINE") \
    .agg(
        round(avg("DEP_DELAY"), 2).alias("Avg_Delay_Mins"),
        count("*").alias("Total_Flights"),
        round(avg("is_delayed") * 100, 2).alias("Delay_Rate_Percent")
    ) \
    .orderBy(col("Avg_Delay_Mins").desc())

# Only show the top 15 worst airlines
worst_airlines.show(15, truncate=False)

# Counts how many flights leave from airport
print("\n~~~ TOP 15 BUSIEST AIRPORTS ~~~")
busiest_airports = processed_df.groupBy("ORIGIN") \
    .agg(count("*").alias("Total_Flights")) \
    .orderBy(col("Total_Flights").desc())

busiest_airports.show(15, truncate=False)

print("\n~~~ DELAYS BY MONTH ~~~")
# Groups by month, does the math and then sorts from worst to best
monthly_delays = processed_df.withColumn("Month", substring("FL_DATE", 6, 2)) \
    .groupBy("Month") \
    .agg(round(avg("DEP_DELAY"), 2).alias("Avg_Delay_Mins")) \
    .orderBy("Month")
monthly_delays.show(12)

print("\n~~~ WORST AIRPORTS (Worst delays) ~~~")
# Groups by airport, does the math and then sorts from worst to best. 
worst_airports = processed_df.groupBy("ORIGIN") \
    .agg(
        round(avg("DEP_DELAY"), 2).alias("Avg_Delay_Mins"),
        count("*").alias("Total_Flights")
    ) \
    .filter(col("Total_Flights") > 10000) \
    .orderBy(col("Avg_Delay_Mins").desc())
worst_airports.show(15)

print("\n~~~ TOP 15 WORST AIRLINES (By Average Weather Delay) ~~~")
weather_delays = processed_df.groupBy("AIRLINE") \
    .agg(
        round(avg("DELAY_DUE_WEATHER"), 2).alias("Avg_Delay_Mins"),
        count("*").alias("Total_Flights"),
        round(avg("is_delayed") * 100, 2).alias("Delay_Rate_Percent")
    ) \
    .orderBy(col("Avg_Delay_Mins").desc())

weather_delays.show(15)

print("\n~~~ TOP 15 WORST ROUTES (Origin -> Destination) ~~~")
# Find which specific routes are the most delayed
worst_routes = processed_df.groupBy("ORIGIN", "DEST") \
    .agg(
        round(avg("DEP_DELAY"), 2).alias("Avg_Delay_Mins"),
        count("*").alias("Total_Flights")
    ) \
    .filter(col("Total_Flights") > 1000) \
    .orderBy(col("Avg_Delay_Mins").desc())

worst_routes.show(15)

print("\n~~~ CANCELLATION RATE BY AIRLINE ~~~")
# Calculate what percentage of flights each airline cancels
cancellations = processed_df.groupBy("AIRLINE") \
    .agg(
        round(avg(col("CANCELLED")) * 100, 2).alias("Cancellation_Rate_Percent"),
        count("*").alias("Total_Flights")
    ) \
    .orderBy(col("Cancellation_Rate_Percent").desc())

cancellations.show(15)

from pyspark.sql.functions import percentile_approx, corr

print("\n~~~ 90TH PERCENTILE DELAYS (the worst case scenarios) ~~~")
# Shows the 90th percentile
percentile_delays = processed_df.groupBy("AIRLINE") \
    .agg(
        percentile_approx("DEP_DELAY", 0.90).alias("90th_Percentile_Delay_Mins"),
        count("*").alias("Total_Flights")
    ) \
    .filter(col("Total_Flights") > 5000) \
    .orderBy(col("90th_Percentile_Delay_Mins").desc())
percentile_delays.show(15)

print("\n~~~ CORRELATION: Weather Delay vs Total Delay ~~~")
# Proves if weather is actually the main cause of delays
correlation = processed_df.stat.corr("DELAY_DUE_WEATHER", "DEP_DELAY")
print(f"Correlation coefficient: {correlation:.4f}")
if correlation > 0.5:
    print("Result: Strong positive = Correlation. Weather is a major driver of delays.")
else:
    print("Result: Weak correlation = Operational issues i.e. (carrier/airspace) drive most delays, not theweather.")

print("\nDone!")
end_time = time.time()
print(f"--- SPARK PROCESSING TIME: {end_time - start_time: .2} seconds ---")
spark.stop()