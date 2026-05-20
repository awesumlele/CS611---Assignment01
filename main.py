import os
import glob
from datetime import datetime
import pyspark
import utils.data_processing_bronze_table
import utils.data_processing_silver_table
import utils.data_processing_gold_table

# Initialize SparkSession
spark = pyspark.sql.SparkSession.builder \
    .appName("AS01") \
    .master("local[*]") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# config
start_date_str = "2023-01-01"
end_date_str = "2024-12-01"

# generate monthly dates
def generate_first_of_month_dates(start_date_str, end_date_str):
    start_date = datetime.strptime(start_date_str, "%Y-%m-%d")
    end_date = datetime.strptime(end_date_str, "%Y-%m-%d")
    dates = []
    current_date = datetime(start_date.year, start_date.month, 1)
    while current_date <= end_date:
        dates.append(current_date.strftime("%Y-%m-%d"))
        if current_date.month == 12:
            current_date = datetime(current_date.year + 1, 1, 1)
        else:
            current_date = datetime(current_date.year, current_date.month + 1, 1)
    return dates

dates_str_lst = generate_first_of_month_dates(start_date_str, end_date_str)
print("Dates to process:", dates_str_lst)

# --- BRONZE ---
bronze_directory = "datamart/bronze/"
if not os.path.exists(bronze_directory):
    os.makedirs(bronze_directory)
for date_str in dates_str_lst:
    utils.data_processing_bronze_table.process_bronze_table(date_str, bronze_directory, spark)

# --- SILVER ---
silver_directory = "datamart/silver/"
if not os.path.exists(silver_directory):
    os.makedirs(silver_directory)
for date_str in dates_str_lst:
    utils.data_processing_silver_table.process_silver_table(date_str, bronze_directory, silver_directory, spark)

# --- GOLD: LABEL STORE ---
gold_label_store_directory = "datamart/gold/label_store/"
if not os.path.exists(gold_label_store_directory):
    os.makedirs(gold_label_store_directory)
for date_str in dates_str_lst:
    utils.data_processing_gold_table.process_labels_gold_table(date_str, silver_directory, gold_label_store_directory, spark, dpd=30, mob=6)

# --- GOLD: FEATURE STORE ---
gold_feature_store_directory = "datamart/gold/feature_store/"
if not os.path.exists(gold_feature_store_directory):
    os.makedirs(gold_feature_store_directory)
for date_str in dates_str_lst:
    utils.data_processing_gold_table.process_features_gold_table(date_str, silver_directory, gold_feature_store_directory, spark)

print("done")