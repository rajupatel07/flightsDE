from pyspark import pipelines as dp
from pyspark.sql.functions import *
from pyspark.sql.types import *

# =============================================================================================
                                    ## Bookings ##
# =============================================================================================
@dp.temporary_view(name="trans_bookings")
def trans_bookings():
    df=spark.readStream.format("delta")\
        .load("/Volumes/workspace/bronze/bronze_vol/bookings/data/")
    df=df.withColumn("booking_id",regexp_replace("booking_id", "^([A-Za-z])", "$1-"))\
    .withColumn("passenger_id",regexp_replace("passenger_id", "^([A-Za-z])", "$1-"))\
    .withColumn("flight_id",regexp_replace("flight_id", "^([A-Za-z])", "$1-"))\
    .withColumn("airport_id",regexp_replace("airport_id", "^([A-Za-z])", "$1-"))\
    .withColumn("amount",col("amount").cast(DoubleType()))\
    .withColumn("modified_date",current_timestamp())\
    .withColumn("booking_date",to_date(col("booking_date"),"yyyy-MM-dd"))\
    .drop("_rescued_data")
    return df

dp.create_streaming_table("silver_bookings")

dp.create_auto_cdc_flow(
  target = "silver_bookings",
  source = "trans_bookings",
  keys = ["passenger_id"],
  sequence_by = "modified_date",
  stored_as_scd_type = 1
)

# =============================================================================================
                                    ## Flights ##
# =============================================================================================
@dp.temporary_view(name="trans_flights")
def trans_flights():
    df=spark.readStream.format("delta")\
        .load("/Volumes/workspace/bronze/bronze_vol/flights/data/")
    df=df.withColumn("flight_date",to_date(col("flight_date")))\
    .withColumn("modified_date",current_timestamp())\
    .withColumn("flight_id",regexp_replace("flight_id", "^([A-Za-z])", "$1-"))\
    .drop(col('_rescued_data'))
    return df

dp.create_streaming_table("silver_flights")

dp.create_auto_cdc_flow(
  target = "silver_flights",
  source = "trans_flights",
  keys = ["flight_id"],
  sequence_by = "modified_date",
  stored_as_scd_type = 1
)

# =============================================================================================
                                    ## Customers ##
# =============================================================================================
@dp.temporary_view(name="trans_customers")
def trans_customers():
    df_customers=spark.readStream.format("delta").load("/Volumes/workspace/bronze/bronze_vol/customers/data/")
    df_customers=df_customers.withColumn('passenger_id',regexp_replace("passenger_id", "^([A-Za-z])", "$1-"))\
    .withColumn('modified_date',current_timestamp())\
    .withColumnRenamed("name","full_name")\
    .withColumn("gender",regexp_replace('gender', 'Male', 'M'))\
    .withColumn("gender",regexp_replace('gender', 'Female', 'F'))\
    .drop("_rescued_data")
    return df_customers

dp.create_streaming_table("silver_customers")

dp.create_auto_cdc_flow(
  target = "silver_customers",
  source = "trans_customers",
  keys = ["passenger_id"],
  sequence_by = "modified_date",
  stored_as_scd_type = 1
)

# =============================================================================================
                                    ## Airports ##
# =============================================================================================
@dp.temporary_view(name="trans_airports")
def trans_airports():
    df_airports=spark.readStream.format("delta").load("/Volumes/workspace/bronze/bronze_vol/airports/data/")
    df_airports=df_airports.withColumn('airport_id',regexp_replace("airport_id", "^([A-Za-z])", "$1-"))\
                        .withColumn('airport_name', regexp_replace('airport_name', ' Airport$', ''))\
                        .withColumn("modified_date",current_timestamp())\
                        .drop("_rescued_data")
    return df_airports
dp.create_streaming_table("silver_airports")

dp.create_auto_cdc_flow(
  target = "silver_airports",
  source = "trans_airports",
  keys = ["airport_id"],
  sequence_by = "modified_date",
  stored_as_scd_type = 1
)

################################### Silver Buisness VIEW #############################################
@dp.table(name="silver_buisness_mv")
def silver_buisness_mv():
  df=spark.read.table("silver_bookings")\
    .join(spark.read.table("silver_flights").drop("modified_date"),["flight_id"])\
    .join(spark.read.table("silver_customers").drop("modified_date"),["passenger_id"])\
    .join(spark.read.table("silver_airports").drop("modified_date"),['airport_id'])
  return df

