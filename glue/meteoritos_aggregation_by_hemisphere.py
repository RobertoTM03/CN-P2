import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark. context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.dynamicframe import DynamicFrame
from pyspark.sql.functions import col, sum as spark_sum, avg, count, max as spark_max, min as spark_min

args = getResolvedOptions(sys.argv, ['JOB_NAME', 'database', 'table_name', 'output_path'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Leer datos del catálogo
datasource = glueContext.create_dynamic_frame.from_catalog(
    database=args['database'], 
    table_name=args['table_name'], 
    transformation_ctx="datasource"
)
df = datasource.toDF()

# Agrupar por hemisferio y clase
hemisphere_agg = df. groupBy("calc_hemisphere").agg(
    count("*").alias("total_meteoritos"),
    spark_sum("mass").alias("masa_total_g"),
    avg("mass").alias("masa_promedio_g"),
    spark_max("mass").alias("masa_maxima_g"),
    spark_min("mass").alias("masa_minima_g"),
    avg("lat").alias("latitud_promedio"),
    avg("lon").alias("longitud_promedio")
).orderBy("calc_hemisphere", col("total_meteoritos").desc())

# Repartir para optimizar escritura
hemisphere_agg = hemisphere_agg.repartition("calc_hemisphere")

# Convertir a DynamicFrame
output_dyf = DynamicFrame.fromDF(hemisphere_agg, glueContext, "output_dyf")

# Escribir resultado particionado
glueContext.write_dynamic_frame.from_options(
    frame=output_dyf,
    connection_type="s3",
    connection_options={
        "path": args['output_path'],
        "partitionKeys": ["calc_hemisphere"]
    },
    format="parquet",
    format_options={"compression": "snappy"},
    transformation_ctx="datasink"
)

job.commit()