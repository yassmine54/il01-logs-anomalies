from pyspark.sql import SparkSession
s=SparkSession.builder.appName('il01-smoke').getOrCreate()
print('Spark',s.version,'Hadoop',s._jvm.org.apache.hadoop.util.VersionInfo.getVersion())
s.range(3).write.mode('overwrite').parquet('s3a://lake/dev/smoke/parquet')
assert s.read.parquet('s3a://lake/dev/smoke/parquet').count()==3
print('Spark/S3A smoke OK; Hudi still needs its own test')
s.stop()
