# Databricks notebook source
# MAGIC %run "./02_loader_factory"

# COMMAND ----------

class AbstractLoader:
    def __init__(self, transformedDF):
        self.transformedDF = transformedDF

    def sink(self):
        pass

class AirPodsAfterIphoneLoader(AbstractLoader):
    def sink(self):
        get_sink_source(
            sink_type="dbfs",
            df=self.transformedDF,
            # path="apachespark_e2e.landing.customer_delta_table_persist",
            path="/Volumes/apachespark_e2e/landing/datas/output/AirPodsAfterIphone",
            method="overwrite"
        ).load_data_frame()

class OnlyAirpodsAndIphoneLoader(AbstractLoader):
    def sink(self):
        params = {
            "partitionByColumns" : ["location"]
        }
        get_sink_source(
            sink_type="dbfs_with_partition",
            df=self.transformedDF,
            #path="apachespark_e2e.landing.customer_delta_table_persist",
            path="/Volumes/apachespark_e2e/landing/datas/output/AirPodsOnlyIphone",
            method="overwrite",
            params=params
        ).load_data_frame()

        get_sink_source(
            sink_type="delta",
            df=self.transformedDF,
            #path="apachespark_e2e.landing.customer_delta_table_persist",
            path="apachespark_e2e.landing.onlyAirPodsAndIphone",
            method="overwrite"
        ).load_data_frame()