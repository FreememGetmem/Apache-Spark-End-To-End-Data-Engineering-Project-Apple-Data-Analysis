# Databricks notebook source
from pyspark.sql.window import Window
from pyspark.sql.functions import lead, col, broadcast, collect_set, size, array_contains

class Transformer:
    def __init__(self):
        pass
    def transform(self, input_df):
        pass

class AirpodsAfterIphoneTransformer(Transformer):
    def transform(self, input_df):
        transactionInputDF = input_df.get("transactionInputDF")

        windowSpec = Window.partitionBy("customer_id").orderBy("transaction_date")  
        transformedDF = transactionInputDF.withColumn(
            "next_product_name",
            lead("product_name").over(windowSpec)
        )
        display(transformedDF)

        filteredDF = transformedDF.filter(
            (col("product_name") == 'iPhone') & (col("next_product_name") == 'AirPods')
        )
        filteredDF = filteredDF.orderBy("customer_id", "transaction_date", "product_name")
        display(filteredDF)

        customerInputDF = input_df.get("customerInputDF")

        joinDF = customerInputDF.join(
            broadcast(filteredDF),
            "customer_id"
        )

        display(joinDF)
        return joinDF.select("customer_id", "customer_name","location")
    
class OnlyAirpodsAndIphone(Transformer):
    def transform(self, input_df):
        """
        Customer who have bought only iPhone and Airpods nothing else
        """
        transactionInputDF = input_df.get("transactionInputDF")
        
        transformedDF = transactionInputDF.groupBy("customer_id").agg(
            collect_set("product_name").alias("products")
        )

        print("Groupe DF")
        display(transformedDF)
        filteredDF = transformedDF.filter(
            (array_contains(col("products"), "iPhone")) &
            (array_contains(col("products"), "AirPods")) &
            (size(col("products")) == 2)
        )
        print("Only AirPods and iPhone")
        display(filteredDF)

        customerInputDF = input_df.get("customerInputDF")

        joinDF = customerInputDF.join(
            broadcast(filteredDF),
            "customer_id"
        )
        print("JOINED DF")
        display(joinDF)

        return joinDF.select(
            "customer_id",
            "customer_name",
            "location"
        )