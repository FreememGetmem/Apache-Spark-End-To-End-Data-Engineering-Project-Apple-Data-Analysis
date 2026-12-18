# Databricks notebook source
# MAGIC %run "./01_reader_factory"

# COMMAND ----------

class Extractor:
    """
    Extractor class for extracting data from various sources.
    """
    def __init__(self):
        pass

    def extract(self):
        pass

class AirpodsAfterIphoneExtractor(Extractor):
    
    def extract(self):
        """
        Implement the steps for extracting or reading the data
        """
        transactionInputDF = get_data_source(
            data_type="csv", 
            file_path="/Volumes/apachespark_e2e/landing/datas/Transaction_Updated.csv"
        ).get_data_frame()

        #transactionInputDF.orderBy("customer_id", "transaction_date").show()

        customerInputDF = get_data_source(
            data_type="delta", 
            file_path="apachespark_e2e.landing.customer_delta_table_persist"
        ).get_data_frame()

        #display(customerInputDF)

        input_df = {
            "transactionInputDF" : transactionInputDF,
            "customerInputDF" : customerInputDF
        }
        
        return input_df