# Databricks notebook source
# MAGIC %run "./05_transform"

# COMMAND ----------

# MAGIC %run "./06_extractor"

# COMMAND ----------

# MAGIC %run "./07_loader"

# COMMAND ----------

class FirstWorkFlow:
    """
    ETL pipeline to generate the data fro all customers who have bought Airpods just after buying iPhone.
    """
    def __init__(self):
        pass
        
    def runner(self):
        # Step 1: Extract all required data from different sources
        input_df = AirpodsAfterIphoneExtractor().extract()

        # Step 2: Implement the Transformation logic
        # Customers who have boght Airpods after buying iPhone
        firstTransform = AirpodsAfterIphoneTransformer().transform(
            input_df
        )

        # Step 3: Load all required data to different sink
        loader = AirPodsAfterIphoneLoader(firstTransform)
        loader.sink()


# COMMAND ----------

class SecondWorkFlow:
    """
    ETL pipeline to generate the data fro all customers who have bought only iPhone and Customers.
    """
    def __init__(self):
        pass
        
    def runner(self):
        # Step 1: Extract all required data from different sources
        input_df = AirpodsAfterIphoneExtractor().extract()

        # Step 2: Implement the Transformation logic
        # Customers who have boght Airpods after buying iPhone
        onlyAirpodsAndIphoneDF = OnlyAirpodsAndIphone().transform(
            input_df
        )

        # Step 3: Load all required data to different sink
        loader = OnlyAirpodsAndIphoneLoader(onlyAirpodsAndIphoneDF)
        loader.sink()


# COMMAND ----------

class WorklowRunner:
    def __init__(self, name):
        self.name = name

    def runner(self):
        if self.name == "firstWorkFlow":
            firstWorkFlow = FirstWorkFlow().runner()
        elif self.name == "secondWorkFlow":
            secondWorkFlow = SecondWorkFlow().runner()
        else:
            print("Please enter the correct name of the workflow {self.name}")

name = "secondWorkFlow"

workFlowrunner = WorklowRunner(name).runner()