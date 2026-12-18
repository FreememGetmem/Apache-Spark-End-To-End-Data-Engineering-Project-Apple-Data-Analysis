# Databricks notebook source
class DataSource:
    """
    Abstract class for data sources
    """
    def __init__(self, path):
        self.path = path

    def get_data_frame(self):
        """
        Abstract method, Function will be defined in sub classes
        """

        raise ValueError("Not implemented")

class CSVDataSource(DataSource):
    """
    Class for CSV data source
    """
    def get_data_frame(self):
        return (
            spark.
            read.
            format("csv").
            option("header", True).
            load(self.path)
        )

class ParquetDataSource(DataSource):
    """
    Class for Parquet data source
    """
    def get_data_frame(self):
        return (
            spark.
            read.
            format("parquet").
            load(self.path)
        )

class ORCDataSource(DataSource):
    """
    Class for Parquet data source
    """
    def get_data_frame(self):
        return (
            spark.
            read.
            format("orc").
            load(self.path)
        )

class DeltaDataSource(DataSource):
    """
    Class for Parquet data source
    """
    def get_data_frame(self):
        table_name = self.path
        return (
            spark.
            read.
            table(table_name)
            # format("delta").
            # load(self.path)
        )

def get_data_source(data_type, file_path):
    if data_type == "csv":
        return CSVDataSource(file_path)
    elif data_type == "parquet":
        return ParquetDataSource(file_path)
    elif data_type == "orc":
        return ORCDataSource(file_path)
    elif data_type == "delta":
        return DeltaDataSource(file_path)
    else:
        raise ValueError("Invalid data type: {data_type}")