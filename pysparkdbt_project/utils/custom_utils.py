from typing import List
from pyspark.sql.functions import* 
from pyspark.sql.types import*
from pyspark.sql.window import Window
from pyspark.sql import DataFrame
from delta.tables import DeltaTable

class transformations:
    def dedup(self,df:DataFrame,dedup_cols:List,cdc:str):

        df = df.withColumn('dedupkey', concat(*dedup_cols))
        df = df.withColumn('dedupCounts', row_number().over(Window.partitionBy('dedupkey').orderBy(desc(cdc))))
        df = df.filter(col('dedupCounts')==1)
        df = df.drop('dedupkey', 'dedupCounts')

        return df
    
    def process_timestamp(self,df):

        df = df.withColumn('process_timestamp', current_timestamp())
        
        return df
    
    def upsert(self,df,key_cols,table,cdc):
        merge_condition = ' AND '.join([f'src.{k} = trg.{k}' for k in key_cols])
        dlt_obj = DeltaTable.forName(df.sparkSession,f'pysparkdbt.silver_layer.{table}')
        dlt_obj.alias('trg').merge(df.alias('src'),merge_condition)\
            .whenMatchedUpdateAll(condition=f'src.{cdc} >= trg.{cdc}')\
            .whenNotMatchedInsertAll()\
            .execute()
        
        return 1