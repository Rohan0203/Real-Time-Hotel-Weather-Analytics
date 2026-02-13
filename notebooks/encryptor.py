from pyspark.sql.functions import *
from pyspark.sql.types import *

key = "ThisIsA32ByteKeyForAESEncryption"

def encrypt_columns(df, columns_to_encrypt):
    """
    Encrypts specified columns in a DataFrame using AES encryption
    """
    result_df = df
        
    for column_name in columns_to_encrypt:
        if column_name in df.columns:
            # Convert to string, encrypt with AES, and encode to base64
            result_df = result_df.withColumn(
                f"{column_name}_temp", 
                expr(f"base64(aes_encrypt(cast({column_name} as string), '{key}'))")
            )
            # Replace original column with encrypted version
            result_df = result_df.drop(column_name).withColumnRenamed(f"{column_name}_temp", column_name)
        else:
            print(f"Warning: Column '{column_name}' not found in DataFrame")
           
    return result_df
    
def decrypt_columns(df, columns_to_decrypt):
    """
    Decrypts specified columns in a DataFrame that were encrypted using AES
    """
    result_df = df
    
    for column_name in columns_to_decrypt:
        if column_name in df.columns:
            # Decode from base64, decrypt with AES, and cast to string
            result_df = result_df.withColumn(
                f"{column_name}_temp", 
                expr(f"cast(aes_decrypt(unbase64({column_name}), '{key}') as string)")
            )
            # Replace encrypted column with decrypted version
            result_df = result_df.drop(column_name).withColumnRenamed(f"{column_name}_temp", column_name)
        else:
            print(f"Warning: Column '{column_name}' not found in DataFrame")
        
    return result_df