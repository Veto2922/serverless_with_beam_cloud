from supabase import create_client , Client
import json
import os

import boto3

def get_supabase_client(url : str , key : str) -> Client:
    """
    Create a Supabase client
    """
    client: Client = create_client(supabase_url = url , supabase_key =  key)
    return client
    


def get_file_record_from_supabase(supabase_client:Client , file_id:int ) -> dict:
    """
    Get a file record from Supabase
    """
    result = supabase_client.table("files").select("*").eq("file_id" , file_id).execute()

    if not result.data:
        print("File not found")
        return None

    return result.data[0]




def update_file_record_in_supabase(supabase_client:Client , file_id:int , status:str , result:dict):
    """
    Update a file record in Supabase
    """
    result = supabase_client.table("gan_test").update({"status" : status , "result" : json.dumps(result)}).eq("file_id" , file_id).execute()
    return result.data[0]


def get_s3_client(s3_url:str , s3_access_key:str , s3_secret_key:str , s3_region:str , s3_bucket:str) -> boto3.client:
    """
    Get a S3 client
    """
    client = boto3.client(
        service_name="s3" , 
        endpoint_url=s3_url , 
        aws_access_key_id=s3_access_key , 
        aws_secret_access_key=s3_secret_key , 
        region_name=s3_region
    )
    return client


def download_file_from_s3(s3_client:boto3.client , bucket_name:str , file_key:str, download_dir: str , force_download: bool = False):

    """
    Get a S3 object
    """
    download_path = os.path.join(download_dir , os.path.basename(file_key))
    
    if os.path.exists(download_path) and not force_download:
        print("File already exists , skipping download")
        return download_path
    
    os.makedirs(os.path.dirname(download_path) , exist_ok=True)


    try:
        s3_client.download_file(bucket_name , file_key , download_path)
        print("File downloaded successfully")
        return download_path
    except Exception as e:
        print("Error downloading file" , e)
        return None