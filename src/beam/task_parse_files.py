from requests import request
import os 
import traceback
from beam import task_queue , Image , Volume, endpoint
from pydantic import BaseModel

from helpers import get_supabase_client , get_file_record_from_supabase, get_s3_client , download_file_from_s3

DOWNLOAD_PATH = "/downloads"

class FileExtractionTask(BaseModel):
    file_id:int = None
    page_from:int=None
    page_to:int=None
    force_download:bool=False
    


@task_queue(
    name = "task_parse_files" , 
    image=Image(
        python_packages=[
            "supabase",
            "websockets>=13.0",
            "boto3==1.34.34"
        ]
    ),
    # gpu="T4",
    memory=100,
    cpu=1,
    volumes=[
        Volume(name="download_volumes", mount_path=DOWNLOAD_PATH)
    ],
    secrets=[
        "DC_SUPABASE_URL",
        "DC_SUPABASE_KEY",

        "DC_S3_URL",
        "DC_S3_BUCKET",
        "DC_S3_REGION",
        "DC_S3_ACCESS_KEY",
        "DC_S3_SECRET_KEY"
    ],
    timeout=180,
)

def beam_task(context, **input_data):

    request = FileExtractionTask(**input_data)
    print("DC_SUPABASE_URL : " , os.environ.get("DC_SUPABASE_URL"))
    print("DC_SUPABASE_KEY : " , os.environ.get("DC_SUPABASE_KEY"))
    print("DC_S3_URL : " , os.environ.get("DC_S3_URL"))
    print("DC_S3_BUCKET : " , os.environ.get("DC_S3_BUCKET"))
    print("DC_S3_REGION : " , os.environ.get("DC_S3_REGION"))
    print("DC_S3_ACCESS_KEY : " , os.environ.get("DC_S3_ACCESS_KEY"))
    print("DC_S3_SECRET_KEY : " , os.environ.get("DC_S3_SECRET_KEY"))

    DC_SUPABASE_URL = os.environ.get("DC_SUPABASE_URL")
    DC_SUPABASE_KEY = os.environ.get("DC_SUPABASE_KEY")
    DC_S3_URL = os.environ.get("DC_S3_URL")
    DC_S3_BUCKET = os.environ.get("DC_S3_BUCKET")
    DC_S3_REGION = os.environ.get("DC_S3_REGION")
    DC_S3_ACCESS_KEY = os.environ.get("DC_S3_ACCESS_KEY")
    DC_S3_SECRET_KEY = os.environ.get("DC_S3_SECRET_KEY")
    
    supabase_client = get_supabase_client(url = DC_SUPABASE_URL , key = DC_SUPABASE_KEY)
    
    s3_client = get_s3_client(
        s3_url=DC_S3_URL , 
        s3_access_key=DC_S3_ACCESS_KEY , 
        s3_secret_key=DC_S3_SECRET_KEY , 
        s3_region=DC_S3_REGION , 
        s3_bucket=DC_S3_BUCKET
    )


    file_record = get_file_record_from_supabase(supabase_client , request.file_id)

    if not file_record.get("file_raw_s3_path" , None):
        raise ValueError(f"file_raw_s3_path not found in request.file_id={request.file_id}")
    

    file_raw_s3_path  = file_record["file_raw_s3_path"]
    file_key = file_raw_s3_path.replace(f"{DC_S3_BUCKET}/" , "").strip()
    print("file_key" , file_key)

    download_file_path = download_file_from_s3(
        s3_client=s3_client , 
        bucket_name=DC_S3_BUCKET , 
        file_key=file_key , 
        download_dir=DOWNLOAD_PATH , 
        force_download=request.force_download
    )

    print(f"download_file_path : {download_file_path}")

    return True


    