import boto3
from requests import request
import os 
import traceback
from beam import task_queue , Image , Volume, endpoint
from pydantic import BaseModel

from helpers import (
    get_supabase_client , 
    get_file_record_from_supabase, 
    get_s3_client , 
    download_file_from_s3,
    setup_docling,
    extract_markdown_from_file
)

DOWNLOAD_PATH = "/downloads"
DOCLING_DOWNLOAD_PATH = "/root/.cache"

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
            "boto3==1.34.34",
            "docling-slim[standard]>=2.113.0",
            "docling>=2.113.0",
            "huggingface_hub[hf_xet]"
        ],
        commands=["apt-get update && apt-get install -y libgl1"]
    ),
    on_start=setup_docling,
    # gpu="T4",
    memory=400,
    cpu=1,
    volumes=[
        Volume(name="download_volumes", mount_path=DOWNLOAD_PATH),
        Volume(name="docling_cache", mount_path=DOCLING_DOWNLOAD_PATH)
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
    
    docling_client , download_path = context.on_start_value
    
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

    file_name = os.path.basename(file_raw_s3_path)
    

    download_file_path = download_file_from_s3(
        s3_client=s3_client , 
        bucket_name=DC_S3_BUCKET , 
        file_key=file_key , 
        download_dir=DOWNLOAD_PATH , 
        force_download=request.force_download
    )

    print(f"download_file_path : {download_file_path}")

    if request.page_from and request.page_to:
        page_range = (request.page_from , request.page_to)
    else:
        page_range = None
    
    markdown_path , artifact_path = extract_markdown_from_file(
            docling_client = docling_client ,
            file_path = download_file_path ,
            file_name = file_name ,
            page_range = page_range ,
            cache_path = DOCLING_DOWNLOAD_PATH
        )

    print("markdown_path" , markdown_path)
    print("artifact_path" , artifact_path)

    md_s3_file_path = file_raw_s3_path.replace(file_name , f"{file_name}.md")

    s3_client.upload_file(
        Bucket=DC_S3_BUCKET ,
        Key=md_s3_file_path.replace(f"{DC_S3_BUCKET}/" , "").strip() ,
        Filename=markdown_path
    )

    artifacts_path = str(artifact_path) if artifact_path else None
    artifacts_s3_path = None

    if artifacts_path and len(artifacts_path):
        artifacts_s3_path = file_raw_s3_path.replace(file_name, f"{file_name}_artifacts")
        artifacts_s3_directory = artifacts_s3_path.replace(f"{DC_S3_BUCKET}/", "").strip()

        for root, dirs, files in os.walk(artifacts_path):
            for file in files:
                local_file_path = os.path.join(root, file)
                relative_path = os.path.relpath(local_file_path, artifacts_path)
                s3_file_path = os.path.join(artifacts_s3_directory, relative_path).replace("\\", "/")

                s3_client.upload_file(local_file_path, DC_S3_BUCKET, s3_file_path)
                print(f"Uploaded {local_file_path} to s3://{DC_S3_BUCKET}/{s3_file_path}")

    return {
        "md_s3_file_path" : md_s3_file_path,
        "artifacts_s3_path" : artifacts_s3_path
    }


    