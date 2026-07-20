from supabase import create_client , Client
import json
import os
from pathlib import Path

import boto3

from docling.datamodel.base_models import InputFormat
from docling.datamodel.pipeline_options import PdfPipelineOptions
from docling.document_converter import DocumentConverter, PdfFormatOption
from docling.utils.model_downloader import download_models
from docling_core.types.doc import ImageRefMode


def setup_docling():

    download_path = download_models(
        progress= True,
        with_smoldocling=True,
        with_smolvlm=True
    )

    IMAGE_RESOULTION_SCALE = 2.0

    pipeline_options = PdfPipelineOptions()
    pipeline_options.images_scale = IMAGE_RESOULTION_SCALE
    pipeline_options.generate_page_images = True
    
    docling_client = DocumentConverter(
        format_options={
            InputFormat.PDF: PdfFormatOption(pipeline_options=pipeline_options)
        }
        )
    
    
    return docling_client , download_path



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


def extract_markdown_from_file(
    docling_client : DocumentConverter ,
    file_path:str ,
    file_name:str, 
    page_range:tuple = None,
    cache_path:str = "/cached_models",
    ):
    
    file_name_without_ext = os.path.splitext(file_name)[0]
    local_dir_path = os.path.join(cache_path , file_name_without_ext)
    os.makedirs(local_dir_path , exist_ok=True)
    
    if page_range:
        doc_content = docling_client.convert(
            file_path ,
            page_range=page_range
        )
    else:
        doc_content = docling_client.convert(file_path)
    
    md_file_path = os.path.join(local_dir_path , f"{file_name_without_ext}.md")

    markdown_content = doc_content.document.save_as_markdown(md_file_path , image_mode=ImageRefMode.REFERENCED)


    md_path = Path(md_file_path)
    artifact_dir = md_path.parent / f"{md_path.stem}_artifacts"
    
    if not artifact_dir.exists():
        print(f"Artifacts not found , saving artifacts to {artifact_dir}")
        artifact_dir = None
    

    print("markdown_content : " , markdown_content)

    return md_file_path , artifact_dir