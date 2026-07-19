from requests import request
import os 
import traceback
from beam import task_queue , Image , Volume, endpoint
from pydantic import BaseModel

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
            "supabase"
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
        "DC_SUPABASE_SECRET",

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

    print(request.file_id)

    return True


    