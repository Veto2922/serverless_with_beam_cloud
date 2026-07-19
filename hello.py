import requests
import json 

beam_token = ""


def send_request_to_api(url , headers:dict , data : dict):
    try :
        response = requests.post(url , headers=headers , data=json.dumps(data))
        print("Response Status Code: ", response.status_code)

        if response.status_code == 200:
            print("Response Body: ", response.text)
        else :
            print("Error: ", response.text)
            
    except Exception as e:
        print("Request Failed: ", e)    
    

headers = {"Connection": "keep-alive",
            "content-type": "application/json",
            "Authorization":f"Bearer {beam_token}"
}

# call the function 
send_request_to_api("https://api.beam.cloud/v1/tasks" , headers  , {"task": "task_parse_files"})
    