from faker import Faker
import random
import pandas as pd
import requests as r 
import random
import time

fake = Faker()

NGINX_URL = 'http://nginx/api/log'
HEADERS = {
    'content-type': 'application/json'
}


def streaming_create_log():

    logs_data = {
    'user_id': fake.uuid4(),
    'ip_address': fake.ipv4(),
    'request_path': fake.uri_path(),
    'status_code': random.choice([200, 400, 500]),
    'timestamp': fake.iso8601()
    }

    payload = {
        "records": [
            {
            "value": logs_data
            }
        ]
    }

    r.post(NGINX_URL, json = payload)

if __name__ == "__main__":
    while True:
        streaming_create_log()
        time.sleep(1)

# batch
# def batch_create_log(row_cnt = 100):
#     records_list = []
#     for _ in range(row_cnt):
#         logs_data = {
#             'user_id': fake.uuid4(),
#             'ip_address': fake.ipv4(),
#             'request_path': fake.uri_path(),
#             'status_code': random.choice([200, 400, 500]),
#             'timestamp': fake.iso8601()
#         }

#         records_list.append({"value:":logs_data})
#     payload = {
#         "records": records_list
#     }
    
#     r.post(NGINX_URL, json = payload)

#     print(f"{row_cnt}complete")
    
# if __name__ == "__main__":
#     batch_create_log(100)