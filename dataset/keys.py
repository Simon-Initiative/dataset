import boto3 
import pandas as pd
import io
import datetime
import re
import json
import os
import time

# This lists matching keys, driven from an S3 inventory bucket. The data in this bucket
# is generated once a day by AWS and contains a list of all keys in the source bucket, stored
# in a collection of Parquet files.  We have to first read a manifest.json file to get the list
# of Parquet files, then read each Parquet file to get the list of keys, and filter them based on
# the section IDs and action. 
def list_keys_from_inventory(section_ids, action, inventoried_bucket_name, bucket_name): 
   
    s3_client = boto3.client('s3')
    
    try:        
        # Read the JSON contents of the most recent inventory manifest file
        manifest_json = get_most_recent_manifest(inventoried_bucket_name, bucket_name)

        if manifest_json is None:
            raise FileNotFoundError("No inventory manifest found in the last two days")

        # Iterate over the Parquet files in the manifest, fetching and reading each one
        # to get the list of keys, and filtering them based on the section IDs and action
        all = []
        for i in range(len(manifest_json["files"])):
            key = manifest_json["files"][i]["key"]
            results = fetch_parquet(section_ids, action, s3_client, bucket_name, key)
            all.extend(results)
            
        return all
        
    except FileNotFoundError:
        # Bubble up so the job fails loudly instead of silently returning no data
        raise
    except Exception as e:
        print(e)
        return []
    
# This function will return the most recent manifest file from the inventory bucket
# It first looks for yesterday's manifest, and if that does not exist, looks for the day prior.
#
# The time lag is due to the fact that the inventory files in AWS are generated once a day.
def get_most_recent_manifest(inventoried_bucket_name, bucket_name):
    
    attempted_keys = []
    for i in range(1, 3):  # yesterday, then two days ago
        day = (datetime.datetime.utcnow() - datetime.timedelta(days=i)).strftime('%Y-%m-%dT01-00Z')
        manifest_key = f'{inventoried_bucket_name}/{bucket_name}/{day}/manifest.json'
        attempted_keys.append(manifest_key)
        
        try:
            s3_client = boto3.client('s3')
            response = s3_client.get_object(Bucket=bucket_name, Key=manifest_key)
            manifest_content = response['Body'].read().decode('utf-8')

            return json.loads(manifest_content)
        
        except Exception as e:
            print(e)
            continue
    
    raise FileNotFoundError(f"No inventory manifest found for keys: {attempted_keys}")
    
    
def fetch_parquet(section_ids, action, s3_client, bucket_name, key):
    
    response = s3_client.get_object(Bucket=bucket_name, Key=key)
    
    # Read the Parquet file content
    parquet_file_content = response['Body'].read()

    # Use Pandas to read the Parquet file content
    parquet_buffer = io.BytesIO(parquet_file_content)
    df = pd.read_parquet(parquet_buffer)

    key_values = df['key'].tolist()

    # Create the regex pattern to match the desired keys
    section_pattern = '|'.join(map(lambda x: re.escape(str(x)), section_ids))
    pattern = rf'section/({section_pattern})/{action}/'

    # Filter the DataFrame
    filtered_df = df[df['key'].str.contains(pattern)]
    key_values = filtered_df['key'].tolist()

    return key_values

def discover_keys(section_ids, action, source_bucket, inventory_bucket):
    """Return event keys using the configured discovery mode."""
    mode = os.environ.get("DATASET_KEY_DISCOVERY", "inventory")
    if mode == "inventory":
        return list_keys_from_inventory(section_ids, action, source_bucket, inventory_bucket)
    if mode != "direct":
        raise ValueError("DATASET_KEY_DISCOVERY must be inventory or direct")

    files = []
    for section_id in section_ids:
        files.extend(list_keys(source_bucket, section_id, action))
    return files


def list_keys(bucket_name, section_id, action):
    """List one section and category in S3 page order."""
    started_at = time.monotonic()
    s3_client = boto3.client('s3')
    request = {"Bucket": bucket_name, "Prefix": f"section/{section_id}/{action}/"}
    files = []
    selected_bytes = 0
    pages = 0

    while True:
        response = s3_client.list_objects_v2(**request)
        pages += 1
        for obj in response.get("Contents", []):
            files.append(obj["Key"])
            selected_bytes += obj["Size"]

        if not response.get("IsTruncated"):
            break

        next_token = response.get("NextContinuationToken")
        if not next_token or next_token == request.get("ContinuationToken"):
            raise RuntimeError("S3 listing returned an invalid continuation token")
        request["ContinuationToken"] = next_token

    elapsed_seconds = time.monotonic() - started_at
    print(
        f"Direct discovery category={action} pages={pages} "
        f"selected_count={len(files)} selected_bytes={selected_bytes} "
        f"elapsed_seconds={elapsed_seconds:.3f}"
    )
    return files
