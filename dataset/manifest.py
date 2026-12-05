import json
import os
from html import escape
from urllib.parse import quote, urlsplit


def _chunk_urls(context, num_chunks, extension):
    bucket = context["results_bucket_name"]
    job_id = context["job_id"]
    endpoint = os.environ.get("DATASET_MANIFEST_ENDPOINT")
    if endpoint:
        try:
            parsed = urlsplit(endpoint)
            port = parsed.port
        except ValueError:
            raise ValueError("Invalid manifest endpoint") from None
        if (parsed.scheme not in ("http", "https") or not parsed.hostname or port == 0
                or "\\" in endpoint or any(char.isspace() for char in endpoint)
                or parsed.username is not None or parsed.password is not None
                or parsed.query or parsed.fragment):
            raise ValueError("Invalid manifest endpoint")
        base = parsed.geturl().rstrip("/")
        prefix = f"{base}/{quote(bucket, safe='')}/{quote(job_id)}/"
    else:
        prefix = f"https://{bucket}.s3.us-east-1.amazonaws.com/{job_id}/"

    return [f"{prefix}chunk_{index}.{extension}" for index in range(num_chunks)]


def build_json_manifest(s3_client, context, num_chunks, extension):

    job_id = context["job_id"]

    # Create a JSON object with the job ID and the list of chunks 
    # as URLs to the S3 objects
    manifest = {
        "context": context,
        "chunks": _chunk_urls(context, num_chunks, extension)
    }

    # upload the manifest to S3 into the job_id directory:
    manifest_key = f'{job_id}/manifest.json'
    s3_client.put_object(Bucket=context["results_bucket_name"], Key=manifest_key, Body=json.dumps(manifest))


    return manifest_key

def build_html_manifest(s3_client, context, num_chunks, extension):

    job_id = context["job_id"]

    # Create an HMTL string with a list of files
    html = "<!doctype html><html dir=\"ltr\" lang=\"en\"><head><title>Job Manifest</title></head><body><h1>Job Manifest</h1>"

    # For each key in context, create a row in the table
    html += "<p>Configuration:</p>"
    html += "<table>"

    for key, value in context.items():
        html += f"<tr><td>{key}</td><td>{value}</td></tr>"
    
    html += "</table>\n"

    html += "<ul>"
    for url in _chunk_urls(context, num_chunks, extension):
        link = escape(url)
        html += f'<li><a href="{link}">{link}</a></li>'

    html += "</ul></body></html>"

    # upload the manifest to S3 into the job_id directory
    manifest_key = f'{job_id}/index.html'
    s3_client.put_object(Bucket=context["results_bucket_name"], Key=manifest_key, Body=html)

    return manifest_key
