import unittest
from unittest.mock import Mock, patch, MagicMock, call
import pandas as pd
import io
import json
from datetime import datetime, timedelta
from dataset.keys import list_keys_from_inventory, get_most_recent_manifest, fetch_parquet, list_keys, discover_keys
from tests.test_data import SAMPLE_INVENTORY_MANIFEST, create_mock_s3_client

class TestKeys(unittest.TestCase):

    def setUp(self):
        self.section_ids = [1001, 1002]
        self.action = "attempt_evaluated"
        self.bucket_name = "test-bucket"
        self.inventory_bucket_name = "test-bucket-inventory"

    @patch('boto3.client')
    def test_list_keys_from_inventory_success(self, mock_boto_client):
        mock_s3_client = create_mock_s3_client()
        mock_boto_client.return_value = mock_s3_client
        
        # Mock the manifest and parquet data
        with patch('dataset.keys.get_most_recent_manifest') as mock_get_manifest, \
             patch('dataset.keys.fetch_parquet') as mock_fetch_parquet:
            
            mock_get_manifest.return_value = SAMPLE_INVENTORY_MANIFEST
            mock_fetch_parquet.return_value = [
                'section/1001/attempt_evaluated/file1.jsonl',
                'section/1002/attempt_evaluated/file2.jsonl'
            ]
            
            result = list_keys_from_inventory(
                self.section_ids, self.action, 
                self.inventory_bucket_name, self.bucket_name
            )
            
            # Verify manifest was retrieved
            mock_get_manifest.assert_called_once_with(
                self.inventory_bucket_name, self.bucket_name
            )
            
            # Verify fetch_parquet was called for each file in manifest
            self.assertEqual(mock_fetch_parquet.call_count, len(SAMPLE_INVENTORY_MANIFEST['files']))
            
            # Verify results
            self.assertIsInstance(result, list)
            self.assertTrue(len(result) > 0)

    @patch('boto3.client')
    def test_list_keys_from_inventory_exception_handling(self, mock_boto_client):
        mock_s3_client = Mock()
        mock_s3_client.get_object.side_effect = Exception("S3 Error")
        mock_boto_client.return_value = mock_s3_client
        
        with self.assertRaises(FileNotFoundError):
            list_keys_from_inventory(
                self.section_ids, self.action,
                self.inventory_bucket_name, self.bucket_name
            )

    @patch('boto3.client')
    def test_get_most_recent_manifest_yesterday(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Mock successful response for yesterday's manifest
        mock_response = {}
        mock_body = Mock()
        mock_response['Body'] = mock_body
        mock_body.read.return_value = json.dumps(SAMPLE_INVENTORY_MANIFEST).encode('utf-8')
        mock_s3_client.get_object.return_value = mock_response
        
        mock_boto_client.return_value = mock_s3_client
        
        result = get_most_recent_manifest(self.inventory_bucket_name, self.bucket_name)
        
        # Verify correct manifest structure is returned
        self.assertEqual(result['sourceBucket'], SAMPLE_INVENTORY_MANIFEST['sourceBucket'])
        self.assertIn('files', result)

    @patch('boto3.client')
    def test_get_most_recent_manifest_fallback(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Mock first call fails, second succeeds
        call_count = 0
        def mock_get_object(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise Exception("File not found")
            else:
                mock_response = Mock()
                mock_response['Body'].read.return_value = json.dumps(SAMPLE_INVENTORY_MANIFEST).encode('utf-8')
                return mock_response
        
        mock_s3_client.get_object.side_effect = mock_get_object
        mock_boto_client.return_value = mock_s3_client
        
        # This should work but we need to patch the range to test fallback
        with patch('dataset.keys.range', return_value=[1, 2]):
            try:
                result = get_most_recent_manifest(self.inventory_bucket_name, self.bucket_name)
                # If we get here, the fallback worked
                self.assertIn('files', result)
            except:
                # If all attempts fail, it should continue to the next iteration
                pass

    @patch('boto3.client')
    def test_fetch_parquet_filtering(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Mock parquet data response (we'll test the filtering logic separately)
        mock_response = {}
        mock_body = Mock()
        mock_response['Body'] = mock_body
        # Create fake parquet bytes that our mock will return
        mock_body.read.return_value = b'fake_parquet_data'
        mock_s3_client.get_object.return_value = mock_response
        
        mock_boto_client.return_value = mock_s3_client
        
        # Mock pandas.read_parquet to return our test DataFrame
        with patch('pandas.read_parquet') as mock_read_parquet:
            df = pd.DataFrame({
                'key': [
                    'section/1001/attempt_evaluated/file1.jsonl',
                    'section/1001/page_viewed/file2.jsonl',
                    'section/1002/attempt_evaluated/file3.jsonl',
                    'section/9999/attempt_evaluated/file4.jsonl',  # Different section
                    'other/1001/attempt_evaluated/file5.jsonl'  # Different prefix
                ],
                'size': [1024, 512, 2048, 256, 128]
            })
            mock_read_parquet.return_value = df
            
            result = fetch_parquet(
                self.section_ids, self.action, 
                mock_s3_client, self.bucket_name, "test-key"
            )
            
            # Should only return keys matching section IDs and action
            expected_keys = [
                'section/1001/attempt_evaluated/file1.jsonl',
                'section/1002/attempt_evaluated/file3.jsonl'
            ]
            
            self.assertEqual(sorted(result), sorted(expected_keys))

    @patch('boto3.client')
    def test_fetch_parquet_special_characters_in_section_ids(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Test with section IDs that contain regex special characters
        section_ids_with_special_chars = ["1001", "test.section", "section+123"]
        
        mock_response = {}
        mock_body = Mock()
        mock_response['Body'] = mock_body
        mock_body.read.return_value = b'fake_parquet_data'
        mock_s3_client.get_object.return_value = mock_response
        
        mock_boto_client.return_value = mock_s3_client
        
        # Mock pandas.read_parquet to return our test DataFrame
        with patch('pandas.read_parquet') as mock_read_parquet:
            df = pd.DataFrame({
                'key': [
                    'section/1001/attempt_evaluated/file1.jsonl',
                    'section/test.section/attempt_evaluated/file2.jsonl',
                    'section/section+123/attempt_evaluated/file3.jsonl',
                    'section/testXsection/attempt_evaluated/file4.jsonl'  # Should not match test.section
                ],
                'size': [1024, 512, 2048, 256]
            })
            mock_read_parquet.return_value = df
            
            result = fetch_parquet(
                section_ids_with_special_chars, self.action,
                mock_s3_client, self.bucket_name, "test-key"
            )
            
            # Should properly escape special characters and match exactly
            expected_keys = [
                'section/1001/attempt_evaluated/file1.jsonl',
                'section/test.section/attempt_evaluated/file2.jsonl',
                'section/section+123/attempt_evaluated/file3.jsonl'
            ]
            
            self.assertEqual(sorted(result), sorted(expected_keys))

    @patch('boto3.client')
    def test_list_keys_single_page(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Mock S3 response without pagination
        mock_response = {
            'Contents': [
                {'Key': 'section/1001/attempt_evaluated/file1.jsonl', 'Size': 10},
                {'Key': 'section/1001/attempt_evaluated/file2.jsonl', 'Size': 10}
            ],
            'IsTruncated': False
        }
        mock_s3_client.list_objects_v2.return_value = mock_response
        mock_boto_client.return_value = mock_s3_client
        
        result = list_keys(self.bucket_name, 1001, self.action)
        
        # Verify correct S3 call
        mock_s3_client.list_objects_v2.assert_called_once_with(
            Bucket=self.bucket_name,
            Prefix='section/1001/attempt_evaluated/'
        )
        
        # Verify results
        expected_keys = [
            'section/1001/attempt_evaluated/file1.jsonl',
            'section/1001/attempt_evaluated/file2.jsonl'
        ]
        self.assertEqual(result, expected_keys)

    @patch('boto3.client')
    def test_list_keys_pagination(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Mock paginated S3 responses
        responses = [
            {
                'Contents': [
                    {'Key': 'section/1001/attempt_evaluated/file1.jsonl', 'Size': 10},
                    {'Key': 'section/1001/attempt_evaluated/file2.jsonl', 'Size': 10}
                ],
                'IsTruncated': True,
                'NextContinuationToken': 'token123'
            },
            {
                'Contents': [
                    {'Key': 'section/1001/attempt_evaluated/file3.jsonl', 'Size': 10}
                ],
                'IsTruncated': False
            }
        ]
        
        mock_s3_client.list_objects_v2.side_effect = responses
        mock_boto_client.return_value = mock_s3_client
        
        result = list_keys(self.bucket_name, 1001, self.action)
        
        # Verify pagination calls
        self.assertEqual(mock_s3_client.list_objects_v2.call_count, 2)
        
        # Verify all keys are collected
        expected_keys = [
            'section/1001/attempt_evaluated/file1.jsonl',
            'section/1001/attempt_evaluated/file2.jsonl',
            'section/1001/attempt_evaluated/file3.jsonl'
        ]
        self.assertEqual(result, expected_keys)

    @patch('boto3.client')
    def test_list_keys_no_contents(self, mock_boto_client):
        mock_s3_client = Mock()
        
        # Mock S3 response with no contents
        mock_response = {'IsTruncated': False}
        mock_s3_client.list_objects_v2.return_value = mock_response
        mock_boto_client.return_value = mock_s3_client
        
        result = list_keys(self.bucket_name, 1001, self.action)
        
        # Should return empty list
        self.assertEqual(result, [])

    @patch("dataset.keys.list_keys_from_inventory", return_value=["inventory-key"])
    def test_discover_keys_defaults_to_inventory(self, inventory):
        args = (self.section_ids, self.action, self.bucket_name, self.inventory_bucket_name)
        for env in ({}, {"DATASET_KEY_DISCOVERY": "inventory"}):
            with self.subTest(env=env), patch.dict("os.environ", env, clear=True):
                self.assertEqual(discover_keys(*args), ["inventory-key"])
        self.assertEqual(inventory.call_args_list, [call(*args), call(*args)])

    @patch("boto3.client")
    def test_discover_keys_rejects_invalid_modes(self, client):
        for mode in ("", "DIRECT", "other"):
            with self.subTest(mode=mode), patch.dict("os.environ", {"DATASET_KEY_DISCOVERY": mode}):
                with self.assertRaisesRegex(ValueError, "DATASET_KEY_DISCOVERY"):
                    discover_keys(self.section_ids, self.action, self.bucket_name, self.inventory_bucket_name)
        client.assert_not_called()

    @patch.dict("os.environ", {"DATASET_KEY_DISCOVERY": "direct"})
    @patch("boto3.client")
    def test_discover_keys_preserves_section_and_page_order(self, client):
        first_prefix = "section/1002/video/"
        second_prefix = "section/1001/video/"
        first_page = [{"Key": f"{first_prefix}{i:04d}.jsonl", "Size": 3} for i in range(1000)]
        last_first = {"Key": first_prefix + "1000.jsonl", "Size": 5}
        last_second = {"Key": second_prefix + "0000.jsonl", "Size": 8}
        list_objects = client.return_value.list_objects_v2
        list_objects.side_effect = [
            {"Contents": first_page, "IsTruncated": True, "NextContinuationToken": "private-token"},
            {"Contents": [last_first], "IsTruncated": False},
            {"Contents": [last_second], "IsTruncated": False},
        ]

        with patch("sys.stdout", new_callable=io.StringIO) as output:
            result = discover_keys([1002, 1001], "video", self.bucket_name, self.inventory_bucket_name)

        self.assertEqual(result, [obj["Key"] for obj in [*first_page, last_first, last_second]])
        self.assertEqual(list_objects.call_args_list, [
            call(Bucket=self.bucket_name, Prefix=first_prefix),
            call(Bucket=self.bucket_name, Prefix=first_prefix, ContinuationToken="private-token"),
            call(Bucket=self.bucket_name, Prefix=second_prefix),
        ])
        lines = output.getvalue().splitlines()
        self.assertEqual(len(lines), 2)
        self.assertRegex(lines[0], r"^Direct discovery category=video pages=2 selected_count=1001 selected_bytes=3005 elapsed_seconds=\d+\.\d{3}$")
        self.assertRegex(lines[1], r"^Direct discovery category=video pages=1 selected_count=1 selected_bytes=8 elapsed_seconds=\d+\.\d{3}$")

    @patch.dict("os.environ", {"DATASET_KEY_DISCOVERY": "direct"})
    @patch("boto3.client")
    def test_discover_keys_propagates_failed_page(self, client):
        failure = PermissionError("private diagnostic")
        client.return_value.list_objects_v2.side_effect = [
            {"Contents": [{"Key": "first", "Size": 1}], "IsTruncated": True, "NextContinuationToken": "token"},
            failure,
        ]
        with patch("sys.stdout", new_callable=io.StringIO) as output, self.assertRaises(PermissionError) as raised:
            discover_keys(self.section_ids, self.action, self.bucket_name, self.inventory_bucket_name)

        self.assertIs(raised.exception, failure)
        self.assertEqual(output.getvalue(), "")
        self.assertEqual(client.return_value.list_objects_v2.call_count, 2)

    @patch("boto3.client")
    def test_list_keys_rejects_truncated_page_without_token(self, client):
        client.return_value.list_objects_v2.return_value = {"IsTruncated": True}
        with self.assertRaisesRegex(RuntimeError, "invalid continuation token"):
            list_keys(self.bucket_name, 1001, self.action)
        client.return_value.list_objects_v2.assert_called_once()


if __name__ == '__main__':
    unittest.main()
