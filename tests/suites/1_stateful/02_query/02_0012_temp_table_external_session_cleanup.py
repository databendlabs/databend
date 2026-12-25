#!/usr/bin/env python3

import os
import subprocess
import sys
import mysql.connector
import time

CURDIR = os.path.dirname(os.path.realpath(__file__))
sys.path.insert(0, os.path.join(CURDIR, "../../../helpers"))



# The S3 server of the test deployments, see scripts/ci/ci-setup-minio.sh.
S3_ENDPOINT = os.environ.get("STORAGE_S3_ENDPOINT_URL", "http://127.0.0.1:9900")
S3_CONNECTION = (
    "connection=(access_key_id='minioadmin' secret_access_key='minioadmin' "
    f"endpoint_url='{S3_ENDPOINT}')"
)


def aws_s3(*args):
    env = dict(
        os.environ,
        AWS_ACCESS_KEY_ID="minioadmin",
        AWS_SECRET_ACCESS_KEY="minioadmin",
        AWS_EC2_METADATA_DISABLED="true",
    )
    return subprocess.run(
        ["aws", "--endpoint-url", S3_ENDPOINT, "s3", *args],
        env=env,
        check=True,
        capture_output=True,
        text=True,
    ).stdout


def cleanup_test_directory(test_dir):
    """Clean up test directory"""
    aws_s3("rm", "--recursive", "--only-show-errors", test_dir)


def count_files_in_directory(test_dir):
    """Count the objects under the test prefix"""
    try:
        listing = aws_s3("ls", "--recursive", test_dir)
    except subprocess.CalledProcessError:
        # Nothing under the prefix.
        return 0, []
    # Filter out verification files
    files = [
        line.split()[-1]
        for line in listing.splitlines()
        if line.strip()
        and not os.path.basename(line.split()[-1]).startswith(
            "_v_d77aa11285c22e0e1d4593a035c98c0d"
        )
    ]
    return len(files), files


def test_external_temp_table_cleanup():
    """Test cleanup of external location temp tables when session ends"""

    # Test directory
    test_dir = "s3://testbucket/databend_test_session_cleanup/"

    print("====== Testing External Temp Table Session Cleanup ======")

    try:
        # Clean up any existing test directory
        cleanup_test_directory(test_dir)

        # Create temp table in session and verify cleanup
        print("-- Create external temp table")

        # Session: Create temp table with external location
        session_db = mysql.connector.connect(
            host="127.0.0.1", user="root", passwd="root", port="3307"
        )
        session_cursor = session_db.cursor()

        # Create temp table with external location
        session_cursor.execute(
            f"CREATE OR REPLACE TEMP TABLE temp_external (id INT, data STRING) '{test_dir}' {S3_CONNECTION};"
        )
        session_cursor.fetchall()

        # Insert some data
        session_cursor.execute(
            "INSERT INTO temp_external VALUES (1, 'session'), (2, 'test');"
        )
        session_cursor.fetchall()

        # Verify data exists
        session_cursor.execute("SELECT COUNT(*) FROM temp_external;")
        result = session_cursor.fetchone()
        print(f"Records in temp_external: {result[0]}")

        # Check that files were created in external location
        files_before_count, files_before_list = count_files_in_directory(test_dir)
        print(f"Files created in external location: {files_before_count}")

        # Close session to trigger cleanup
        session_cursor.close()
        session_db.close()

        # Wait for potential cleanup
        time.sleep(2)

        # Check if files were cleaned up
        files_after_count, files_after_list = count_files_in_directory(test_dir)
        print(f"Files after session ended: {files_after_count}")

        # If files still exist after cleanup, print their names
        if files_after_count > 0:
            print("Files remaining after cleanup:")
            for file_path in files_after_list:
                print(f"  {file_path}")

        # Test result
        test_passed = files_before_count > 0 and files_after_count == 0

        if test_passed:
            print("✓ External temp table cleanup test PASSED")
            return True
        else:
            print("✗ External temp table cleanup test FAILED")
            return False

    except Exception as e:
        print(f"✗ Test failed with exception: {e}")
        return False

    finally:
        # Clean up test directory
        cleanup_test_directory(test_dir)


if __name__ == "__main__":
    success = test_external_temp_table_cleanup()
    sys.exit(0 if success else 1)
