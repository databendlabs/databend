import functools
import difflib
import pytest
import os

DATABEND_DSL = os.environ.get(
    "DATABEND_DSN", "databend://root:root@localhost:8000/?sslmode=disable"
)
def comparison_output(want):
    def decorator(func):
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            import io
            from contextlib import redirect_stdout

            with io.StringIO() as buf, redirect_stdout(buf):
                result = func(*args, **kwargs)
                got = buf.getvalue().strip()

                if got != want.strip():
                    diff = "\n".join(
                        difflib.unified_diff(
                            want.strip().splitlines(),
                            got.splitlines(),
                        )
                    )
                    pytest.fail(f"{diff}")

            return result

        return wrapper

    return decorator


# The S3 server of the test deployments, see scripts/ci/ci-setup-minio.sh. The
# query server has no local filesystem storage, so tests that prepare or check
# files locally mirror a local dir to a prefix of `testbucket`.
S3_ENDPOINT = os.environ.get("STORAGE_S3_ENDPOINT_URL", "http://127.0.0.1:9900")
S3_ACCESS_KEY_ID = "minioadmin"
S3_SECRET_ACCESS_KEY = "minioadmin"
S3_CONNECTION = (
    f"connection=(access_key_id='{S3_ACCESS_KEY_ID}' "
    f"secret_access_key='{S3_SECRET_ACCESS_KEY}' endpoint_url='{S3_ENDPOINT}')"
)


def aws_s3(*args):
    import subprocess

    env = dict(
        os.environ,
        AWS_ACCESS_KEY_ID=S3_ACCESS_KEY_ID,
        AWS_SECRET_ACCESS_KEY=S3_SECRET_ACCESS_KEY,
        AWS_EC2_METADATA_DISABLED="true",
    )
    subprocess.run(
        ["aws", "--endpoint-url", S3_ENDPOINT, "s3", *args, "--only-show-errors"],
        env=env,
        check=True,
    )


class S3Dir:
    """A local dir mirrored to `s3://testbucket/nox/<name>/`."""

    def __init__(self, local, name):
        self.local = local
        self.url = f"s3://testbucket/nox/{name}/"
        self.local.mkdir(parents=True, exist_ok=True)
        aws_s3("rm", "--recursive", self.url)

    def location(self, path=""):
        """The `'<url>' CONNECTION = (...)` of `path` under the dir."""
        return f"'{self.url}{path}' {S3_CONNECTION}"

    def upload(self):
        aws_s3("sync", str(self.local), self.url)

    def download(self):
        aws_s3("sync", self.url, str(self.local))
