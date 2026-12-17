import json
import os
import platform
import shutil
import sys
import tarfile
import tempfile
import time
import urllib.request
import xml.etree.ElementTree as ET
import zipfile
from pathlib import Path

import nox

# nox also loads this file via --noxfile from outside tests/nox.
sys.path.insert(0, str(Path(__file__).resolve().parent))

PYTHON_DRIVER_PINNED = ["0.33.6"]
PYTHON_DRIVER = ["latest", *PYTHON_DRIVER_PINNED]
SQLLOGIC_DUCKDB_VERSION = "1.4.3"
PYTHON_TEST_TIMEZONE = "UTC"
PYTHON_TEST_ENV = {"TZ": PYTHON_TEST_TIMEZONE}
# Override with a comma-separated list, for example:
# PYARROW_COMPAT_VERSIONS=4.0.0,8.0.0,9.0.0.
# PyArrow 4 is the oldest release with a CPython 3.9 Linux aarch64 wheel.
PYARROW_COMPAT = [
    version.strip()
    for version in os.environ.get("PYARROW_COMPAT_VERSIONS", "4.0.0,8.0.0").split(",")
    if version.strip()
]
CACHE_DIR = Path(__file__).resolve().parent / "cache"
GITHUB_ARCHIVE_ROOT = "https://github.com/databendlabs"
HTTP_USER_AGENT = "databend-nox-client"
PYTHON_SOURCE_REPO = "bendsql"
PYTHON_BINDINGS_TEST_DIR = Path("bindings") / "python"
PYTHON_CLIENT_ARCHIVE_ROOT = f"{GITHUB_ARCHIVE_ROOT}/{PYTHON_SOURCE_REPO}/archive/refs"
PYTHON_CLIENT_PYPI_URL = "https://pypi.org/pypi/databend-driver/json"

JDBC_DRIVER_PINNED = ["0.4.4"]
JDBC_DRIVER = ["main", "latest", *JDBC_DRIVER_PINNED]
JDBC_SOURCE_REPO = "databend-jdbc"
JDBC_RELEASE_LATEST_URL = (
    "https://github.com/databendlabs/databend-jdbc/releases/latest"
)
JDBC_RELEASE_DOWNLOAD_ROOT = (
    "https://github.com/databendlabs/databend-jdbc/releases/download"
)
JDBC_SOURCE_BUILD_ENV = {"TEST_HANDLERS": "http"}
JDBC_EXCLUDED_GROUPS = "FLAKY,cluster,MULTI_HOST"
TESTNG_EXIT_CODE_SKIPPED = 2
JDBC_MAVEN_SETTINGS = Path(__file__).resolve().parent / "maven-settings.xml"
JDBC_MAIN_TEST_ARGS = [
    "-B",
    "-ntp",
    "-s",
    str(JDBC_MAVEN_SETTINGS),
    "-pl",
    "databend-jdbc",
    "test",
    "-Dgroups=IT",
    "-DexcludedGroups=FLAKY",
]
JDBC_TEST_LIBS = [
    "https://repo1.maven.org/maven2/org/testng/testng/7.11.0/testng-7.11.0.jar",
    "https://repo1.maven.org/maven2/com/vdurmont/semver4j/3.1.0/semver4j-3.1.0.jar",
    "https://repo1.maven.org/maven2/org/jcommander/jcommander/1.83/jcommander-1.83.jar",
    "https://repo1.maven.org/maven2/org/locationtech/jts/jts-core/1.19.0/jts-core-1.19.0.jar",
    "https://repo1.maven.org/maven2/org/slf4j/slf4j-api/2.0.16/slf4j-api-2.0.16.jar",
    "https://repo1.maven.org/maven2/org/slf4j/slf4j-simple/2.0.13/slf4j-simple-2.0.13.jar",
    "https://repo1.maven.org/maven2/org/junit/platform/junit-platform-console-standalone/1.11.3/junit-platform-console-standalone-1.11.3.jar",
]
MAVEN_MIRRORS = (
    "https://repo1.maven.org/maven2",
    "https://maven-central.storage-download.googleapis.com/maven2",
    "https://repo.maven.apache.org/maven2",
)

GO_DRIVER_PINNED = ["v0.9.1"]
GO_DRIVER = ["main", "latest", *GO_DRIVER_PINNED]
GO_CLIENT_ARCHIVE_ROOT = f"{GITHUB_ARCHIVE_ROOT}/databend-go/archive/refs"
GO_CLIENT_LATEST_RELEASE_URL = "https://github.com/databendlabs/databend-go/releases/latest"
GO_CLIENT_SKIP_UP = "DATABEND_GO_SKIP_UP"


def get_request(url):
    return urllib.request.Request(url, headers={"User-Agent": HTTP_USER_AGENT})


def resolve_latest_release_tag(latest_release_url, expected_prefix="v"):
    with urllib.request.urlopen(get_request(latest_release_url)) as response:
        latest_url = response.geturl().rstrip("/")

    latest_tag = latest_url.rsplit("/", 1)[-1]
    if expected_prefix and not latest_tag.startswith(expected_prefix):
        raise RuntimeError(f"unexpected latest release redirect: {latest_url}")
    return latest_tag


def get_archive_url(archive_root, resolved_ref):
    archive_type = "tags" if resolved_ref.startswith("v") else "heads"
    return f"{archive_root}/{archive_type}/{resolved_ref}.tar.gz"


def prepare_source_archive(
    source_name, source_ref, resolved_ref, archive_root, required_path
):
    cache_key = source_ref.replace("/", "-")
    source_dir = CACHE_DIR / f"{source_name}-{cache_key}"
    marker_path = source_dir / ".databend-ref.json"
    required_file = source_dir / required_path

    if source_ref != "main" and marker_path.exists() and required_file.exists():
        marker = json.loads(marker_path.read_text())
        if marker.get("resolved_ref") == resolved_ref:
            return source_dir

    shutil.rmtree(source_dir, ignore_errors=True)
    source_dir.mkdir(parents=True, exist_ok=True)

    with urllib.request.urlopen(get_request(get_archive_url(archive_root, resolved_ref))) as response:
        with tarfile.open(fileobj=response, mode="r|gz") as archive:
            archive.extractall(source_dir)

    extracted_dirs = [path for path in source_dir.iterdir() if path.is_dir()]
    if len(extracted_dirs) != 1:
        raise RuntimeError(
            f"expected one extracted {source_name} root for {resolved_ref}, got {len(extracted_dirs)}"
        )

    extracted_root = extracted_dirs[0]
    for child in extracted_root.iterdir():
        shutil.move(str(child), source_dir / child.name)
    extracted_root.rmdir()

    if not required_file.exists():
        raise RuntimeError(
            f"missing {required_path} after extracting {source_name} {resolved_ref}"
        )

    marker_path.write_text(json.dumps({"resolved_ref": resolved_ref}) + "\n")
    return source_dir


def download_file(url, target):
    if target.exists():
        return target

    target.parent.mkdir(parents=True, exist_ok=True)
    last_error = None
    for attempt in range(5):
        for candidate in download_urls(url):
            try:
                with urllib.request.urlopen(get_request(candidate), timeout=60) as response:
                    with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as temp_file:
                        shutil.copyfileobj(response, temp_file)
                        temp_path = Path(temp_file.name)
                if temp_path.stat().st_size == 0:
                    temp_path.unlink(missing_ok=True)
                    raise RuntimeError(f"empty download from {candidate}")
                temp_path.replace(target)
                return target
            except Exception as exc:  # noqa: BLE001 - retry Maven/GitHub flakes
                last_error = exc
                print(
                    f"WARN: download {candidate} failed "
                    f"(attempt {attempt + 1}/5): {exc}"
                )
        time.sleep(2 * (attempt + 1))
    raise RuntimeError(f"failed to download {url}: {last_error}")


def download_urls(url):
    urls = [url]
    for source, mirror in (
        ("https://repo.maven.apache.org/maven2", MAVEN_MIRRORS),
        ("https://repo1.maven.org/maven2", MAVEN_MIRRORS),
    ):
        if url.startswith(source + "/"):
            suffix = url[len(source) :]
            urls.extend(f"{item}{suffix}" for item in mirror)
            break
    seen = set()
    unique = []
    for item in urls:
        if item not in seen:
            seen.add(item)
            unique.append(item)
    return unique


def merge_env(*env_sets):
    env = {}
    for item in env_sets:
        if item:
            env.update(item)
    return env


def resolve_python_driver_version(driver_version):
    if driver_version != "latest":
        return driver_version

    # GitHub releases can exist before the Python package is published.
    with urllib.request.urlopen(get_request(PYTHON_CLIENT_PYPI_URL), timeout=30) as response:
        return json.load(response)["info"]["version"]


def prepare_python_client_source():
    return prepare_source_archive(
        source_name=PYTHON_SOURCE_REPO,
        source_ref="main",
        resolved_ref="main",
        archive_root=PYTHON_CLIENT_ARCHIVE_ROOT,
        required_path=str(PYTHON_BINDINGS_TEST_DIR / "pyproject.toml"),
    )


def get_current_timezone():
    result = http_query("select timezone()")
    return result["data"][0][0]


def set_global_timezone(timezone_name):
    escaped_timezone = timezone_name.replace("'", "''")
    http_query(f"set global timezone='{escaped_timezone}'")


def http_query(sql, port=8000):
    payload = json.dumps({"sql": sql}).encode()
    request = urllib.request.Request(
        f"http://localhost:{port}/v1/query/",
        data=payload,
        headers={
            "Content-Type": "application/json",
            "Authorization": "Basic cm9vdDo=",
        },
        method="POST",
    )

    with urllib.request.urlopen(request) as response:
        result = json.loads(response.read())

    if result["error"]:
        raise RuntimeError(f"query failed for {sql}: {result['error']}")
    return result


def create_test_user():
    try:
        http_query("DROP USER IF EXISTS databend")
    except RuntimeError as e:
        print(e)
        return

    http_query(
        "CREATE USER databend IDENTIFIED BY 'databend' with default_role='account_admin'"
    )
    http_query("GRANT ROLE account_admin TO USER databend")
    http_query("SYSTEM FLUSH PRIVILEGES")


def prepare_jdbc_test_libs():
    for url in JDBC_TEST_LIBS:
        filename = url.rsplit("/", 1)[-1]
        download_file(url, CACHE_DIR / "lib" / filename)


def resolve_jdbc_driver_ref(source_ref):
    if source_ref != "latest":
        return source_ref

    return resolve_latest_release_tag(JDBC_RELEASE_LATEST_URL).removeprefix("v")


def get_jdbc_release_asset(version, suffix=""):
    filename = f"databend-jdbc-{version}{suffix}.jar"
    target = CACHE_DIR / "jdbc" / filename
    url = f"{JDBC_RELEASE_DOWNLOAD_ROOT}/v{version}/{filename}"
    return download_file(url, target)


def get_jdbc_source_version(source_dir):
    pom_path = source_dir / "databend-jdbc" / "pom.xml"
    namespace = {"m": "http://maven.apache.org/POM/4.0.0"}
    root = ET.parse(pom_path).getroot()
    version = root.findtext("m:version", namespaces=namespace)
    if version:
        return version.strip()

    parent_version = root.findtext("m:parent/m:version", namespaces=namespace)
    if parent_version:
        return parent_version.strip()

    raise RuntimeError(f"failed to determine databend-jdbc version from {pom_path}")


def prepare_jdbc_main_source(session):
    source_dir = prepare_source_archive(
        source_name=JDBC_SOURCE_REPO,
        source_ref="main",
        resolved_ref="main",
        archive_root=f"{GITHUB_ARCHIVE_ROOT}/{JDBC_SOURCE_REPO}/archive/refs",
        required_path="databend-jdbc/pom.xml",
    )
    source_version = get_jdbc_source_version(source_dir)

    return {
        "resolved_ref": "main",
        "driver_version": source_version,
        "source_dir": source_dir,
        "env": {},
    }


def prepare_jdbc_release_artifacts(source_ref):
    resolved_ref = resolve_jdbc_driver_ref(source_ref)
    return {
        "resolved_ref": resolved_ref,
        "driver_version": resolved_ref,
        "main_jar": get_jdbc_release_asset(resolved_ref),
        "test_jar": get_jdbc_release_asset(resolved_ref, "-tests"),
        "suite_path": None,
        "suite_test_names": [],
        "env": {"DATABEND_JDBC_VERSION": resolved_ref},
    }


def get_test_class_name(class_entry):
    if not class_entry.endswith(".class") or "$" in class_entry:
        return None

    class_name = class_entry.removesuffix(".class").replace("/", ".")
    simple_name = class_name.rsplit(".", 1)[-1]
    if simple_name in {"Compatibility", "Utils"}:
        return None
    if not (simple_name.startswith("Test") or simple_name.endswith("Test")):
        return None
    return class_name


def discover_jdbc_test_classes(test_jar):
    with zipfile.ZipFile(test_jar) as jar_file:
        classes = {
            class_name
            for class_name in (
                get_test_class_name(entry.filename) for entry in jar_file.infolist()
            )
            if class_name is not None
        }

    if not classes:
        raise RuntimeError(f"no test classes discovered in {test_jar}")
    return sorted(classes)


def build_jdbc_testng_suite(test_jar):
    suite_path = CACHE_DIR / "generated" / f"{test_jar.stem}-testng.xml"
    suite_path.parent.mkdir(parents=True, exist_ok=True)

    suite = ET.Element("suite", {"name": "DatabendJdbcTests", "verbose": "10", "parallel": "none"})
    test = ET.SubElement(suite, "test", {"name": "AllTests"})
    groups = ET.SubElement(test, "groups")
    run = ET.SubElement(groups, "run")
    ET.SubElement(run, "include", {"name": "IT"})
    for excluded_group in JDBC_EXCLUDED_GROUPS.split(","):
        ET.SubElement(run, "exclude", {"name": excluded_group})

    classes = ET.SubElement(test, "classes")
    for class_name in discover_jdbc_test_classes(test_jar):
        ET.SubElement(classes, "class", {"name": class_name})

    suite_xml = ET.tostring(suite, encoding="unicode")
    suite_path.write_text(
        '<!DOCTYPE suite SYSTEM "https://testng.org/testng-1.1.dtd" >\n'
        + suite_xml
        + "\n"
    )
    return suite_path


def prepare_jdbc_test_output_dir(resolved_ref):
    output_dir = CACHE_DIR / "test-output" / f"jdbc-{resolved_ref}"
    shutil.rmtree(output_dir, ignore_errors=True)
    output_dir.mkdir(parents=True, exist_ok=True)
    return output_dir


def run_jdbc_release_test(session, jdbc_target):
    testng_suite = build_jdbc_testng_suite(jdbc_target["test_jar"])
    output_dir = prepare_jdbc_test_output_dir(jdbc_target["resolved_ref"])
    session.run(
        "java",
        "-Duser.timezone=Asia/Shanghai",
        "-cp",
        os.pathsep.join(
            [
                "cache/lib/*",
                str(jdbc_target["main_jar"]),
                str(jdbc_target["test_jar"]),
            ]
        ),
        "org.testng.TestNG",
        "-d",
        str(output_dir),
        str(testng_suite),
        external=True,
        env=jdbc_target["env"],
        # TestNG returns 2 when tests are only skipped. Keep failures non-zero.
        success_codes=[0, TESTNG_EXIT_CODE_SKIPPED],
    )


def run_jdbc_main_test(session, jdbc_target):
    last_error = None
    with session.chdir(str(jdbc_target["source_dir"])):
        for attempt in range(5):
            try:
                session.run(
                    "mvn",
                    *JDBC_MAIN_TEST_ARGS,
                    external=True,
                    env=merge_env(jdbc_target["env"]),
                )
                return
            except Exception as exc:  # noqa: BLE001 - retry Maven Central flakes
                last_error = exc
                print(f"WARN: mvn jdbc main test failed (attempt {attempt + 1}/5): {exc}")
                time.sleep(3 * (attempt + 1))
    raise RuntimeError(f"mvn jdbc main test failed: {last_error}")


def resolve_go_source_ref(source_ref):
    if source_ref != "latest":
        return source_ref

    return resolve_latest_release_tag(GO_CLIENT_LATEST_RELEASE_URL)


def get_go_driver_env(resolved_ref):
    env = {}
    if resolved_ref != "main":
        env["DATABEND_GO_VERSION"] = resolved_ref

    if os.environ.get(GO_CLIENT_SKIP_UP):
        env[GO_CLIENT_SKIP_UP] = os.environ[GO_CLIENT_SKIP_UP]

    return env


def prepare_go_client_source(source_ref):
    resolved_ref = resolve_go_source_ref(source_ref)
    source_dir = prepare_source_archive(
        source_name="databend-go",
        source_ref=source_ref,
        resolved_ref=resolved_ref,
        archive_root=GO_CLIENT_ARCHIVE_ROOT,
        required_path="tests/Makefile",
    )
    return source_dir, resolved_ref


@nox.session
def noxfile_tests(session):
    session.install("pytest", "nox")
    session.run("pytest", "test_noxfile.py")


@nox.session(name="sqllogic_hook_tests")
def sqllogic_hook_tests(session):
    hook_dir = Path(__file__).parent / "sqllogic"
    hook = hook_dir / "hooks.py"
    tests = hook_dir / "test_hooks.py"
    session.install("ruff==0.14.10")
    session.run("ruff", "check", str(hook), str(tests))
    session.run("python", str(tests), "-v")


@nox.session(name="sqllogic_hook")
def sqllogic_hook(session):
    # Usage: nox -f tests/nox/noxfile.py -s sqllogic_hook -- prepare tpch
    valid_hooks = {
        ("prepare", "tpch"),
        ("prepare", "tpcds"),
        ("prepare", "stage"),
        ("prepare", "dictionaries"),
        ("cleanup", "dictionaries"),
    }
    if tuple(session.posargs) not in valid_hooks:
        session.error(
            "valid hooks: prepare <tpch|tpcds|stage|dictionaries>; "
            "cleanup dictionaries"
        )
    if session.posargs[1] != "dictionaries":
        session.install(f"databend-driver=={PYTHON_DRIVER_PINNED[0]}")
        if session.posargs[1] in {"tpch", "tpcds"}:
            session.install(f"duckdb=={SQLLOGIC_DUCKDB_VERSION}")
    session.run(
        "python",
        str(Path(__file__).parent / "sqllogic" / "hooks.py"),
        *session.posargs,
    )


@nox.session
@nox.parametrize("driver_version", PYTHON_DRIVER)
def python_client(session, driver_version):
    source_dir = prepare_python_client_source()
    resolved_version = resolve_python_driver_version(driver_version)
    bindings_dir = source_dir / PYTHON_BINDINGS_TEST_DIR
    original_timezone = get_current_timezone()

    session.log(
        f"switching Databend global timezone from {original_timezone} to {PYTHON_TEST_TIMEZONE}"
    )
    set_global_timezone(PYTHON_TEST_TIMEZONE)

    try:
        session.install("pytest")
        session.install(f"databend-driver=={resolved_version}")
        session.run("pytest", "python_client", env=PYTHON_TEST_ENV)

        session.install("behave")
        env = {
            "DRIVER_VERSION": resolved_version,
        }
        session.log(
            f"running bendsql main python binding tests with databend-driver {resolved_version}"
        )
        with session.chdir(str(bindings_dir)):
            for impl in ["blocking", "asyncio", "cursor"]:
                session.run("behave", f"tests/{impl}", env=merge_env(PYTHON_TEST_ENV, env))
    finally:
        current_timezone = get_current_timezone()
        if current_timezone != original_timezone:
            session.log(
                f"restoring Databend global timezone from {current_timezone} to {original_timezone}"
            )
            set_global_timezone(original_timezone)


@nox.session
@nox.parametrize("driver_version", JDBC_DRIVER)
def java_client(session, driver_version):
    create_test_user()

    if driver_version == "main":
        jdbc_target = prepare_jdbc_main_source(session)
        session.log("running databend-jdbc integration tests from main via Maven")
        run_jdbc_main_test(session, jdbc_target)
    else:
        prepare_jdbc_test_libs()
        jdbc_target = prepare_jdbc_release_artifacts(driver_version)
        session.log(
            f"running databend-jdbc integration tests from {jdbc_target['resolved_ref']}"
        )
        run_jdbc_release_test(session, jdbc_target)


@nox.session
@nox.parametrize("source_ref", GO_DRIVER)
def go_client(session, source_ref):
    create_test_user()
    source_dir, resolved_ref = prepare_go_client_source(source_ref)
    env = get_go_driver_env(resolved_ref)
    test_dir = source_dir / "tests"
    skip_up = os.environ.get(GO_CLIENT_SKIP_UP)
    make_args = ["make"]
    if skip_up:
        make_args.extend(["-o", "up"])
    make_args.append("integration")

    session.log(f"running databend-go integration tests from {resolved_ref}")
    with session.chdir(str(test_dir)):
        session.run(*make_args, external=True, env=merge_env(env))


def prepare_tlc():
    # Keep TLA imports local: release testsuites do not include the tla package.
    from tla import run as tla_runner

    target = tla_runner.cached_jar(CACHE_DIR)
    if target.exists():
        tla_runner.verify_jar(target)
        return target

    target.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target.parent) as directory:
        staged = download_file(tla_runner.TLC_URL, Path(directory) / target.name)
        tla_runner.verify_jar(staged)
        staged.replace(target)
    return target


@nox.session(python=False, default=False)
def tla(session):
    """Check a TLA+ model: nox -s tla -- <model-dir> [--case NAME]."""
    from tla import run as tla_runner

    args = list(session.posargs)
    if args and not any(arg in args for arg in ("--list", "--help", "-h")):
        jar = prepare_tlc()
        args = ["--jar", str(jar), *args]
    session.run(
        sys.executable,
        str(Path(tla_runner.__file__).resolve()),
        *args,
        external=True,
    )


# test API with requests directly.
# some of the tests will fail with cluster behind nginx.
# so run it in .github/actions/test_stateful_cluster_linux/action.yml.
@nox.session
def test_suites(session):
    session.install(
        "pytest",
        "requests",
        "pytest-asyncio",
        "pyarrow",
        "databend-driver",
        "PyJWT",
        "cryptography",
    )
    # Usage: nox -s test_suites -- suites/http_handler/test_session.py::test_session
    session.run("pytest", *session.posargs)


# The legacy PyArrow wheels need Python 3.9, whose environments virtualenv 21.16 no longer
# creates; the standard library venv does.
@nox.session(python="3.9", venv_backend="venv")
@nox.parametrize("pyarrow_version", PYARROW_COMPAT)
def pyarrow_compat(session, pyarrow_version):
    """Read Parquet unload output using explicitly pinned PyArrow versions."""
    if (
        platform.system() == "Darwin"
        and platform.machine() == "arm64"
        and int(pyarrow_version.split(".", 1)[0]) <= 8
    ):
        session.skip("legacy PyArrow Parquet wheels are not usable on macOS arm64")

    # Legacy PyArrow wheels are not compatible with NumPy 2.
    session.install(
        "pytest",
        "requests",
        "numpy<2",
        f"pyarrow=={pyarrow_version}",
    )
    session.run(
        "pytest",
        "pyarrow_compat",
        *session.posargs,
        env={"PYARROW_COMPAT_VERSION": pyarrow_version},
    )


@nox.session
def udf_sandbox(session):
    session.install("requests")
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
    with session.chdir(repo_root):
        session.run("python", "tests/udf/sandbox_udf.py", *session.posargs)
