import sys
import os
import shutil
import subprocess
import time
import zipfile
import logging
from datetime import datetime
from watchdog.events import FileSystemEventHandler
from watchdog.observers import Observer

sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), '..')))

from utils.parquet_to_tsv import convert_parquet_to_tsv
from spark.config.spark_config import (
    SparkConfig,
    configure_spark_logging,
    get_spark_memory_config,
    get_java_opens_options,
    setup_spark_environment
)
from testing.profile_job import create_profiler_for_job
from testing.profiler_integration import set_active_profiler

logger = logging.getLogger(__name__)


def _validate_tsv(path):
    """Check the two unquoted fields expected by the Spark reader before moving the file."""
    has_rows = False
    with open(path, encoding="utf-8-sig") as source:
        for line_number, line in enumerate(source, 1):
            if not line.strip() and "\t" not in line:
                continue
            fields = line.split("\t", 2)
            if len(fields) != 2 or not fields[0].strip() or not fields[1].strip():
                raise ValueError(f"Malformed TSV at line {line_number}: expected timestamp<TAB>URL")
            has_rows = True
    if not has_rows:
        raise ValueError("TSV file is empty")


class FileWatcher:
    def __init__(self, watch_directory=None, output_base_directory=None):
        self.watch_directory = watch_directory or SparkConfig.WATCH_DIRECTORY
        self.output_base_directory = output_base_directory or SparkConfig.OUTPUT_BASE_DIRECTORY
        self.spark_zip_path = SparkConfig.SPARK_ZIP_PATH
        configure_spark_logging()

    def _should_recreate_zip(self):
        if not os.path.exists(self.spark_zip_path):
            return True

        zip_mtime = os.path.getmtime(self.spark_zip_path)

        for module in SparkConfig.PROJECT_MODULES:
            path = module
            if os.path.exists(path) and os.path.isdir(path):
                for root, dirs, files in os.walk(path):
                    if '__pycache__' in dirs:
                        dirs.remove('__pycache__')
                    for file in files:
                        if os.path.getmtime(os.path.join(root, file)) > zip_mtime:
                            return True
            elif os.path.isfile(path):
                if os.path.getmtime(path) > zip_mtime:
                    return True
        return False

    def _create_spark_zip(self):
        with zipfile.ZipFile(self.spark_zip_path, 'w', zipfile.ZIP_DEFLATED) as zipf:
            for module in SparkConfig.PROJECT_MODULES:
                if os.path.exists(module) and os.path.isdir(module):
                    for root, dirs, files in os.walk(module):
                        if '__pycache__' in dirs:
                            dirs.remove('__pycache__')
                        for file in files:
                            file_path = os.path.join(root, file)
                            arcname = os.path.relpath(file_path, '.')
                            zipf.write(file_path, arcname)
                elif os.path.isfile(module):
                    arcname = os.path.relpath(module, '.')
                    zipf.write(module, arcname)

    def _trigger_spark_job(self, original_input_file_path):
        if not os.path.exists(original_input_file_path):
            logger.warning(f"File not found, likely already processed: {original_input_file_path}")
            return

        input_filename = os.path.basename(original_input_file_path)
        profiler = None
        try:
            if not os.path.isfile(SparkConfig.SPARK_JOB_PATH):
                raise FileNotFoundError(f"Spark job script not found: {SparkConfig.SPARK_JOB_PATH}")
            logger.info("Processing file: %s", original_input_file_path)
            _validate_tsv(original_input_file_path)

            if self._should_recreate_zip():
                logger.info("Code modules have changed. Recreating spark_modules.zip...")
                self._create_spark_zip()

            timestamp_str = datetime.now().strftime("%Y-%m-%d_%H-%M-%S")
            job_output_base_dir = os.path.join(self.output_base_directory, timestamp_str)
            os.makedirs(job_output_base_dir, exist_ok=True)
            profiler = create_profiler_for_job(job_output_base_dir)
            profiler.start_monitoring()
            set_active_profiler(profiler)
            self._process_file(original_input_file_path, job_output_base_dir, profiler)
        except (subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            if isinstance(exc, subprocess.TimeoutExpired):
                reason = f"timed out after {exc.timeout} seconds"
            else:
                reason = f"failed with exit code {exc.returncode}"
            stderr = exc.stderr or ""
            if isinstance(stderr, bytes):
                stderr = stderr.decode("utf-8", errors="replace")
            message = f"Spark job for {input_filename} {reason}"
            if stderr.strip():
                message += f": {stderr.strip()[-2000:]}"
            logger.error(message)
            if profiler is not None:
                profiler.log_process_event("spark_job_error", message)
        except Exception as exc:
            message = f"Failed to process {original_input_file_path}: {exc}"
            logger.exception(message)
            if profiler is not None:
                profiler.log_process_event("error", message)
        else:
            profiler.log_process_event("job_completed", f"Job processing completed for {input_filename}")
        finally:
            if profiler is not None:
                set_active_profiler(None)
                profiler.stop_monitoring()

    def _process_file(self, original_input_file_path, job_output_base_dir, profiler):
        input_filename = os.path.basename(original_input_file_path)
        profiler.log_process_event("file_detected", f"TSV file detected: {input_filename}")

        job_input_dir = os.path.join(job_output_base_dir, "input")
        job_output_root_dir = os.path.join(job_output_base_dir, "output")

        os.makedirs(job_input_dir, exist_ok=True)
        os.makedirs(job_output_root_dir, exist_ok=True)

        job_output_tsv_dir = None
        if SparkConfig.WRITE_TSV:
            job_output_tsv_dir = os.path.join(job_output_root_dir, "tsv")
            os.makedirs(job_output_tsv_dir, exist_ok=True)

        current_input_file_path = os.path.join(job_input_dir, input_filename)
        shutil.move(original_input_file_path, current_input_file_path)
        profiler.log_process_event("file_setup", f"File moved to job directory: {input_filename}")

        spark_output_path = job_output_root_dir

        if not os.path.exists(current_input_file_path):
            raise FileNotFoundError(f"Input file missing after move: {current_input_file_path}")

        profiler.log_process_event("spark_setup_start", "Setting up Spark environment")
        setup_spark_environment()
        profiler.log_process_event("spark_setup_end", "Spark environment setup completed")

        java_options = get_java_opens_options()
        spark_submit_command = get_spark_memory_config()

        if os.path.exists(SparkConfig.POSTGRESQL_JDBC_DRIVER_PATH):
            spark_submit_command.extend(["--jars", SparkConfig.POSTGRESQL_JDBC_DRIVER_PATH])

        driver_java_opts = " ".join(java_options)
        executor_java_opts = " ".join(java_options)

        spark_submit_command.extend([
            "--conf", f"spark.driver.extraJavaOptions={driver_java_opts}",
            "--conf", f"spark.executor.extraJavaOptions={executor_java_opts}",
            "--py-files", self.spark_zip_path,
            SparkConfig.SPARK_JOB_PATH,
            current_input_file_path,
            spark_output_path
        ])

        env = os.environ.copy()
        env.update(SparkConfig.ENVIRONMENT_VARIABLES)
        logger.info("Submitting Spark job for %s", current_input_file_path)
        profiler.log_process_event("spark_job_start", f"Spark job started for {input_filename}")
        subprocess.run(
            spark_submit_command,
            check=True,
            env=env,
            text=True,
            timeout=SparkConfig.SUBPROCESS_TIMEOUT,
            stderr=subprocess.PIPE
        )
        profiler.log_process_event("spark_job_end", f"Spark job completed for {input_filename}")

        if SparkConfig.WRITE_TSV and SparkConfig.WRITE_PARQUET and job_output_tsv_dir:
            profiler.log_process_event("tsv_conversion_start", "Starting parquet to TSV conversion")
            tsv_output_file_path = os.path.join(job_output_tsv_dir, "data.tsv")
            convert_parquet_to_tsv(spark_output_path, tsv_output_file_path)
            profiler.log_process_event("tsv_conversion_end", "TSV conversion completed")

    def start(self):
        event_handler = FileEventHandler(self._trigger_spark_job)
        observer = Observer()
        observer.schedule(event_handler, self.watch_directory, recursive=False)
        observer.start()
        try:
            while True:
                time.sleep(1)
        except KeyboardInterrupt:
            observer.stop()
        observer.join()

class FileEventHandler(FileSystemEventHandler):
    def __init__(self, trigger_spark_job_callback):
        self.trigger_spark_job_callback = trigger_spark_job_callback

    def on_created(self, event):
        if not event.is_directory and str(event.src_path).endswith('.tsv'):
            print(f"TSV file detected: {os.path.basename(event.src_path)}")
            time.sleep(2)
            self.trigger_spark_job_callback(event.src_path)

if __name__ == "__main__":
    os.makedirs(SparkConfig.WATCH_DIRECTORY, exist_ok=True)
    os.makedirs(SparkConfig.OUTPUT_BASE_DIRECTORY, exist_ok=True)
    watcher = FileWatcher()
    print(f"Monitoring input directory: {watcher.watch_directory}")
    print(f"Output will be saved to: {watcher.output_base_directory}")
    print("Waiting for new TSV files...")
    watcher.start()
