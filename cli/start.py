# Copyright (c) Huawei Technologies Co., Ltd. 2025. All rights reserved.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""YuanRong datasystem CLI start command."""

import argparse
import errno
import json
import os
import shutil
import signal
import socket
import subprocess
import time
from typing import Any, Dict, Optional

import yr.datasystem.cli.common.util as util
from yr.datasystem.cli.command import BaseCommand

try:
    from yr.datasystem.jemalloc_build_config import JEMALLOC_PROF_ENABLED
except ModuleNotFoundError as import_error:
    if import_error.name != "yr.datasystem.jemalloc_build_config":
        raise
    JEMALLOC_PROF_ENABLED = False


class WorkerResourceConflictError(RuntimeError):
    """Worker startup failed because a local resource is already in use."""


class Command(BaseCommand):
    """
    Start yuanrong datasystem worker or coordinator service.
    """

    name = "start"
    description = "startup yuanrong datasystem worker or coordinator service"

    _DEFAULT_WORKER_ADDRESS = "127.0.0.1:31501"
    _DEFAULT_TIMEOUT = 90
    _SERVICE_TYPE_KEY = "service_type"
    _WORKER_SERVICE = "worker"
    _COORDINATOR_SERVICE = "coordinator"
    _DSCLI_ONLY_PARAMS = {_SERVICE_TYPE_KEY}
    _COORDINATOR_FILTERED_PARAMS = {_SERVICE_TYPE_KEY, "worker_address"}
    _NUMACTL_OPTION_TOKENS = {
        "-N",
        "-m",
        "-i",
        "-p",
        "-l",
        "--cpunodebind",
        "--physcpubind",
        "--membind",
        "--interleave",
        "--preferred",
        "--localalloc",
    }
    _READY_CONNECT_TIMEOUT_SECONDS = 1.0
    _CLEANUP_WAIT_SECONDS = 2.0
    _CLEANUP_CHECK_INTERVAL_SECONDS = 0.1
    _WORKER_STORE_LOCK_RETRY_INTERVAL_SECONDS = 1.0
    _KV_EVENTS_CONFIG_PARAM = "kv_events_config"

    def __init__(self):
        """Initialize command instance."""
        super().__init__()
        self._home_dir = ""
        self._timeout = self._DEFAULT_TIMEOUT

    def add_arguments(self, parser):
        """
        Add arguments to parser.

        Args:
            parser (ArgumentParser): Specify parser to which arguments are added.
        """
        group = parser.add_mutually_exclusive_group(required=True)
        parser.add_argument(
            "-t",
            "--timeout",
            type=int,
            default=self._DEFAULT_TIMEOUT,
            metavar="SECONDS",
            help=(
                "Maximum time to wait for service to be ready "
                f"(default: {self._DEFAULT_TIMEOUT} seconds)"
            ),
        )

        group.add_argument(
            "-W",
            "--worker_config_path",
            "-f",
            "--config_path",
            dest="worker_config_path",
            metavar="FILE",
            help=(
                "start worker by using worker configuration file (JSON format), "
                "which can be obtained through the generate_config command"
            ),
        )
        group.add_argument(
            "-C",
            "--coordinator_config_path",
            dest="coordinator_config_path",
            metavar="FILE",
            help=(
                "start coordinator by using coordinator configuration file (JSON format), "
                "which can be obtained through the generate_config command"
            ),
        )

        group.add_argument(
            "-w",
            "--worker_args",
            nargs=argparse.REMAINDER,
            help=(
                "start worker by using command line arguments, "
                "e.g, --worker_address '127.0.0.1:31501' --coordinator_address '127.0.0.1:31511'"
            ),
        )
        group.add_argument(
            "-c",
            "--coordinator_args",
            nargs=argparse.REMAINDER,
            help=(
                "start coordinator by using command line arguments, "
                "e.g, --coordinator_address '127.0.0.1:31511'"
            ),
        )
        group.add_argument(
            "-a",
            "--coordinator_worker_args",
            dest="coordinator_worker_args",
            nargs=argparse.REMAINDER,
            help=(
                "start coordinator and worker by using command line arguments, "
                "e.g, --worker_address '127.0.0.1:31501' --coordinator_address '127.0.0.1:31511'"
            ),
        )

        parser.add_argument(
            "-d",
            "--datasystem_home_dir",
            metavar="DIR",
            help=(
                "replace leading '.' in default configuration paths with this directory, "
                "e.g. if the configuration is './yr_datasystem/log_dir', "
                "the '.' will be replaced with the datasystem_home_dir."
            ),
        )

        parser.add_argument(
            "--enable_ums",
            action="store_true",
            default=False,
            help=(
                "Enable UMS, if enabled, the RPC messages between datasystem workers will be transmitted through ub "
                "(default: False)"
            ),
        )

        parser.add_argument(
            "--jemalloc_prof_conf",
            metavar="CONF",
            help=(
                "jemalloc profiling MALLOC_CONF for the worker. This option requires "
                "a build created with 'build.sh -x on'"
            ),
        )

        ng = parser.add_argument_group(
            "numactl options (optional, passed straight to numactl)"
        )
        ng.add_argument(
            "-N",
            "--cpunodebind",
            metavar="NODES",
            help="Restricts process execution to only the CPUs belonging to the specified NUMA node(s).",
        )
        ng.add_argument(
            "--physcpubind",
            metavar="CPUS",
            help="Binds the process to specific physical CPU cores by their numeric IDs.",
        )
        ng.add_argument(
            "-i",
            "--interleave",
            metavar="NODES",
            help="Sets a memory interleaving policy that round-robins page allocations "
            "across the specified NUMA node(s) in numeric order.",
        )
        ng.add_argument(
            "-p",
            "--preferred",
            metavar="NODE",
            help="Establishes a preferred NUMA node for memory allocation. The kernel will "
            "first attempt to allocate memory on this node, but will fall back to other "
            "nodes if insufficient memory is available.",
        )
        ng.add_argument(
            "-m",
            "--membind",
            metavar="NODES",
            help="Enforces a strict memory binding policy that permits allocation only from "
            "the specified NUMA node(s). If memory cannot be allocated on these nodes, "
            "the allocation fails.",
        )
        ng.add_argument(
            "-l",
            "--localalloc",
            action="store_true",
            default=None,
            help="Sets memory allocation to occur on the NUMA node where the allocating CPU "
            'resides (the "local node"). If the local node has no free memory, the '
            "kernel will fall back to nearby nodes.",
        )
        parser.epilog = (
            "Note: dscli options (e.g., -d, -N, --enable_ums) must be placed BEFORE "
            "-w/-c/-a, otherwise they will be consumed by the REMAINDER service arguments. "
            "Use '--' to explicitly separate: dscli start -d /home/ds -w -- worker_args..."
        )

    def run(self, args):
        """
        Execute for start command.

        Args:
            args (Namespace): Parsed arguments to hold customized parameters.

        Raises:
            Exception: If any error occurs during startup, an exception is raised with error details.
        """
        numactl_opts = self.collect_numactl_options(args)
        use_numactl = any(v is not None for v in numactl_opts.values())
        try:
            self.reject_numactl_options_after_service_args(args)
            if args.jemalloc_prof_conf is not None and (
                args.coordinator_config_path or args.coordinator_args
            ):
                raise ValueError(
                    "jemalloc_prof_conf can only be used when starting a worker"
                )
            if args.datasystem_home_dir:
                home_dir = os.path.abspath(os.path.expanduser(args.datasystem_home_dir))
                self._home_dir = util.valid_safe_path(home_dir)
            self._timeout = args.timeout

            if args.worker_config_path:
                params = self.load_config(args.worker_config_path, self._WORKER_SERVICE)
                params.setdefault("worker_address", self._DEFAULT_WORKER_ADDRESS)
                self.start_worker(
                    params,
                    args.enable_ums,
                    use_numactl,
                    numactl_opts,
                    jemalloc_prof_conf=args.jemalloc_prof_conf,
                )
            elif args.coordinator_config_path:
                params = self.load_config(args.coordinator_config_path, self._COORDINATOR_SERVICE)
                self.start_coordinator(params)
            elif args.coordinator_args:
                params = self.parse_cli_args(
                    args.coordinator_args, fill_worker_defaults=False
                )
                self.start_coordinator(params)
            elif args.coordinator_worker_args:
                params = self.parse_cli_args(
                    args.coordinator_worker_args, fill_worker_defaults=False
                )
                coordinator_params, worker_params = (
                    self.split_coordinator_worker_params(params)
                )
                coordinator_pid = self.start_coordinator(coordinator_params)
                try:
                    self.start_worker(
                        worker_params,
                        args.enable_ums,
                        use_numactl,
                        numactl_opts,
                        jemalloc_prof_conf=args.jemalloc_prof_conf,
                    )
                except Exception:
                    self.kill_started_process(coordinator_pid)
                    raise
            elif args.worker_args:
                params = self.parse_cli_args(args.worker_args)
                params.setdefault("worker_address", self._DEFAULT_WORKER_ADDRESS)
                self.start_worker(
                    params,
                    args.enable_ums,
                    use_numactl,
                    numactl_opts,
                    jemalloc_prof_conf=args.jemalloc_prof_conf,
                )
            else:
                raise ValueError("Provide a configuration file or service arguments to start")
        except Exception as e:
            self.logger.error(f"Start failed: {e}")
            return self.FAILURE
        return self.SUCCESS

    def collect_numactl_options(self, args):
        """Collect numactl options from parsed args."""
        numactl_opts = {}
        for k in [
            "cpunodebind",
            "physcpubind",
            "interleave",
            "preferred",
            "membind",
            "localalloc",
        ]:
            v = getattr(args, k)
            if v is not None:
                numactl_opts[k] = v
        return numactl_opts

    def reject_numactl_options_after_service_args(self, args):
        """Reject numactl tokens placed after REMAINDER service argument markers."""
        illegal = []
        for service_args in (
            args.worker_args,
            args.coordinator_args,
            args.coordinator_worker_args,
        ):
            for tok in service_args or []:
                if tok in self._NUMACTL_OPTION_TOKENS:
                    illegal.append(tok)
        if illegal:
            self.logger.error(
                "numactl options must be placed before service arguments. "
                f"Found illegal token(s): {', '.join(illegal)}"
            )
            raise ValueError("numactl options must be placed before service arguments")

    def load_json_config(self, config_path: str) -> Dict[str, Any]:
        """Load a JSON config file after path validation."""
        config_path = os.path.realpath(os.path.expanduser(config_path))
        config_path = util.valid_safe_path(config_path)
        try:
            with open(config_path, "r") as f:
                return json.load(f)
        except json.JSONDecodeError as e:
            raise ValueError("The configuration file format is incorrect.") from e

    def get_config_value(self, config: Dict[str, Any], key: str):
        """Get a config value supporting both raw and {'value': ...} forms."""
        config_item = config.get(key)
        if isinstance(config_item, dict):
            value = config_item.get("value")
            if value not in ("", None):
                return value
            return config_item.get("default")
        return config_item

    def load_config(
        self, config_path: str, service_type: Optional[str] = None
    ) -> Dict[str, str]:
        """
        Load the configuration file and extract necessary parameters.

        Args:
            config_path (str): Path to the configuration file.
            service_type (str): Explicit service type selected by the dscli option.

        Returns:
            Dict[str, str]: Dictionary containing extracted parameters.

        Raises:
            ValueError: If the configuration file format is incorrect.
        """
        config = self.load_json_config(config_path)
        if service_type == self._COORDINATOR_SERVICE:
            return self.config_to_params(config, fill_defaults=False)

        default_config_path = os.path.join(self._base_dir, "worker_config.json")
        default_config_path = util.valid_safe_path(default_config_path)
        try:
            with open(default_config_path, "r") as f:
                default_config = json.load(f)
        except json.JSONDecodeError as e:
            raise ValueError("The configuration file format is incorrect.") from e

        modified = util.compare_and_process_config(
            self._home_dir, config, default_config
        )
        for key, _ in modified.items():
            self.logger.info(f"Modifed config - {key}")
        return self.config_to_params(config, fill_defaults=False)

    def config_to_params(
        self, config: Dict[str, Any], fill_defaults: bool = False
    ) -> Dict[str, str]:
        """Convert dscli JSON config entries to process parameters."""
        params = {}
        for flag, conf in config.items():
            if flag in self._DSCLI_ONLY_PARAMS or not str(flag).strip():
                continue
            if isinstance(conf, dict):
                value = conf.get("value", "")
                if fill_defaults and value in (None, ""):
                    value = conf.get("default", "")
            else:
                value = conf
            params[flag] = str(value).strip()
            if flag == "log_dir" and params[flag]:
                self.logger.info(f"Log directory configured at: {params[flag]}")
        return params

    def get_default_config_keys(self, config_file: str) -> set:
        """Load process parameter keys from a default dscli config file."""
        config_path = os.path.join(self._base_dir, config_file)
        config = self.load_json_config(config_path)
        return {
            str(key)
            for key in config.keys()
            if key not in self._DSCLI_ONLY_PARAMS and str(key).strip()
        }

    def split_coordinator_worker_params(self, params: Dict[str, str]):
        """Split combined CLI params by coordinator and worker config definitions."""
        coordinator_keys = self.get_default_config_keys("coordinator_config.json")
        worker_keys = self.get_default_config_keys("worker_config.json")
        unknown_keys = sorted(
            key
            for key in params.keys()
            if key not in self._DSCLI_ONLY_PARAMS
            and key not in coordinator_keys
            and key not in worker_keys
        )
        if unknown_keys:
            raise ValueError(
                f"Unknown coordinator/worker parameter(s): {', '.join(unknown_keys)}"
            )

        coordinator_params = {
            key: value for key, value in params.items() if key in coordinator_keys
        }
        worker_params = {
            key: value for key, value in params.items() if key in worker_keys
        }
        self.fill_params(worker_params)
        worker_params.setdefault("worker_address", self._DEFAULT_WORKER_ADDRESS)
        return coordinator_params, worker_params

    def parse_cli_args(
        self, cli_args: list, fill_worker_defaults: bool = True
    ) -> Dict[str, str]:
        """
        Parse command line arguments into a dictionary.

        Args:
            cli_args (list): List of command line arguments.
            fill_worker_defaults (bool): Whether to fill worker defaults.

        Returns:
            Dict[str, str]: Dictionary containing parsed parameters.

        Raises:
            ValueError: If there is a mismatch between parameter names and values.
        """
        params = {}
        current_flag = None

        for arg in cli_args:
            if arg.startswith("--"):
                if current_flag:
                    raise ValueError(f"Param {current_flag} is missing a value")
                current_flag = arg[2:]
            else:
                if not current_flag:
                    raise ValueError(f"No parameter name specified: {arg}")
                params[current_flag] = arg
                current_flag = None

        if current_flag:
            raise ValueError(f"Param {current_flag} is missing a value")

        if fill_worker_defaults:
            self.fill_params(params)
        return params

    def fill_params(self, params: Dict[str, str]):
        """Fill the parameters with default values from the worker configuration file.

        Args:
            params: Dictionary to be filled with default parameters.

        Raises:
            ValueError: If the configuration file format is incorrect.
        """
        default_config_path = os.path.join(self._base_dir, "worker_config.json")
        try:
            with open(default_config_path, "r") as f:
                default_config = json.load(f)
        except json.JSONDecodeError as e:
            raise ValueError("The configuration file format is incorrect.") from e
        for key, item in default_config.items():
            if key in self._DSCLI_ONLY_PARAMS or key in params:
                continue
            params[key] = str(item.get("value", ""))
            if not params[key].startswith("./"):
                continue
            if self._home_dir:
                params[key] = os.path.join(self._home_dir, params[key][2:])
            else:
                params[key] = os.path.realpath(util.get_timestamped_path(params[key]))
        if params.get("log_dir"):
            self.logger.info(f"Log directory configured at: {params['log_dir']}")

    def validate_worker_backend_params(self, params: Dict[str, str]):
        """Validate the worker coordination backend selection."""
        configured_backends = [
            name
            for name in ("coordinator_address", "etcd_address")
            if params.get(name)
        ]
        if not configured_backends:
            raise ValueError(
                "Missing required: coordinator_address or etcd_address must be specified"
            )
        if len(configured_backends) > 1:
            raise ValueError("Only one coordination backend can be specified")

    @staticmethod
    def normalize_jemalloc_prof_conf(conf: str, log_dir: str):
        """Validate jemalloc profiling options and derive the profile prefix directory."""
        if not conf.strip():
            raise ValueError("jemalloc_prof_conf cannot be empty")

        entries = []
        values = {}
        for position, item in enumerate(conf.split(","), start=1):
            item = item.strip()
            if not item:
                raise ValueError(
                    f"jemalloc_prof_conf option {position} cannot be empty"
                )
            if ":" not in item:
                raise ValueError(
                    f"Invalid jemalloc_prof_conf option {position}: expected key:value"
                )
            key, value = (part.strip() for part in item.split(":", 1))
            if not key or not value:
                raise ValueError(
                    f"Invalid jemalloc_prof_conf option {position}: key and value are required"
                )
            if key in values:
                raise ValueError(f"Duplicate jemalloc_prof_conf option: {key}")
            values[key] = value
            entries.append((key, value))

        if "prof" in values:
            if values["prof"].lower() != "true":
                raise ValueError(
                    "jemalloc_prof_conf requires prof:true; remove prof or set it to true"
                )
            entries = [
                (key, "true" if key == "prof" else value)
                for key, value in entries
            ]
        else:
            entries.append(("prof", "true"))

        prof_prefix = values.get("prof_prefix")
        prefix_source = "prof_prefix"
        if prof_prefix is None:
            if not log_dir:
                raise ValueError(
                    "log_dir is required when jemalloc_prof_conf does not specify prof_prefix"
                )
            prof_prefix = os.path.join(
                log_dir, "jemalloc", "datasystem_worker"
            )
            prefix_source = "log_dir"
            entries.append(("prof_prefix", prof_prefix))

        prefix_parent = os.path.dirname(prof_prefix)
        if not prefix_parent:
            raise ValueError(
                "prof_prefix must include a directory, for example /path/to/heap/worker"
            )
        prefix_parent = os.path.realpath(prefix_parent)
        prefix_parent = util.valid_safe_path(prefix_parent)
        return (
            ",".join(f"{key}:{value}" for key, value in entries),
            prefix_parent,
            prefix_source,
        )

    @staticmethod
    def ensure_jemalloc_prof_enabled():
        """Reject profiling configuration when the packaged Worker lacks support."""
        if not JEMALLOC_PROF_ENABLED:
            raise ValueError(
                "Jemalloc profiling is not enabled in the current build. "
                "Please rebuild datasystem with 'build.sh -x on' and redeploy."
            )

    @classmethod
    def prepare_jemalloc_prof_env(
        cls, env: Dict[str, str], conf: str, log_dir: str
    ):
        """Set Worker-only jemalloc profiling environment after preparing its output path."""
        cls.ensure_jemalloc_prof_enabled()
        normalized_conf, prefix_parent, prefix_source = (
            cls.normalize_jemalloc_prof_conf(conf, log_dir)
        )
        try:
            os.makedirs(prefix_parent, mode=0o750, exist_ok=True)
        except OSError as err:
            raise ValueError(
                f"Failed to prepare jemalloc profile directory from {prefix_source}: "
                f"{prefix_parent} ({err.strerror})"
            ) from err
        if not os.path.isdir(prefix_parent) or not os.access(
            prefix_parent, os.W_OK | os.X_OK
        ):
            raise ValueError(
                f"The jemalloc profile directory from {prefix_source} is not writable: "
                f"{prefix_parent}"
            )
        env["MALLOC_CONF"] = normalized_conf

    @staticmethod
    def is_retryable_worker_store_lock_error(output: str) -> bool:
        """Return true when the local metadata store lock is temporarily unavailable."""
        normalized = output.lower()
        if "lock file:" not in normalized:
            return False
        if "resource temporarily unavailable" not in normalized:
            return False
        return Command.contains_any_token(
            normalized, ("cannot open the key/value store", "kv store error")
        )

    @staticmethod
    def is_locked_by_another_process(lock_path: str, fcntl_module) -> bool:
        """Return true when a POSIX lock file is held by another process."""
        try:
            with open(lock_path, "a", encoding="utf-8") as lock_file:
                try:
                    fcntl_module.lockf(
                        lock_file, fcntl_module.LOCK_EX | fcntl_module.LOCK_NB
                    )
                    fcntl_module.lockf(lock_file, fcntl_module.LOCK_UN)
                except OSError as err:
                    return err.errno in (errno.EACCES, errno.EAGAIN)
        except OSError:
            return False
        return False

    @staticmethod
    def is_worker_store_lock_unavailable(params: Dict[str, str]) -> bool:
        """Return true when another process holds the worker RocksDB LOCK file."""
        rocksdb_store_dir = params.get("rocksdb_store_dir")
        if not rocksdb_store_dir:
            return False
        lock_path = os.path.join(rocksdb_store_dir, "LOCK")
        if not os.path.exists(lock_path):
            return False
        try:
            import fcntl  # pylint: disable=import-outside-toplevel
        except ImportError:
            return False
        return Command.is_locked_by_another_process(lock_path, fcntl)

    @staticmethod
    def contains_any_token(output: str, tokens) -> bool:
        """Return true when any token is present in output."""
        return any(token in output for token in tokens)

    @staticmethod
    def is_worker_address_conflict_error(output: str) -> bool:
        """Return true when worker startup output reports an address bind conflict."""
        normalized = output.lower()
        if "eaddrinuse" in normalized:
            return True
        if "already in use" in normalized:
            return Command.contains_any_token(
                normalized, ("address", "port", "bind")
            )
        if "bind" not in normalized:
            return False
        return Command.contains_any_token(normalized, ("errno = 98", "errno 98"))

    @staticmethod
    def format_worker_address_conflict(params: Dict[str, str]) -> str:
        """Build a clear worker address conflict message."""
        bind_address = params.get("bind_address") or params.get("worker_address")
        worker_address = params.get("worker_address")
        detail_msg = ""
        if worker_address == bind_address:
            worker_address = None
        if worker_address:
            detail_msg = f" (worker_address={worker_address})"
        return (
            f"Worker address {bind_address} is already in use{detail_msg}. "
            "Please stop the existing worker first or use a different "
            "worker_address/bind_address."
        )

    @staticmethod
    def format_worker_store_lock_conflict(
        params: Dict[str, str], retry_count: int = 0
    ) -> str:
        """Build a clear worker metadata store lock conflict message."""
        details = []
        rocksdb_store_dir = params.get("rocksdb_store_dir")
        if rocksdb_store_dir:
            details.append(f"rocksdb_store_dir={rocksdb_store_dir}")
        worker_address = params.get("worker_address")
        if worker_address:
            details.append(f"worker_address={worker_address}")
        detail_msg = f" ({', '.join(details)})" if details else ""
        retry_msg = f" after {retry_count} startup retries" if retry_count else ""
        return (
            f"Worker metadata store lock is unavailable{detail_msg}{retry_msg}. "
            "The previous worker may still be releasing RocksDB resources, or another "
            "worker may be using the same store. Please wait for cleanup to finish, "
            "stop the existing worker if it is still running, or use a different "
            "worker_address/rocksdb_store_dir."
        )

    def handle_exited_worker_start(
        self,
        params: Dict[str, str],
        process: subprocess.Popen,
        retry_count: int,
        retryable_store_lock: bool,
    ) -> int:
        """Classify worker process exit while dscli waits for the worker probe file."""
        return_code = process.poll()
        if return_code is None:
            return retry_count
        stdout, stderr = process.communicate(timeout=10)
        output = stdout + stderr
        if self.is_worker_address_conflict_error(output):
            raise WorkerResourceConflictError(
                self.format_worker_address_conflict(params)
            )
        if self.is_retryable_worker_store_lock_error(output):
            next_retry_count = retry_count + 1
            if retryable_store_lock:
                self.logger.warning(
                    "Worker metadata store lock is unavailable; retrying startup."
                )
                return next_retry_count
            raise WorkerResourceConflictError(
                self.format_worker_store_lock_conflict(params, next_retry_count)
            )
        self.logger.error(
            f"[  FAILED  ] Worker exited with code {return_code}\n output: {output}"
        )
        raise RuntimeError(
            f"Worker service exited abnormally with code {return_code}"
        )

    def start_worker(
        self,
        params: Dict[str, str],
        use_ums: bool,
        use_numactl: bool = False,
        numactl_opts: Optional[Dict[str, Any]] = None,
        jemalloc_prof_conf: Optional[str] = None,
    ):
        """
        Start the datasystem worker service with specified parameters.

        Args:
            params (Dict[str, str]): Dictionary containing worker configuration parameters.
            use_ums: bool , true when params contain numactl parameters
            numactl_opts: numactl options dict
        Raises:
            ValueError: If required parameters are missing.
            RuntimeError: If the worker service fails to start or exits abnormally.
        """
        if jemalloc_prof_conf is not None:
            self.ensure_jemalloc_prof_enabled()
        self.validate_worker_backend_params(params)
        worker_address = params.get("worker_address")
        if not worker_address:
            raise ValueError("Missing required: worker_address must be specified")
        bind_address = params.get("bind_address") or worker_address
        util.is_valid_address_port(bind_address)
        if self.is_tcp_ready(bind_address):
            raise WorkerResourceConflictError(
                self.format_worker_address_conflict(params)
            )

        cmd = self.build_command(params, use_ums, use_numactl, numactl_opts)
        lib_dir = os.path.join(self._base_dir, "lib")
        env = os.environ.copy()
        env["LD_LIBRARY_PATH"] = f"{lib_dir}:{env.get('LD_LIBRARY_PATH', '')}"
        if jemalloc_prof_conf is not None:
            self.prepare_jemalloc_prof_env(
                env, jemalloc_prof_conf, params.get("log_dir", "")
            )
        try:
            health_check_path = params.get("health_check_path")
            if not health_check_path:
                raise RuntimeError("health_check_path is empty")
            health_check_path = os.path.abspath(health_check_path)
            health_check_path = self.valid_safe_path(health_check_path)
            if os.path.exists(health_check_path) and os.path.isfile(health_check_path):
                os.remove(health_check_path)
            deadline = time.monotonic() + self._timeout
            last_store_lock_conflict = False
            store_lock_retry_count = 0
            while time.monotonic() < deadline:
                if self.is_worker_store_lock_unavailable(params):
                    last_store_lock_conflict = True
                    store_lock_retry_count += 1
                    self.logger.warning(
                        "Worker metadata store lock is unavailable; retrying startup."
                    )
                    time.sleep(
                        min(
                            self._WORKER_STORE_LOCK_RETRY_INTERVAL_SECONDS,
                            max(0, deadline - time.monotonic()),
                        )
                    )
                    continue
                process = subprocess.Popen(
                    cmd,
                    env=env,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                    start_new_session=True,
                )
                self.logger.info(f"Starting worker service with PID: {process.pid}")
                retry_start = False
                while time.monotonic() < deadline:
                    return_code = process.poll()
                    if return_code is not None:
                        next_retry_count = self.handle_exited_worker_start(
                            params,
                            process,
                            store_lock_retry_count,
                            retryable_store_lock=True,
                        )
                        if next_retry_count > store_lock_retry_count:
                            last_store_lock_conflict = True
                            store_lock_retry_count = next_retry_count
                            retry_start = True
                            break
                    if os.path.exists(health_check_path):
                        self.logger.info(
                            "[  OK  ] Start worker service @ {} success, PID: {}".format(
                                params["worker_address"], process.pid
                            )
                        )
                        return
                    time.sleep(min(1, max(0, deadline - time.monotonic())))
                if not retry_start:
                    return_code = process.poll()
                    if return_code is not None:
                        self.handle_exited_worker_start(
                            params,
                            process,
                            store_lock_retry_count,
                            retryable_store_lock=False,
                        )
                if retry_start:
                    time.sleep(
                        min(
                            self._WORKER_STORE_LOCK_RETRY_INTERVAL_SECONDS,
                            max(0, deadline - time.monotonic()),
                        )
                    )
                    continue
                self.logger.error(
                    f"[  FAILED  ] Worker service is not ready within {self._timeout} seconds"
                )
                try:
                    os.kill(process.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                raise RuntimeError("Worker service startup timeout")
            if last_store_lock_conflict:
                raise WorkerResourceConflictError(
                    self.format_worker_store_lock_conflict(params, store_lock_retry_count)
                )
            raise RuntimeError("Worker service startup timeout")

        except WorkerResourceConflictError as e:
            self.logger.error(
                "[  FAILED  ] Start worker service @ {} failed: {}".format(
                    params["worker_address"], e
                )
            )
            raise
        except Exception as e:
            message = str(e)
            self.logger.error(
                "[  FAILED  ] Start worker service @ {} failed: {}".format(
                    params["worker_address"], message
                )
            )
            raise RuntimeError("The worker service exited abnormally") from e

    def start_coordinator(self, params: Dict[str, str]) -> int:
        """Start the datasystem coordinator service and wait until it accepts connections."""
        coordinator_address = params.get("coordinator_address")
        if not coordinator_address:
            raise ValueError("Missing required: coordinator_address must be specified")
        util.is_valid_address_port(coordinator_address)

        if self.is_tcp_ready(coordinator_address):
            raise RuntimeError(f"Coordinator address {coordinator_address} is already in use")

        cmd = self.build_coordinator_command(params)
        lib_dir = os.path.join(self._base_dir, "lib")
        env = os.environ.copy()
        env["LD_LIBRARY_PATH"] = f"{lib_dir}:{env.get('LD_LIBRARY_PATH', '')}"
        try:
            process = subprocess.Popen(
                cmd,
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                start_new_session=True,
            )
            self.logger.info(f"Starting coordinator service with PID: {process.pid}")
            for _ in range(self._timeout):
                return_code = process.poll()
                if return_code is not None:
                    stdout, stderr = process.communicate(timeout=10)
                    self.logger.error(
                        f"[  FAILED  ] Coordinator exited with code {return_code}\n output: {stdout + stderr}"
                    )
                    raise RuntimeError(
                        f"Coordinator service exited abnormally with code {return_code}"
                    )
                if self.is_tcp_ready(coordinator_address):
                    return_code = process.poll()
                    if return_code is not None:
                        stdout, stderr = process.communicate(timeout=10)
                        self.logger.error(
                            f"[  FAILED  ] Coordinator exited with code {return_code}\n output: {stdout + stderr}"
                        )
                        raise RuntimeError(
                            f"Coordinator service exited abnormally with code {return_code}"
                        )
                    self.logger.info(
                        "[  OK  ] Start coordinator service @ {} success, PID: {}".format(
                            coordinator_address, process.pid
                        )
                    )
                    return process.pid
                time.sleep(1)
            self.logger.error(
                f"[  FAILED  ] Coordinator service is not ready within {self._timeout} seconds"
            )
            try:
                os.kill(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            raise RuntimeError("Coordinator service startup timeout")
        except Exception as e:
            self.logger.error(
                "[  FAILED  ] Start coordinator service @ {} failed: {}".format(
                    coordinator_address, e
                )
            )
            raise RuntimeError("The coordinator service exited abnormally") from e

    def is_tcp_ready(self, address: str) -> bool:
        """Return whether a host:port address accepts a TCP connection."""
        host, port = self.split_address(address)
        try:
            with socket.create_connection(
                (host, port), timeout=self._READY_CONNECT_TIMEOUT_SECONDS
            ):
                return True
        except OSError:
            return False

    def split_address(self, address: str):
        """Split an IPv4 host:port address."""
        pos = address.rfind(":")
        return address[:pos].strip("[]"), int(address[pos + 1 :])

    def kill_started_process(self, pid: Optional[int]):
        """Best-effort cleanup for a process started by this command."""
        if not pid:
            return
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            return
        except PermissionError as e:
            self.logger.warning(
                f"Failed to stop coordinator after worker startup failure: {e}"
            )
            return

        deadline = time.monotonic() + self._CLEANUP_WAIT_SECONDS
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                return
            except PermissionError:
                break
            time.sleep(self._CLEANUP_CHECK_INTERVAL_SECONDS)

        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            return
        except PermissionError as e:
            self.logger.warning(
                f"Failed to force stop coordinator after worker startup failure: {e}"
            )

    def process_params(self, params: Dict[str, str], excluded_params=None):
        """Yield validated process parameters excluding dscli-only keys."""
        excluded = set(excluded_params or set()) | self._DSCLI_ONLY_PARAMS
        for k, v in params.items():
            if k in excluded or not str(v).strip():
                continue
            if k == self._KV_EVENTS_CONFIG_PARAM:
                validated_value = self.validate_worker_param_value(k, v)
            else:
                validated_value = util.validate_no_injection(v)
            yield util.validate_no_injection(k), validated_value

    def build_command(
        self,
        params: Dict[str, str],
        use_ums: bool,
        use_numactl: bool = False,
        numactl_opts: Optional[Dict[str, Any]] = None,
    ) -> list:
        """
        Construct the command line parameters for starting the worker.

        Args:
            params (Dict[str, str]): Dictionary containing worker configuration parameters.

        Returns:
            list: List of command line arguments.
        """
        cmd = []
        if use_ums:
            ums_run_path = shutil.which("ums_run")
            if not ums_run_path:
                raise RuntimeError(
                    "ums_run is not installed on this host. Please install it first"
                )
            cmd.append(ums_run_path)
        if use_numactl:
            numactl_path = shutil.which("numactl")
            if not numactl_path:
                raise RuntimeError(
                    "numactl is not installed on this host. Please install it first"
                )
            cmd.append("numactl")
            for key in [
                "cpunodebind",
                "physcpubind",
                "interleave",
                "preferred",
                "membind",
            ]:
                val = (numactl_opts or {}).get(key)
                if val is not None:
                    val = util.validate_no_injection(str(val))
                    cmd.append(f"--{key}={val}")
            if (numactl_opts or {}).get("localalloc"):
                cmd.append("--localalloc")
        worker_bin = util.validate_no_injection(
            os.path.abspath(os.path.join(self._base_dir, "datasystem_worker"))
        )
        cmd.append(worker_bin)

        for k, v in self.process_params(params):
            cmd.append(f"--{k}={v}")
        cmd_str = " ".join(cmd)
        if use_numactl:
            self.logger.info(f"Starting with numactl command: {cmd_str}")
        return cmd

    def build_coordinator_command(self, params: Dict[str, str]) -> list:
        """Construct the command line parameters for starting the coordinator."""
        coordinator_bin = util.validate_no_injection(
            os.path.abspath(os.path.join(self._base_dir, "datasystem_coordinator"))
        )
        cmd = [coordinator_bin]
        for k, v in self.process_params(params, self._COORDINATOR_FILTERED_PARAMS):
            cmd.append(f"--{k}={v}")
        return cmd

    def validate_worker_param_value(self, key: str, value: str) -> str:
        if key != self._KV_EVENTS_CONFIG_PARAM:
            return util.validate_no_injection(value)
        try:
            config = json.loads(value)
        except json.JSONDecodeError as e:
            raise ValueError("kv_events_config must be a valid JSON object string") from e
        if not isinstance(config, dict):
            raise ValueError("kv_events_config must be a JSON object")
        for item in config.values():
            if isinstance(item, str):
                util.validate_no_injection(item)
        return value
