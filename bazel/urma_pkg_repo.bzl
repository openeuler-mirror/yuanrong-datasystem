"""URMA SDK external repository.

Two modes controlled by the URMA_PKG_URL environment variable:
  - URMA_PKG_URL set    : download the package, auto-locate headers,
                          restructure headers into ub/umdk/urma/ if needed
  - URMA_PKG_URL empty  : use system-installed URMA SDK (/usr/include)

The URMA_PKG_URL / URMA_PKG_SHA256 values are injected via .bazelrc:
    build --repo_env=URMA_PKG_URL=<url>
    build --repo_env=URMA_PKG_SHA256=<sha256>
Comment them out to fall back to the system-installed URMA SDK.

The package archive type is auto-detected from the URL file extension, so
.zip, .tar.gz, .tar.bz2 and .tar.xz are all supported. This matches the
CMake download path (cmake/external_libs/urma.cmake -> FetchContent_Populate),
which also auto-detects the archive type. Keep the URL ending with one of
these extensions; URLs without a recognizable extension are not supported.

Modeled after bazel/cuda_local_repo.bzl.
"""

def _find_file_via_shell(repository_ctx, root, filename):
    """Find a file by name under root using shell 'find'.

    Returns the path string relative to the repo root, or empty string.
    Searches for regular files and symlinks.
    """
    result = repository_ctx.execute(
        ["find", root, "-name", filename, "-type", "f", "-o", "-name", filename, "-type", "l"],
        quiet = True,
    )
    if result.return_code != 0:
        return ""
    lines = result.stdout.strip().split("\n")
    for line in lines:
        line = line.strip()
        if line:
            return line
    return ""

def _urma_pkg_repository_impl(repository_ctx):
    urma_pkg_url = repository_ctx.os.environ.get("URMA_PKG_URL", "")
    urma_pkg_sha256 = repository_ctx.os.environ.get("URMA_PKG_SHA256", "")

    if urma_pkg_url != "":
        # --- Download package ---
        if urma_pkg_sha256 == "":
            fail("URMA_PKG_SHA256 must be set when URMA_PKG_URL is set "
                 + "(downloading without checksum is unsafe)")
        repository_ctx.download_and_extract(
            urma_pkg_url,
            sha256 = urma_pkg_sha256,
            output = "archive",
        )

        # Auto-locate include root: find urma_api.h anchor.
        # The package may ship headers flat (urma_api.h in some include/ dir)
        # or already under ub/umdk/urma/. If flat, restructure into
        # ub/umdk/urma/ to match #include <ub/umdk/urma/*.h>.
        urma_api_path = _find_file_via_shell(repository_ctx, "archive", "urma_api.h")
        if urma_api_path == "":
            fail("urma_api.h not found in downloaded URMA package")

        include_dir = repository_ctx.path(urma_api_path).dirname
    else:
        include_dir = repository_ctx.path("/usr/include/ub/umdk/urma")

    if include_dir.exists:
        repository_ctx.symlink(include_dir, "sdk/ub/umdk/urma")
    source = "system"
    if urma_pkg_url:
        filename = urma_pkg_url.split("?")[0].split("#")[0].split("/")[-1]
        source = "downloaded ({})".format(filename) if filename else "downloaded"
    repository_ctx.file("source", source)
    repository_ctx.file("BUILD.bazel", """
package(default_visibility = ["//visibility:public"])

cc_library(
    name = "urma",
    hdrs = glob(["sdk/ub/umdk/urma/*.h"]),
    includes = ["sdk"],
)
""")

urma_pkg_repository = repository_rule(
    implementation = _urma_pkg_repository_impl,
    local = True,
    environ = ["URMA_PKG_URL", "URMA_PKG_SHA256"],
)
