# Test Implementation Playbook

## Metadata

- Status:
  - `active`
- Feature scope:
  - mixed
- Owning module or area:
  - `quality.tests-and-reproduction`
- Primary code paths:
  - `tests`
  - `tests/ut/CMakeLists.txt`
  - `tests/st/CMakeLists.txt`
  - `cmake/scripts/GoogleTestToCTest.cmake`
  - `scripts/build_cmake.sh`
  - `scripts/build_bazel.sh`
- Related module docs:
  - `../../../modules/quality/tests-and-reproduction.md`
  - `../../../modules/quality/build-test-debug.md`
- Related design docs:
  - `../../../modules/quality/test-suite-design.md`
- Related tests or validation entrypoints:
  - `bash build.sh -t build`
  - `bash build.sh -t run_cases -l <label>`
  - `ctest -R <test_suite.test_name>`
  - `bash build.sh -t run_python`
  - `bash build.sh -t run_example`
- Last verified against source:
  - `2026-05-05`

## Purpose

- Why this playbook exists:
  - make test additions and reproduction changes follow the repository's actual harness.
- What change class it standardizes:
  - adding C++ gtests, Python unittests, example smoke checks, or module-specific reproduction coverage.
- What risks it is meant to reduce:
  - putting a test in the wrong binary, creating misleading CTest labels, missing service/package prerequisites, or
    validating only one build system when both CMake and Bazel matter.

## When To Use This Playbook

- Use when:
  - adding or moving tests under `tests`;
  - choosing a validation path for a bugfix;
  - reviewing whether a change has adequate UT, ST, Python, or example coverage.
- Do not use when:
  - the task only changes product code and the module doc already gives exact test commands.
- Escalate to design-first review when:
  - a change needs new test binary partitioning;
  - a new label or prefix convention is proposed;
  - tests require a new service lifecycle, external dependency, or persistent test data model.

## Preconditions

- Required context to read first:
  - `../../../modules/quality/tests-and-reproduction.md`
  - `../../../modules/quality/test-suite-design.md`
  - owning production module doc for the behavior under test
- Required source files to inspect first:
  - nearest existing tests in the same product area;
  - relevant `tests/*/CMakeLists.txt` or `BUILD.bazel`;
  - `cmake/scripts/GoogleTestToCTest.cmake` when changing prefixes or labels.
- Required assumptions to verify before coding:
  - whether the behavior can be isolated in UT or needs ST services;
  - whether Python/example/package validation is required;
  - whether the touched code path is built by both CMake and Bazel.

## Risk Classification

| Risk Area | Question to answer before implementation | Low-risk signal | Escalation signal |
| --- | --- | --- | --- |
| binary placement | Which test binary will own this source file? | nearby tests already compile into the desired target | CMake filters would route the file to a different bucket |
| labels | Which CTest labels will be generated? | existing prefix and directory convention matches intent | new prefix, disabled test, or serial behavior is needed |
| runtime lifecycle | Does the test need worker/master/client processes? | pure local component test | cluster, Coordinator, package, Python, or example lifecycle required |
| build systems | Does the area have Bazel and CMake coverage? | touched area is CMake-only or Bazel-only | both build files need aligned targets |
| stability | Can it run under randomized parallel CTest? | no shared ports, global state, or long runtime | needs `EXCLUSIVE_`, generated assets, or high timeout |

## Source Verification Checklist

- [ ] confirm the nearest existing tests and their owning binary
- [ ] confirm CMake file glob/filter behavior for the new file path
- [ ] confirm generated labels from path, executable name, and prefixes
- [ ] confirm service, package, and environment prerequisites
- [ ] confirm whether Bazel targets also need updates

## Implementation Plan

1. Choose UT, ST, Python, example, or perf coverage based on the behavior boundary.
2. Put new C++ tests under the directory that maps to the intended binary.
3. Add CMake or Bazel target changes only when existing globs/targets do not already include the file.
4. Do not add ordinary test sources to shared OBJECT targets. Those targets are reserved for common entrypoints and
   helpers used by multiple test binaries.
5. Reuse existing helper targets such as `cluster` when a new test binary needs the same shared ST cluster machinery;
   only add the helper sources directly when a target needs different compile definitions.
6. For ST service ports, use allocator-backed `ExternalClusterTest::GetFreePort()` or the shared shell helper path;
   do not add ad hoc random-port or `netstat` parsing logic.
7. Keep `tests/ut/common.h` and `tests/st/common.h` as light fixture/assertion entrypoints. New test files should
   include concrete dependencies such as `datasystem/common/util/random_data.h`, `securec.h`, or ST cluster headers
   directly instead of relying on common headers to re-export them.
8. Keep shared ST/UT helper headers narrow. If a helper needs heavy implementation-only dependencies such as Coordinator
   clients, hash-ring protos, concrete object/kv client implementations, timers, or synchronization helpers, move the
   helper body into a `.cpp` that is compiled through the shared helper OBJECT target, and add direct includes only in
   the `.cpp` or concrete test files that use those symbols.
9. When adding helper `.cpp` files under globbed ST/UT directories, verify the file is not compiled twice: once through
   the shared helper OBJECT target and again through the normal test-source glob. Add an explicit CMake filter when the
   helper source is intentionally owned by the shared target.
10. Use `LEVEL1_` or `EXCLUSIVE_` only when runtime, duration, or shared-state behavior requires it.
11. Prefer narrow `ctest -R` validation first, then the relevant label or package-level command.
12. Update module context when the new test reveals a stable reproduction path future agents should reuse.

## Guardrails

- Must preserve:
  - existing prefix semantics for `DISABLED_`, `EXCLUSIVE_`, `LEVEL1_`, and `LEVEL2_`;
  - CTest label behavior generated by `GoogleTestToCTest.cmake`;
  - glob/filter based test discovery for normal UT/ST additions;
  - ST port allocation through the shared allocator and its `/tmp/datasystem-st-ports-${UID}` lease model;
  - Python tests' package and service startup assumptions.
- Must not change without explicit review:
  - generated CTest naming semantics;
  - test binary partitioning in `tests/ut/CMakeLists.txt` or `tests/st/CMakeLists.txt`;
  - global `build.sh -t` behavior.
- Must verify in source before claiming:
  - whether a test is UT or ST;
  - whether `run_python` or `run_example` is part of a normal validation path;
  - whether Bazel test coverage mirrors CMake coverage.

## Validation Plan

- Fast checks:
  - `bash build.sh -t build`
  - `ctest -R <test_suite.test_name>`
- Representative checks:
  - `bash build.sh -t run_cases -l ut`
  - `bash build.sh -t run_cases -l st`
  - `bash build.sh -t run_cases -l "object level0"`
  - `bash build.sh -t run_cases -l "stream level0"`
- Package/runtime checks:
  - `bash build.sh -t run_python`
  - `bash build.sh -t run_example`
- Negative-path verification:
  - check that disabled tests are intentionally disabled;
  - check that long or shared-state tests are `LEVEL1_` or `EXCLUSIVE_` when needed.

## Review Checklist

- [ ] test location maps to the intended binary
- [ ] labels and prefixes match runtime cost and parallel-safety expectations
- [ ] service/package prerequisites are covered
- [ ] CMake and Bazel target coverage were checked when relevant
- [ ] context docs were updated for reusable reproduction paths

## Context Update Requirements

- Module docs to update:
  - `../../../modules/quality/tests-and-reproduction.md`
  - owning production module doc when the test becomes the canonical reproduction path
- Design docs to update:
  - `../../../modules/quality/test-suite-design.md` if harness semantics change
- Additional playbooks to update:
  - this file if test addition workflow or validation commands change

## Pending Verification

- Curated minimal smoke subsets per major production module are still pending.
