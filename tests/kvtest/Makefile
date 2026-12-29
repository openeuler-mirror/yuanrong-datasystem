# Makefile for kvtest
#
# Targets:
#   package  - Assemble binary + scripts + configs into output/
#   clean    - Remove output/

BAZEL_SDK_DIR ?= $(PWD)/../../output/cpp
OUTPUT := output

.PHONY: package clean

package:
	@if [ ! -f build/kvtest ]; then echo "ERROR: build/kvtest not found. Run build.sh first."; exit 1; fi
	@mkdir -p $(OUTPUT)/lib $(OUTPUT)/config $(OUTPUT)/tools
	@cp -f build/kvtest $(OUTPUT)/
	@cp -f build/coordinator_test $(OUTPUT)/ 2>/dev/null || echo "WARNING: coordinator_test not found"
	@cp -f build/worker_test $(OUTPUT)/ 2>/dev/null || echo "WARNING: worker_test not found"
	@rm -f $(OUTPUT)/lib/libjemalloc.so.2
	@if [ -d build/lib ]; then cp -fL build/lib/*.so* $(OUTPUT)/lib/ 2>/dev/null || true; fi
	@rm -f $(OUTPUT)/lib/liburma*.so* $(OUTPUT)/lib/libummu.so* $(OUTPUT)/lib/libtpsa.so*
	@cp deploy_client.py deploy_common.py fs_check.py fs_bench.py fs_report.py log_collect.py deploy_pods.py deploy_jf.py parse_resource.py tools/procmon.py tools/standalone_launcher.py VERSION $(OUTPUT)/
	@cp tools/fs_mount_probe.py tools/fs_workload.py tools/fs_fixture.py tools/build_redis_afs.sh $(OUTPUT)/tools/
	@cp src/mock_jf_server.py $(OUTPUT)/ 2>/dev/null || true
	@cp tests/test_deploy.sh tests/test_standalone_mode.sh tests/test_jf_resilience.sh $(OUTPUT)/ 2>/dev/null || true
	@cp config/config.json.example $(OUTPUT)/config/
	@cp config/config.cuda.json.example $(OUTPUT)/config/
	@cp config/deploy.json.example $(OUTPUT)/config/
	@echo "Packaged to $(OUTPUT)/:"
	@ls -R $(OUTPUT)

clean:
	rm -rf $(OUTPUT)
