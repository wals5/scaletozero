GO ?= go
KUBEBUILDER_ASSETS ?= $(HOME)/.local/opt/scaletozero/envtest-1.31.0
IMAGE ?= scaletozero:dev
CA_BUNDLE ?= /etc/ssl/certs/ca-certificates.crt

.PHONY: build test vet race coverage integration e2e image smoke kind check

build:
	CGO_ENABLED=0 GOOS=linux $(GO) build -trimpath -o bin/ ./cmd/...

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

race:
	$(GO) test -race ./...

coverage:
	$(GO) test -coverpkg=./... -coverprofile=coverage.out ./...
	$(GO) tool cover -func=coverage.out | tail -1

integration:
	@test -x "$(KUBEBUILDER_ASSETS)/kube-apiserver" && test -x "$(KUBEBUILDER_ASSETS)/etcd" || (echo 'Set KUBEBUILDER_ASSETS to the envtest bin directory'; exit 1)
	KUBEBUILDER_ASSETS="$(KUBEBUILDER_ASSETS)" $(GO) test -count=1 -tags=integration ./internal/kuberuntime

e2e: build zero-cycle-test
	python3 tests/local_e2e.py
	python3 tests/recovery_e2e.py
	python3 tests/engine_e2e.py
	python3 tests/command_e2e.py
	python3 tests/cli_e2e.py
	python3 -B tests/service_e2e.py
	python3 -B tests/oci_pack.py

image: build
	install -m 0644 "$(CA_BUNDLE)" bin/ca-certificates.crt
	docker build -t $(IMAGE) .

smoke: image
	IMAGE="$(IMAGE)" bash tests/container.sh

kind: image
	bash tests/kind.sh

check: vet race e2e

.PHONY: oci-test vm vm-test vm-bench vm-migration-bench vm-initrd vm-test-initrd vm-kernel
vm-kernel: bin/vm/bzImage

bin/vm/bzImage: vm/guest/kernel.config vm/guest/build-kernel.sh
	bash vm/guest/build-kernel.sh

vm-initrd:
	CA_BUNDLE="$(CA_BUNDLE)" bash vm/guest/build-initramfs.sh

vm: build vm-kernel vm-initrd

vm-test-initrd:
	mkdir -p bin/vm
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 $(GO) build -trimpath -ldflags="-s -w" -o bin/vm/pressure-engine ./tests/pressureengine
	VM_ENGINE="$(CURDIR)/bin/vm/pressure-engine" STZ_INITRD_OUTPUT=bin/vm/pressure.cpio.gz CA_BUNDLE="$(CA_BUNDLE)" bash vm/guest/build-initramfs.sh

vm-test: vm vm-test-initrd
	$(GO) test -p 1 -race -count=1 -timeout=10m -v -tags=vmtest ./internal/vm/network ./internal/vmruntime ./cmd/scaletozero

STZ_WAKE_TRIALS ?= 5
vm-bench: vm
	STZ_WAKE_TRIALS="$(STZ_WAKE_TRIALS)" $(GO) test -count=1 -timeout=10m -v -tags=vmtest -run '^TestVM(WakeLatency|WarmPool)$$' ./cmd/scaletozero

STZ_MIGRATION_TRIALS ?= 7
vm-migration-bench: build vm-kernel vm-test-initrd
	STZ_MIGRATION_TRIALS="$(STZ_MIGRATION_TRIALS)" $(GO) test -count=1 -timeout=10m -v -tags=vmtest -run '^TestVMMigrationLatency$$' ./cmd/scaletozero

oci-test: image vm-kernel
	python3 -B tests/oci_pack.py
	IMAGE="$(IMAGE)" python3 -B tests/oci_container.py
	python3 -B tests/oci_vm.py

.PHONY: zero-cycle-test analytics-test analytics-vm-test sql-migration-test
ZERO_CYCLES ?= 10
zero-cycle-test: build
	python3 -B tests/zero_cycles.py --cycles "$(ZERO_CYCLES)"

analytics-test: build
	python3 -B tests/analytics_e2e.py

analytics-vm-test: build vm-kernel
	python3 -B tests/analytics_vm.py

sql-migration-test: build $(if $(SQL_HOSTS),,vm-kernel)
	GO="$(GO)" python3 -B tests/analytics_vm.py --migration \
		$(if $(SQL_ENGINE),--engine "$(SQL_ENGINE)") \
		$(if $(SQL_HOSTS),--hosts "$(SQL_HOSTS)") $(if $(SQL_IMAGE_DIR),--image-dir "$(SQL_IMAGE_DIR)")
