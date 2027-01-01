//
// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//

module github.com/apache/yunikorn-k8shim

go 1.27

require (
	github.com/apache/yunikorn-core v0.0.0-20261210081321-f6b0d4f28f31
	github.com/apache/yunikorn-scheduler-interface v0.0.0-20261210040725-dff9779773e5
	github.com/google/go-cmp v0.7.0
	github.com/looplab/fsm v1.0.4
	github.com/onsi/ginkgo/v2 v2.36.0
	github.com/onsi/gomega v1.45.0
	github.com/prometheus/client_golang v1.25.0
	github.com/sasha-s/go-deadlock v0.3.9
	go.uber.org/goleak v1.3.0
	go.uber.org/zap v1.28.0
	go.yaml.in/yaml/v3 v3.0.6
	gotest.tools/v3 v3.5.2
	k8s.io/api v0.37.4
	k8s.io/apimachinery v0.37.4
	k8s.io/apiserver v0.37.4
	k8s.io/cli-runtime v0.37.4
	k8s.io/client-go v0.37.4
	k8s.io/component-base v0.37.4
	k8s.io/component-helpers v0.37.4
	k8s.io/dynamic-resource-allocation v0.37.4
	k8s.io/klog/v2 v2.140.0
	k8s.io/kube-scheduler v0.37.4
	k8s.io/kubernetes v1.37.4
	k8s.io/streaming v0.37.4
)

require (
	cel.dev/expr v0.25.3 // indirect
	github.com/Azure/go-ansiterm v0.0.0-20250102033503-faa5f7b0171c // indirect
	github.com/Azure/go-ntlmssp v0.1.1 // indirect
	github.com/Masterminds/semver/v3 v3.5.0 // indirect
	github.com/antlr4-go/antlr/v4 v4.13.1 // indirect
	github.com/beorn7/perks v1.0.1 // indirect
	github.com/blang/semver/v4 v4.0.0 // indirect
	github.com/cespare/xxhash/v2 v2.3.0 // indirect
	github.com/davecgh/go-spew v1.1.2-0.20180830191138-d8f796af33cc // indirect
	github.com/emicklei/go-restful/v3 v3.13.0 // indirect
	github.com/fxamacker/cbor/v2 v2.9.2 // indirect
	github.com/go-asn1-ber/asn1-ber v1.5.8 // indirect
	github.com/go-errors/errors v1.5.1 // indirect
	github.com/go-ldap/ldap/v3 v3.4.15 // indirect
	github.com/go-logr/logr v1.4.4 // indirect
	github.com/go-openapi/jsonpointer v1.0.0 // indirect
	github.com/go-openapi/jsonreference v1.0.0 // indirect
	github.com/go-openapi/swag v0.28.0 // indirect
	github.com/go-openapi/swag/cmdutils v0.28.0 // indirect
	github.com/go-openapi/swag/conv v0.28.0 // indirect
	github.com/go-openapi/swag/fileutils v0.28.0 // indirect
	github.com/go-openapi/swag/jsonutils v0.28.0 // indirect
	github.com/go-openapi/swag/loading v0.28.0 // indirect
	github.com/go-openapi/swag/mangling v0.28.0 // indirect
	github.com/go-openapi/swag/netutils v0.28.0 // indirect
	github.com/go-openapi/swag/pools v0.28.0 // indirect
	github.com/go-openapi/swag/stringutils v0.28.0 // indirect
	github.com/go-openapi/swag/typeutils v0.28.0 // indirect
	github.com/go-openapi/swag/yamlutils v0.28.0 // indirect
	github.com/go-task/slim-sprig/v3 v3.0.0 // indirect
	github.com/google/btree v1.1.3 // indirect
	github.com/google/cel-go v0.31.0 // indirect
	github.com/google/gnostic-models v0.7.1 // indirect
	github.com/google/pprof v0.0.0-20261207092506-5fc685c84086 // indirect
	github.com/google/uuid v1.6.0 // indirect
	github.com/gorilla/websocket v1.5.4-0.20250319132907-e064f32e3674 // indirect
	github.com/inconshreveable/mousetrap v1.1.0 // indirect
	github.com/json-iterator/go v1.1.12 // indirect
	github.com/julienschmidt/httprouter v1.3.0 // indirect
	github.com/liggitt/tabwriter v0.0.0-20181228230101-89fcab3d43de // indirect
	github.com/moby/spdystream v0.5.1 // indirect
	github.com/moby/term v0.5.2 // indirect
	github.com/modern-go/concurrent v0.0.0-20180306012644-bacd9c7ef1dd // indirect
	github.com/modern-go/reflect2 v1.0.3-0.20250322232337-35a7c28c31ee // indirect
	github.com/monochromegane/go-gitignore v0.0.0-20200626010858-205db1a8cc00 // indirect
	github.com/munnerz/goautoneg v0.0.0-20191010083416-a7dc8b61c822 // indirect
	github.com/pandatix/go-abnf v0.5.5 // indirect
	github.com/peterbourgon/diskv v2.0.1+incompatible // indirect
	github.com/petermattis/goid v0.0.0-20260918085751-abfca077860b // indirect
	github.com/pmezard/go-difflib v1.0.1-0.20181226105442-5d4384ee4fb2 // indirect
	github.com/prometheus/client_model v0.6.3 // indirect
	github.com/prometheus/common v0.74.0 // indirect
	github.com/prometheus/procfs v0.22.0 // indirect
	github.com/spf13/cobra v1.10.2 // indirect
	github.com/spf13/pflag v1.0.10 // indirect
	github.com/tidwall/btree v1.8.2 // indirect
	github.com/x448/float16 v0.8.4 // indirect
	github.com/xlab/treeprint v1.2.0 // indirect
	go.opentelemetry.io/otel v1.47.0 // indirect
	go.opentelemetry.io/otel/trace v1.47.0 // indirect
	go.uber.org/multierr v1.11.0 // indirect
	go.yaml.in/yaml/v2 v2.4.5 // indirect
	golang.org/x/crypto v0.61.0 // indirect
	golang.org/x/exp v0.0.0-20261206190424-7640f1e0f9bf // indirect
	golang.org/x/mod v0.44.0 // indirect
	golang.org/x/net v0.65.0 // indirect
	golang.org/x/oauth2 v0.38.0 // indirect
	golang.org/x/sync v0.25.0 // indirect
	golang.org/x/sys v0.51.0 // indirect
	golang.org/x/term v0.49.0 // indirect
	golang.org/x/text v0.45.0 // indirect
	golang.org/x/time v0.16.0 // indirect
	golang.org/x/tools v0.54.0 // indirect
	google.golang.org/genproto/googleapis/api v0.0.0-20260817212433-ac3dfec99bb1 // indirect
	google.golang.org/genproto/googleapis/rpc v0.0.0-20261208174415-ec42e8b014cb // indirect
	google.golang.org/grpc v1.85.0 // indirect
	google.golang.org/protobuf v1.36.12 // indirect
	gopkg.in/evanphx/json-patch.v4 v4.13.0 // indirect
	gopkg.in/inf.v0 v0.9.1 // indirect
	k8s.io/apiextensions-apiserver v0.37.4 // indirect
	k8s.io/cloud-provider v0.37.4 // indirect
	k8s.io/controller-manager v0.37.4 // indirect
	k8s.io/csi-translation-lib v0.37.4 // indirect
	k8s.io/kube-openapi v0.0.0-20260721132016-d427ff9ee9ad // indirect
	k8s.io/utils v0.0.0-20260707023825-cf1189d6abe3 // indirect
	sigs.k8s.io/json v0.0.0-20250730193827-2d320260d730 // indirect
	sigs.k8s.io/kustomize/api v0.21.1 // indirect
	sigs.k8s.io/kustomize/kyaml v0.21.1 // indirect
	sigs.k8s.io/randfill v1.0.0 // indirect
	sigs.k8s.io/structured-merge-diff/v6 v6.4.2 // indirect
	sigs.k8s.io/yaml v1.6.0 // indirect
)

replace (
	k8s.io/api => k8s.io/api v0.37.4
	k8s.io/apiextensions-apiserver => k8s.io/apiextensions-apiserver v0.37.4
	k8s.io/apimachinery => k8s.io/apimachinery v0.37.4
	k8s.io/apiserver => k8s.io/apiserver v0.37.4
	k8s.io/cli-runtime => k8s.io/cli-runtime v0.37.4
	k8s.io/client-go => k8s.io/client-go v0.37.4
	k8s.io/cloud-provider => k8s.io/cloud-provider v0.37.4

	k8s.io/cluster-bootstrap => k8s.io/cluster-bootstrap v0.37.4
	k8s.io/component-base => k8s.io/component-base v0.37.4
	k8s.io/component-helpers => k8s.io/component-helpers v0.37.4
	k8s.io/controller-manager => k8s.io/controller-manager v0.37.4
	k8s.io/cri-api => k8s.io/cri-api v0.37.4
	k8s.io/cri-client => k8s.io/cri-client v0.37.4
	k8s.io/cri-streaming => k8s.io/cri-streaming v0.37.4
	k8s.io/csi-translation-lib => k8s.io/csi-translation-lib v0.37.4
	k8s.io/dynamic-resource-allocation => k8s.io/dynamic-resource-allocation v0.37.4
	k8s.io/endpointslice => k8s.io/endpointslice v0.37.4
	k8s.io/externaljwt => k8s.io/externaljwt v0.37.4
	k8s.io/klog/v2 => k8s.io/klog/v2 v2.140.0
	k8s.io/kube-aggregator => k8s.io/kube-aggregator v0.37.4
	k8s.io/kube-controller-manager => k8s.io/kube-controller-manager v0.37.4
	k8s.io/kube-proxy => k8s.io/kube-proxy v0.37.4
	k8s.io/kube-scheduler => k8s.io/kube-scheduler v0.37.4
	k8s.io/kubectl => k8s.io/kubectl v0.37.4
	k8s.io/kubelet => k8s.io/kubelet v0.37.4
	k8s.io/metrics => k8s.io/metrics v0.37.4
	k8s.io/mount-utils => k8s.io/mount-utils v0.37.4
	k8s.io/pod-security-admission => k8s.io/pod-security-admission v0.37.4
	k8s.io/sample-apiserver => k8s.io/sample-apiserver v0.37.4
)
