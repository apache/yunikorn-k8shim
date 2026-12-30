/*
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

	http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/
package common

import (
	"fmt"
	"testing"

	"gotest.tools/v3/assert"
	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	apis "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apiserver/pkg/util/feature"
	featuretest "k8s.io/component-base/featuregate/testing"
	k8res "k8s.io/component-helpers/resource"
	"k8s.io/kubernetes/pkg/features"

	"github.com/apache/yunikorn-k8shim/pkg/common/constants"
	"github.com/apache/yunikorn-k8shim/pkg/plugin/predicates"
	siCommon "github.com/apache/yunikorn-scheduler-interface/lib/go/common"
	"github.com/apache/yunikorn-scheduler-interface/lib/go/si"
)

func TestAdd(t *testing.T) {
	r1 := NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	r2 := NewResourceBuilder().
		AddResource(siCommon.Memory, 2).
		AddResource(siCommon.CPU, 2).
		Build()
	r := Add(r1, r2)
	assert.Equal(t, len(r.Resources), 2)
	assert.Equal(t, r.Resources[siCommon.Memory].Value, int64(3))
	assert.Equal(t, r.Resources[siCommon.CPU].Value, int64(3))

	r1 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		Build()
	r2 = NewResourceBuilder().
		AddResource(siCommon.Memory, 2).
		AddResource(siCommon.CPU, 2).
		Build()
	r = Add(r1, r2)
	assert.Equal(t, len(r.Resources), 2)
	assert.Equal(t, r.Resources[siCommon.Memory].Value, int64(3))
	assert.Equal(t, r.Resources[siCommon.CPU].Value, int64(2))

	r1 = nil
	r2 = nil
	r = Add(r1, r2)
	assert.Equal(t, len(r.Resources), 0)

	r1 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		Build()
	r2 = nil
	r = Add(r1, r2)
	assert.Equal(t, len(r.Resources), 1)
	assert.Equal(t, r.Resources[siCommon.Memory].Value, int64(1))

	r1 = nil
	r2 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		Build()
	r = Add(r1, r2)
	assert.Equal(t, len(r.Resources), 1)
	assert.Equal(t, r.Resources[siCommon.Memory].Value, int64(1))

	r1 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1024).
		AddResource(siCommon.CPU, 20).
		AddResource("nvidia.com/gpu", 2).
		AddResource("pods", 1).
		Build()
	r2 = NewResourceBuilder().
		AddResource(siCommon.Memory, 2048).
		AddResource(siCommon.CPU, 30).
		AddResource("nvidia.com/gpu", 3).
		AddResource("pods", 1).
		Build()
	r = Add(r1, r2)
	assert.Equal(t, len(r.Resources), 4)
	assert.Equal(t, r.Resources[siCommon.Memory].Value, int64(3072))
	assert.Equal(t, r.Resources[siCommon.CPU].Value, int64(50))
	assert.Equal(t, r.Resources["nvidia.com/gpu"].Value, int64(5))
	assert.Equal(t, r.Resources["pods"].Value, int64(2))
}

func TestEquals(t *testing.T) {
	r1 := NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	r2 := NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	assert.Equal(t, Equals(r1, r2), true)

	r1 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	r2 = NewResourceBuilder().
		AddResource(siCommon.Memory, 2).
		AddResource(siCommon.CPU, 1).
		Build()
	assert.Equal(t, Equals(r1, r2), false)

	r1 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		Build()
	r2 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	assert.Equal(t, Equals(r1, r2), false)

	r1 = nil
	r2 = nil
	assert.Equal(t, Equals(r1, r2), true)

	r1 = nil
	r2 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	assert.Equal(t, Equals(r1, r2), false)

	r1 = NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	r2 = nil
	assert.Equal(t, Equals(r1, r2), false)
}

//nolint:funlen
func TestParsePodResource(t *testing.T) {
	containers := make([]v1.Container, 0, 2)

	// container 01
	c1Resources := make(map[v1.ResourceName]resource.Quantity)
	c1Resources[v1.ResourceMemory] = resource.MustParse("500M")
	c1Resources[v1.ResourceCPU] = resource.MustParse("1")
	c1Resources["nvidia.com/gpu"] = resource.MustParse("1")
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: c1Resources,
		},
	})

	// container 02
	c2Resources := make(map[v1.ResourceName]resource.Quantity)
	c2Resources[v1.ResourceMemory] = resource.MustParse("1024M")
	c2Resources[v1.ResourceCPU] = resource.MustParse("2")
	c2Resources["nvidia.com/gpu"] = resource.MustParse("4")
	containers = append(containers, v1.Container{
		Name: "container-02",
		Resources: v1.ResourceRequirements{
			Requests: c2Resources,
		},
	})

	// pod
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	// verify we get aggregated resource from containers
	res := GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(1524*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(5))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	resK8s := siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	// Add pod OverHead
	overHeadResources := make(map[v1.ResourceName]resource.Quantity)
	overHeadResources[v1.ResourceMemory] = resource.MustParse("500M")
	overHeadResources[v1.ResourceCPU] = resource.MustParse("1")
	overHeadResources["nvidia.com/gpu"] = resource.MustParse("1")
	// Set pod OverHead
	pod.Spec.Overhead = overHeadResources
	// verify we get aggregated resource from containers
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(2024*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(4000))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(6))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{ExcludeOverhead: false}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	// test init container and container resource compare
	initContainers := make([]v1.Container, 0, 2)
	initc1Resources := make(map[v1.ResourceName]resource.Quantity)
	initc1Resources[v1.ResourceMemory] = resource.MustParse("4096M")
	initc1Resources[v1.ResourceCPU] = resource.MustParse("0.5")
	initc1Resources["nvidia.com/gpu"] = resource.MustParse("1")
	initContainers = append(initContainers, v1.Container{
		Name: "initcontainer-01",
		Resources: v1.ResourceRequirements{
			Requests: initc1Resources,
		},
	})

	initc2Resources := make(map[v1.ResourceName]resource.Quantity)
	initc2Resources[v1.ResourceMemory] = resource.MustParse("10000M")
	initc2Resources[v1.ResourceCPU] = resource.MustParse("5.12")
	initc2Resources["nvidia.com/gpu"] = resource.MustParse("4")
	initContainers = append(initContainers, v1.Container{
		Name: "initcontainer-02",
		Resources: v1.ResourceRequirements{
			Requests: initc2Resources,
		},
	})

	containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("2000M")
	containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("4.096")
	containers[0].Resources.Requests["nvidia.com/gpu"] = resource.MustParse("2")

	containers[1].Resources.Requests[v1.ResourceMemory] = resource.MustParse("5000M")
	containers[1].Resources.Requests[v1.ResourceCPU] = resource.MustParse("1.024")
	containers[1].Resources.Requests["nvidia.com/gpu"] = resource.MustParse("2")

	pod.ObjectMeta = apis.ObjectMeta{
		Name: "pod-resource-test-00002",
		UID:  "UID-00002",
	}
	pod.Spec = v1.PodSpec{
		Containers:     containers,
		InitContainers: initContainers,
	}
	// initcontainers
	// IC1{500mi, 1000m, 1}
	// IC2{5120mi, 10000m, 4}
	// sum of containers{5120mi, 7000m, 4}
	// C1{4096mi, 2000m, 2}
	// C2{1024mi, 5000m, 2}
	// result {5120mi, 10000m, 4}
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(10000000000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(5120))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(4))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	delete(containers[0].Resources.Requests, "nvidia.com/gpu")
	delete(containers[1].Resources.Requests, "nvidia.com/gpu")
	delete(initContainers[1].Resources.Requests, v1.ResourceCPU)
	delete(initContainers[1].Resources.Requests, "nvidia.com/gpu")
	pod.Spec = v1.PodSpec{
		Containers:     containers,
		InitContainers: initContainers,
	}
	// IC1{500mi, 1000m, 1}
	// IC2{0mi, 10000m}
	// sum of containers{5120mi, 7000m}
	// result {5120mi, 10000m, 1}
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(10000000000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(5120))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(1))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	// single restartable init container (sidecar) {mem,CPU}
	// IC1{10M, 1000mi}
	// C1{2000M, 4096mi}
	// C2{5000M, 1024mi}
	// sum of containers{7010M, 6120mi}
	initContainers = initContainers[:0]
	alwaysRestart := v1.ContainerRestartPolicyAlways
	smallResources := map[v1.ResourceName]resource.Quantity{
		v1.ResourceMemory: resource.MustParse("10M"),
		v1.ResourceCPU:    resource.MustParse("1"),
	}
	initContainers = append(initContainers, v1.Container{
		Name: "container-04",
		Resources: v1.ResourceRequirements{
			Requests: smallResources,
		},
		RestartPolicy: &alwaysRestart,
	})
	pod.Spec.InitContainers = initContainers
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(7010000000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(6120))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	// restartable + non-restartable init containers {mem,CPU}
	// C1{2000M, 4096mi}
	// C2{5000M, 1024mi}
	// IC1{10M, 1000mi} sidecar
	// IC2{10M, 1000mi} sidecar
	// IC3{4096M, 10000mi}
	// usage calculation:
	// When IC3 starts, necessary resource is Req1=IC1+IC2+IC3 {4116m, 12000mi}
	// After IC3 completed, necessary resource is Req2=IC1,IC2,C1,C2 {7020m, 7120mi}
	// Resource request for pod is max(Req1, Req2): {7020m, 12000m}
	initContainers = initContainers[:0]
	initContainers = append(initContainers, v1.Container{
		Name: "container-05",
		Resources: v1.ResourceRequirements{
			Requests: smallResources,
		},
		RestartPolicy: &alwaysRestart,
	})
	initContainers = append(initContainers, v1.Container{
		Name: "container-06",
		Resources: v1.ResourceRequirements{
			Requests: smallResources,
		},
		RestartPolicy: &alwaysRestart,
	})
	initContainers = append(initContainers, v1.Container{
		Name: "container-07",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("4096M"),
				v1.ResourceCPU:    resource.MustParse("10"),
			},
		},
	})
	pod.Spec.InitContainers = initContainers
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(7020000000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(12000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")
}

//nolint:funlen
func TestInitContainerPodResources(t *testing.T) {
	containers := make([]v1.Container, 0, 2)
	initContainers := make([]v1.Container, 0, 4)
	alwaysRestart := v1.ContainerRestartPolicyAlways

	// pod
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers:     containers,
			InitContainers: initContainers,
		},
	}

	// restartable + non-restartable init containers {mem,CPU}
	// IC1{1024M} sidecar
	// IC2{256M}
	// C1{512M}
	// usage calculation:
	// IC max is total(IC1, IC2): {1280M}
	// Resource request for pod is max(C1 + IC1, IC max): {1536M}
	initContainers = initContainers[:0]
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic1",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("1024M"),
			},
		},
		RestartPolicy: &alwaysRestart,
	})
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic2",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("256M"),
			},
		},
	})
	containers = containers[:0]
	containers = append(containers, v1.Container{
		Name: "container-main",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("512M"),
			},
		},
	})
	pod.Spec.InitContainers = initContainers
	pod.Spec.Containers = containers
	res := GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(1536000000))
	resK8s := siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	// restartable + non-restartable init containers {mem,CPU}
	// C1{512M, 1000m}
	// IC1{1024M, 1000m}
	// IC2{1024M, 1000m} sidecar
	// usage calculation:
	// When IC1 starts, necessary resource is Req1=IC1 {1024M, 1000m}
	// When IC2 starts, IC1 is finished necessary resource is Req2=IC2 {1024m, 1000m}
	// IC max is max(Req1, Req2): {1024M, 1000m}
	// Resource request for pod is max(C1 + IC2, IC max): {1536M, 2000m}
	initContainers = initContainers[:0]
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic1",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("1024M"),
				v1.ResourceCPU:    resource.MustParse("1"),
				"nvidia.com/gpu":  resource.MustParse("1"),
			},
		},
	})
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic2",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("1024M"),
				v1.ResourceCPU:    resource.MustParse("1"),
			},
		},
		RestartPolicy: &alwaysRestart,
	})
	containers = containers[:0]
	containers = append(containers, v1.Container{
		Name: "container-main",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("512M"),
				v1.ResourceCPU:    resource.MustParse("1"),
			},
		},
	})
	pod.Spec.InitContainers = initContainers
	pod.Spec.Containers = containers
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(1536000000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(2000))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")

	// restartable + non-restartable init containers {mem,CPU, GPU}
	// C1{512M, 1000m}
	// C1{512M, 1000m}
	// IC1{1024M, 1000m} sidecar
	// IC2{4096M, 1000m, 1GPU}
	// IC1{512M, 100m} sidecar
	// usage calculation:
	// When IC1 starts, necessary resource is Req1=IC1 {1024M, 1000m}
	// When IC2 starts, IC1 is sidecar resource is Req2=IC1+IC2 {5120M, 2000m, 1GPU}
	// when IC3 starts, IC1 is sidecar resource is Req3 not changed
	// IC max is max Req3: {5120m, 2000m, 1GPU}
	// Resource request for pod is max(C1 + C2 + IC1 + IC3, IC max): {5120M, 3100m, 1GPU}
	initContainers = initContainers[:0]
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic1",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("1024M"),
				v1.ResourceCPU:    resource.MustParse("1"),
			},
		},
		RestartPolicy: &alwaysRestart,
	})
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic2",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("4096M"),
				v1.ResourceCPU:    resource.MustParse("1"),
				"nvidia.com/gpu":  resource.MustParse("1"),
			},
		},
	})
	initContainers = append(initContainers, v1.Container{
		Name: "container-ic3",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("512"),
				v1.ResourceCPU:    resource.MustParse("100m"),
			},
		},
		RestartPolicy: &alwaysRestart,
	})
	containers = containers[:0]
	containers = append(containers, v1.Container{
		Name: "container-main1",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("512M"),
				v1.ResourceCPU:    resource.MustParse("1"),
			},
		},
	})
	containers = append(containers, v1.Container{
		Name: "container-main2",
		Resources: v1.ResourceRequirements{
			Requests: map[v1.ResourceName]resource.Quantity{
				v1.ResourceMemory: resource.MustParse("512M"),
				v1.ResourceCPU:    resource.MustParse("1"),
			},
		},
	})
	pod.Spec.InitContainers = initContainers
	pod.Spec.Containers = containers
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(5120000000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3100))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(1))
	resK8s = siResourceFromList(k8res.PodRequests(pod, k8res.PodResourcesOptions{}))
	assert.Assert(t, Equals(resK8s, res), "K8s pod resource request calculation yielded different results")
}

func siResourceFromList(list v1.ResourceList) *si.Resource {
	builder := NewResourceBuilder()
	for name, val := range list {
		if name == v1.ResourceCPU {
			builder.AddResource("vcore", val.MilliValue())
			continue
		}
		builder.AddResource(name.String(), val.Value())
	}

	builder.AddResource("pods", 1)
	return builder.Build()
}

func TestGetPodResourcesWithPodLevelRequests(t *testing.T) {
	// ensure required K8s feature gates are enabled
	predicates.EnableOptionalKubernetesFeatureGates()

	containers := make([]v1.Container, 0)

	// container 01
	c1Resources := make(map[v1.ResourceName]resource.Quantity)
	c1Resources[v1.ResourceMemory] = resource.MustParse("500M")
	c1Resources[v1.ResourceCPU] = resource.MustParse("1")
	c1Resources["nvidia.com/gpu"] = resource.MustParse("1")
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: c1Resources,
		},
	})

	// container 02
	c2Resources := make(map[v1.ResourceName]resource.Quantity)
	c2Resources[v1.ResourceMemory] = resource.MustParse("1024M")
	c2Resources[v1.ResourceCPU] = resource.MustParse("2")
	c2Resources["nvidia.com/gpu"] = resource.MustParse("4")
	containers = append(containers, v1.Container{
		Name: "container-02",
		Resources: v1.ResourceRequirements{
			Requests: c2Resources,
		},
	})

	// pod
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Resources: &v1.ResourceRequirements{
				Requests: map[v1.ResourceName]resource.Quantity{
					v1.ResourceMemory: resource.MustParse("128M"),
					v1.ResourceCPU:    resource.MustParse("5"),
					"invalid":         resource.MustParse("1"),
				},
			},
			Containers: containers,
		},
	}

	// verify cpu and memory overrides
	res := GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(128*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(5000))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(5))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	_, invalidOk := res.Resources["invalid"]
	assert.Assert(t, !invalidOk, "invalid should not be present")
}

func TestContainerShrinkWithStalePodStatus(t *testing.T) {
	requests := func(mem string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceMemory: resource.MustParse(mem)}
	}
	pod := &v1.Pod{
		ObjectMeta: apis.ObjectMeta{Generation: 3},
		Spec:       v1.PodSpec{Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: requests("100Mi")}}}},
		Status: v1.PodStatus{
			Phase: v1.PodRunning, ObservedGeneration: 3,
			AllocatedResources: requests("100Mi"),
			Resources:          &v1.ResourceRequirements{Requests: requests("200M")},
			ContainerStatuses: []v1.ContainerStatus{{
				Name: "app", AllocatedResources: requests("100Mi"),
				Resources: &v1.ResourceRequirements{Requests: requests("100Mi")},
			}},
		},
	}
	for _, tc := range []struct {
		name   string
		change func(*v1.Pod)
		want   int64
	}{
		{"settled", func(*v1.Pod) {}, 100 << 20},
		{"older generation", func(p *v1.Pod) { p.Status.ObservedGeneration-- }, 200000000},
		{"in progress", func(p *v1.Pod) {
			p.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue}}
		}, 200000000},
		{"deferred", func(p *v1.Pod) {
			p.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred}}
		}, 200000000},
		{"container still shrinking", func(p *v1.Pod) {
			p.Status.ContainerStatuses[0].Resources.Requests = requests("200M")
		}, 200000000},
		{"previous allocation still in use", func(p *v1.Pod) {
			p.Status.ContainerStatuses[0].Resources.Requests = requests("200M")
			p.Status.ContainerStatuses[0].AllocatedResources = requests("200M")
		}, 200000000},
		{"no container report", func(p *v1.Pod) { p.Status.ContainerStatuses = nil }, 200000000},
		{"missing memory", func(p *v1.Pod) {
			p.Status.ContainerStatuses[0].Resources.Requests = v1.ResourceList{}
			p.Status.ContainerStatuses[0].AllocatedResources = v1.ResourceList{}
		}, 200000000},
		{"explicit pod request", func(p *v1.Pod) {
			p.Spec.Resources = &v1.ResourceRequirements{Requests: requests("100Mi")}
		}, 200000000},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pod.DeepCopy()
			tc.change(p)
			before := p.DeepCopy()
			assert.Equal(t, GetPodResource(p).Resources[siCommon.Memory].GetValue(), tc.want)
			_, memory := PodResizeRequests(p)
			assert.Equal(t, memory, tc.want)
			assert.DeepEqual(t, p, before)
		})
	}
}

func TestGetPodResourcePodLevelResize(t *testing.T) {
	cpu := func(value string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceCPU: resource.MustParse(value)}
	}
	pod := &v1.Pod{Spec: v1.PodSpec{
		Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: cpu("250m")}}},
		Resources:  &v1.ResourceRequirements{Requests: cpu("1")},
		Overhead:   cpu("50m"),
	}}
	for _, tc := range []struct {
		name, allocated, applied, reason string
		want                             int64
	}{
		{"allocation pending", "1550m", "1300m", "", 1550},
		{"actuation pending", "1050m", "1300m", "", 1300},
		{"settled", "1050m", "1050m", "", 1050},
		{"infeasible", "550m", "550m", v1.PodReasonInfeasible, 550},
		{"deferred", "550m", "550m", v1.PodReasonDeferred, 1050},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := pod.DeepCopy()
			p.Status.AllocatedResources = cpu(tc.allocated)
			p.Status.Resources = &v1.ResourceRequirements{Requests: cpu(tc.applied)}
			if tc.reason != "" {
				p.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: tc.reason}}
			}
			before := p.DeepCopy()
			got := GetPodResource(p)
			assert.Equal(t, got.Resources[siCommon.CPU].GetValue(), tc.want)
			assert.Equal(t, got.Resources["pods"].GetValue(), int64(1))
			assert.DeepEqual(t, p, before)
		})
	}
}

func TestGetPodResourceInfeasiblePodMemory(t *testing.T) {
	const hugePages = v1.ResourceName("hugepages-2Mi")
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Resources: &v1.ResourceRequirements{Requests: v1.ResourceList{
				v1.ResourceMemory: resource.MustParse("0.5Gi"),
				hugePages:         resource.MustParse("4Mi"),
			}},
			Overhead: v1.ResourceList{v1.ResourceMemory: resource.MustParse("8Mi"), hugePages: resource.MustParse("2Mi")},
		},
		Status: v1.PodStatus{
			AllocatedResources: v1.ResourceList{v1.ResourceMemory: resource.MustParse("264Mi")},
			Resources:          &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("256Mi")}},
		},
	}
	before := pod.DeepCopy()
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.Memory].GetValue(), int64(520<<20))
	assert.DeepEqual(t, pod, before)

	pod.Status.Resize = v1.PodResizeStatusInfeasible
	got := GetPodResource(pod)
	assert.Equal(t, got.Resources[siCommon.Memory].GetValue(), int64(264<<20))
	assert.Equal(t, got.Resources[string(hugePages)].GetValue(), int64(6<<20))
}

func TestGetPodResourcePartialPodStatus(t *testing.T) {
	requests := v1.ResourceList{v1.ResourceCPU: resource.MustParse("500m"), v1.ResourceMemory: resource.MustParse("256Mi")}
	previous := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("512Mi")}
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: requests}}},
		},
		Status: v1.PodStatus{
			AllocatedResources: requests.DeepCopy(),
			Resources:          &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("256Mi")}},
			ContainerStatuses:  []v1.ContainerStatus{{Name: "app", AllocatedResources: requests.DeepCopy(), Resources: &v1.ResourceRequirements{Requests: previous}}},
		},
	}
	// With both pod reports available, Kubernetes uses the pod totals even
	// if the kubelet could not read back the applied CPU request.
	got := GetPodResource(pod)
	assert.Equal(t, got.Resources[siCommon.CPU].GetValue(), int64(500))
	assert.Equal(t, got.Resources[siCommon.Memory].GetValue(), int64(256<<20))
	pod.Status.Resources.Requests[v1.ResourceCPU] = resource.MustParse("0")
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.CPU].GetValue(), int64(500))
	pod.Status.Resources.Requests[v1.ResourceCPU] = resource.MustParse("800m")
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.CPU].GetValue(), int64(800))

	// Without an applied report, the container still supplies the old CPU.
	pod.Status.Resources = nil
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.CPU].GetValue(), int64(1000))

	// An allocation can precede application of a smaller pod budget.
	budget := v1.ResourceList{v1.ResourceCPU: resource.MustParse("600m")}
	pod.Spec.Resources = &v1.ResourceRequirements{Requests: budget}
	pod.Status.AllocatedResources = budget.DeepCopy()
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.CPU].GetValue(), int64(1000))
	pod.Status.AllocatedResources = nil
	pod.Status.Resources = &v1.ResourceRequirements{Requests: budget.DeepCopy()}
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.CPU].GetValue(), int64(600))
}

func TestGetPodResourceStaticBudgetOnRejectedResize(t *testing.T) {
	// A node without pod-level resize support reports only container values.
	// Rejecting the container memory increase must not shrink the pod CPU budget.
	current := v1.ResourceList{v1.ResourceCPU: resource.MustParse("250m"), v1.ResourceMemory: resource.MustParse("256Mi")}
	requests := current.DeepCopy()
	requests[v1.ResourceMemory] = resource.MustParse("512Mi")
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: requests}}},
			Resources:  &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}},
		},
		Status: v1.PodStatus{
			Conditions:        []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible}},
			ContainerStatuses: []v1.ContainerStatus{{Name: "app", AllocatedResources: current, Resources: &v1.ResourceRequirements{Requests: current}}},
		},
	}
	got := GetPodResource(pod)
	assert.Equal(t, got.Resources[siCommon.CPU].GetValue(), int64(1000))
	assert.Equal(t, got.Resources[siCommon.Memory].GetValue(), int64(256<<20))

	// Without a pod budget, preserve the request of a container still starting.
	pod.Spec.Resources = nil
	pod.Spec.Containers = append(pod.Spec.Containers, v1.Container{
		Name: "worker", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("750m")}},
	})
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, v1.ContainerStatus{
		Name: "worker", State: v1.ContainerState{Waiting: &v1.ContainerStateWaiting{Reason: "ContainerCreating"}},
	})
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.CPU].GetValue(), int64(1000))
}

func TestGetPodResourceRejectedDuringResize(t *testing.T) {
	requests := func(cpu, memory string) v1.ResourceList {
		return v1.ResourceList{v1.ResourceCPU: resource.MustParse(cpu), v1.ResourceMemory: resource.MustParse(memory)}
	}
	// An earlier CPU increase was allocated but has not yet taken effect.
	// The node rejects a subsequent memory increase and has no pod totals.
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: requests("1", "512Mi")}}},
			Overhead:   v1.ResourceList{v1.ResourceCPU: resource.MustParse("50m")},
		},
		Status: v1.PodStatus{
			Conditions: []v1.PodCondition{
				{Type: v1.PodResizeInProgress, Status: v1.ConditionTrue, ObservedGeneration: 2},
				{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible, ObservedGeneration: 3},
			},
			ContainerStatuses: []v1.ContainerStatus{{
				Name: "app", AllocatedResources: requests("1", "256Mi"),
				Resources: &v1.ResourceRequirements{Requests: requests("500m", "256Mi")},
			}},
		},
	}
	check := func(cpu, memoryMi int64) {
		t.Helper()
		before := pod.DeepCopy()
		got := GetPodResource(pod)
		assert.Equal(t, got.Resources[siCommon.CPU].GetValue(), cpu)
		assert.Equal(t, got.Resources[siCommon.Memory].GetValue(), memoryMi<<20)
		assert.DeepEqual(t, pod, before)
	}
	check(1050, 256)

	// With only an allocation, the rejected 512Mi must still be excluded.
	applied := pod.Status.ContainerStatuses[0].Resources
	pod.Status.ContainerStatuses[0].Resources = nil
	check(1050, 256)
	pod.Status.ContainerStatuses[0].Resources = applied

	// A worker still starting has no status yet. Keep its requested resources.
	pod.Spec.Containers = append(pod.Spec.Containers, v1.Container{
		Name: "worker", Resources: v1.ResourceRequirements{Requests: requests("750m", "128Mi")},
	})
	check(1800, 384)

	// With a matching decrease on the worker, both totals are 1750m before overhead.
	pod.Status.ContainerStatuses = append(pod.Status.ContainerStatuses, v1.ContainerStatus{
		Name: "worker", AllocatedResources: requests("750m", "128Mi"),
		Resources: &v1.ResourceRequirements{Requests: requests("1250m", "128Mi")},
	})
	check(1800, 384)
}

func TestGetPodResourceRejectedFirstRequest(t *testing.T) {
	memory := func(value string) v1.ResourceRequirements {
		return v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse(value)}}
	}
	app := memory("256Mi")
	pod := &v1.Pod{
		Spec: v1.PodSpec{Containers: []v1.Container{
			{Name: "app", Resources: app},
			{Name: "worker", Resources: memory("512Mi")},
		}},
		Status: v1.PodStatus{
			Conditions: []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible}},
			ContainerStatuses: []v1.ContainerStatus{
				{Name: "app", Resources: app.DeepCopy()},
				{Name: "worker", Resources: &v1.ResourceRequirements{}},
			},
		},
	}

	// The worker reported no requests before its first memory increase was denied.
	before := pod.DeepCopy()
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.Memory].GetValue(), int64(256<<20))
	assert.DeepEqual(t, pod, before)

	// A worker with no report at all may still be starting. Keep its request.
	pod.Status.ContainerStatuses[1].Resources = nil
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.Memory].GetValue(), int64(768<<20))
}

func TestGetPodResourceMixedResize(t *testing.T) {
	// With pod-level request defaulting disabled, only CPU has a pod budget.
	// A pod CPU budget must not mask a concurrent container memory increase.
	previous := v1.ResourceList{v1.ResourceCPU: resource.MustParse("600m"), v1.ResourceMemory: resource.MustParse("256Mi")}
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Resources: &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1250m")}},
			Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: v1.ResourceList{
				v1.ResourceCPU: resource.MustParse("500m"), v1.ResourceMemory: resource.MustParse("896Mi"),
			}}}},
		},
		Status: v1.PodStatus{
			AllocatedResources: previous.DeepCopy(),
			Resources:          &v1.ResourceRequirements{Requests: previous.DeepCopy()},
			Conditions:         []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonDeferred}},
		},
	}

	got := GetPodResource(pod)
	assert.Equal(t, got.Resources[siCommon.CPU].GetValue(), int64(1250))
	assert.Equal(t, got.Resources[siCommon.Memory].GetValue(), int64(896<<20))

	pod.Status.Conditions[0].Reason = v1.PodReasonInfeasible
	got = GetPodResource(pod)
	assert.Equal(t, got.Resources[siCommon.CPU].GetValue(), int64(600))
	assert.Equal(t, got.Resources[siCommon.Memory].GetValue(), int64(256<<20))
}

func TestGetPodResourceResizeWithClaim(t *testing.T) {
	featuretest.SetFeatureGateDuringTest(t, feature.DefaultFeatureGate, features.DRANodeAllocatableResources, true)
	claim := "device"
	delta := resource.MustParse("128Mi")
	old := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1"), v1.ResourceMemory: resource.MustParse("896Mi")}
	pod := &v1.Pod{
		Spec: v1.PodSpec{
			Resources:      &v1.ResourceRequirements{Requests: v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}},
			ResourceClaims: []v1.PodResourceClaim{{Name: claim, ResourceClaimName: &claim}},
			Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{
				Requests: v1.ResourceList{v1.ResourceMemory: resource.MustParse("896Mi")},
				Claims:   []v1.ResourceClaim{{Name: claim}},
			}}},
		},
		Status: v1.PodStatus{
			AllocatedResources: old,
			Resources:          &v1.ResourceRequirements{Requests: old.DeepCopy()},
			NodeAllocatableResourceClaimStatuses: []v1.NodeAllocatableResourceClaimStatus{{
				ResourceClaimName: claim, Mapping: []v1.NodeAllocatableMappedResources{{Name: v1.ResourceMemory, Quantity: &delta}},
			}},
		},
	}
	// The new container request happens to equal the old total including the claim.
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.Memory].GetValue(), int64(1024<<20))
	pod.Status.Conditions = []v1.PodCondition{{Type: v1.PodResizePending, Status: v1.ConditionTrue, Reason: v1.PodReasonInfeasible}}
	assert.Equal(t, GetPodResource(pod).Resources[siCommon.Memory].GetValue(), int64(896<<20))
}

func TestGetPodResourceStableAcrossCPUReadback(t *testing.T) {
	cpu := v1.ResourceList{v1.ResourceCPU: resource.MustParse("1")}
	applied := cpu.DeepCopy()
	applied[v1.ResourceMemory] = resource.MustParse("0")
	pod := &v1.Pod{
		Spec: v1.PodSpec{Containers: []v1.Container{{Name: "app", Resources: v1.ResourceRequirements{Requests: cpu}}}},
		Status: v1.PodStatus{
			AllocatedResources: cpu.DeepCopy(),
			Resources:          &v1.ResourceRequirements{},
			ContainerStatuses:  []v1.ContainerStatus{{Name: "app", AllocatedResources: cpu.DeepCopy(), Resources: &v1.ResourceRequirements{Requests: applied}}},
		},
	}

	// A runtime can report zero memory for a CPU-only container. Receiving
	// the first pod CPU reading must not trigger a new allocation update.
	legacy := pod.DeepCopy()
	legacy.Status.AllocatedResources = nil
	legacy.Status.Resources = nil
	before := GetPodResource(pod)
	assert.Assert(t, Equals(GetPodResource(legacy), before))
	pod.Status.Resources.Requests = cpu.DeepCopy()
	after := GetPodResource(pod)
	assert.Assert(t, Equals(before, after))
	assert.Equal(t, after.Resources[siCommon.CPU].GetValue(), int64(1000))
}

//nolint:funlen
func TestGetPodResourcesWithInPlacePodVerticalScaling(t *testing.T) {
	// ensure required K8s feature gates are enabled
	predicates.EnableOptionalKubernetesFeatureGates()

	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: []v1.Container{
				{
					Name: "container-01",
					Resources: v1.ResourceRequirements{
						Requests: map[v1.ResourceName]resource.Quantity{
							v1.ResourceMemory: resource.MustParse("1000M"),
							v1.ResourceCPU:    resource.MustParse("1"),
						},
					},
				},
				{
					Name: "container-02",
					Resources: v1.ResourceRequirements{
						Requests: map[v1.ResourceName]resource.Quantity{
							v1.ResourceMemory: resource.MustParse("2000M"),
							v1.ResourceCPU:    resource.MustParse("2"),
						},
					},
				},
			},
		},
		Status: v1.PodStatus{
			ContainerStatuses: nil,
			Resize:            "",
		},
	}

	// verify we get aggregated resource from containers
	res := GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(3000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// validate with empty ContainerStatuses
	pod.Status.ContainerStatuses = []v1.ContainerStatus{}
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(3000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// validate with empty resources
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "container-01", AllocatedResources: nil, Resources: nil},
		{Name: "container-02", AllocatedResources: nil, Resources: nil},
	}
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(3000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// simulate the pod moving to running state by setting assigned resources to the same values
	pod.Status.ContainerStatuses = []v1.ContainerStatus{
		{Name: "container-01", AllocatedResources: pod.Spec.Containers[0].Resources.Requests.DeepCopy(), Resources: pod.Spec.Containers[0].Resources.DeepCopy()},
		{Name: "container-02", AllocatedResources: pod.Spec.Containers[1].Resources.Requests.DeepCopy(), Resources: pod.Spec.Containers[1].Resources.DeepCopy()},
	}
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(3000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// simulate a proposed pod resize (memory up, cpu down)
	pod.Status.Resize = ""
	pod.Spec.Containers[0].Resources.Requests[v1.ResourceMemory] = resource.MustParse("2000M")
	pod.Spec.Containers[0].Resources.Requests[v1.ResourceCPU] = resource.MustParse("500m")
	pod.Spec.Containers[1].Resources.Requests[v1.ResourceMemory] = resource.MustParse("4000M")
	pod.Spec.Containers[1].Resources.Requests[v1.ResourceCPU] = resource.MustParse("1")
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(6000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// simulate an infeasible pod resize
	pod.Status.Resize = v1.PodResizeStatusInfeasible
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(3000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// same, but using conditions only (simulates post-alpha behavior)
	pod.Status.Resize = ""
	pod.Status.Conditions = []v1.PodCondition{{Type: constants.PodStatusPodResizePending, Status: v1.ConditionTrue, Reason: string(v1.PodResizeStatusInfeasible)}}
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(3000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// simulate an in-progress pod resize
	pod.Status.Resize = v1.PodResizeStatusInProgress
	pod.Status.Conditions = []v1.PodCondition{{Type: constants.PodStatusPodResizing, Status: constants.True}}
	pod.Status.ContainerStatuses[0].AllocatedResources = pod.Spec.Containers[0].Resources.Requests.DeepCopy()
	pod.Status.ContainerStatuses[1].AllocatedResources = pod.Spec.Containers[1].Resources.Requests.DeepCopy()
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(6000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(3000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// simulate a completed pod resize
	pod.Status.Resize = ""
	pod.Status.Conditions = []v1.PodCondition{}
	pod.Status.ContainerStatuses[0].Resources = pod.Spec.Containers[0].Resources.DeepCopy()
	pod.Status.ContainerStatuses[1].Resources = pod.Spec.Containers[1].Resources.DeepCopy()
	res = GetPodResource(pod)
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(6000*1000*1000))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(1500))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
}

func TestBestEffortPod(t *testing.T) {
	resources := make(map[v1.ResourceName]resource.Quantity)
	containers := make([]v1.Container, 0)
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: resources,
		},
	})

	// pod, no resources requested
	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	// best effort pod all resources are nil or zero
	res := GetPodResource(pod)
	assert.Equal(t, len(res.Resources), 1)
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// Add a resource to existing container (other than mem)
	resources[v1.ResourceCPU] = resource.MustParse("1")

	res = GetPodResource(pod)
	assert.Equal(t, len(res.Resources), 2)
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(1000))
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))

	// reset the cpu request to zero and add memory
	resources[v1.ResourceMemory] = resource.MustParse("0")
	resources[v1.ResourceCPU] = resource.MustParse("0")

	res = GetPodResource(pod)
	assert.Equal(t, len(res.Resources), 3)
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	assert.Equal(t, res.Resources[siCommon.CPU].GetValue(), int64(0))
	assert.Equal(t, res.Resources[siCommon.Memory].GetValue(), int64(0))
}

func TestGPUOnlyResources(t *testing.T) {
	containers := make([]v1.Container, 0)

	// container 01
	c1Resources := make(map[v1.ResourceName]resource.Quantity)
	c1Resources[v1.ResourceName("nvidia.com/gpu")] = resource.MustParse("1")
	containers = append(containers, v1.Container{
		Name: "container-01",
		Resources: v1.ResourceRequirements{
			Requests: c1Resources,
		},
	})

	pod := &v1.Pod{
		TypeMeta: apis.TypeMeta{
			Kind:       "Pod",
			APIVersion: "v1",
		},
		ObjectMeta: apis.ObjectMeta{
			Name: "pod-resource-test-00001",
			UID:  "UID-00001",
		},
		Spec: v1.PodSpec{
			Containers: containers,
		},
	}

	res := GetPodResource(pod)
	assert.Equal(t, len(res.Resources), 2)
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(1))

	c1Resources[v1.ResourceName("nvidia.com/gpu")] = resource.MustParse("0")
	res = GetPodResource(pod)
	assert.Equal(t, len(res.Resources), 2)
	assert.Equal(t, res.Resources["pods"].GetValue(), int64(1))
	assert.Equal(t, res.Resources["nvidia.com/gpu"].GetValue(), int64(0))
}

func TestNodeResource(t *testing.T) {
	nodeCapacity := make(map[v1.ResourceName]resource.Quantity)
	nodeCapacity[v1.ResourceCPU] = resource.MustParse("14500m")
	result := GetNodeResource(&v1.NodeStatus{
		Allocatable: nodeCapacity,
	})

	assert.Equal(t, result.Resources[siCommon.CPU].GetValue(), int64(14500))
}

func TestIsZero(t *testing.T) {
	r := NewResourceBuilder().
		AddResource(siCommon.Memory, 1).
		AddResource(siCommon.CPU, 1).
		Build()
	assert.Equal(t, IsZero(r), false)

	r = NewResourceBuilder().
		AddResource(siCommon.CPU, 0).
		Build()
	assert.Equal(t, IsZero(r), true)

	r = NewResourceBuilder().
		AddResource(siCommon.Memory, 0).
		AddResource(siCommon.CPU, 0).
		Build()
	assert.Equal(t, IsZero(r), true)

	r = NewResourceBuilder().
		AddResource(siCommon.Memory, 0).
		AddResource(siCommon.CPU, 1).
		Build()
	assert.Equal(t, IsZero(r), false)

	assert.Equal(t, IsZero(nil), true)

	r = &si.Resource{}
	assert.Equal(t, IsZero(r), true)
}

func TestSub(t *testing.T) {
	// simple case (nil checks)
	result := Sub(nil, nil)
	if result == nil || len(result.Resources) != 0 {
		t.Errorf("sub nil resources did not return zero resource: %v", result)
	}

	// empty resources
	left := NewResourceBuilder().Build()
	result = Sub(left, nil)
	if result == nil || len(result.Resources) != 0 || result != left {
		t.Errorf("sub Zero resource (right) did not return cloned resource: %v", result)
	}

	// simple empty resources
	res1 := NewResourceBuilder().
		AddResource("a", 5).
		Build()
	result = Sub(left, res1)

	expected := NewResourceBuilder().
		AddResource("a", -5).
		Build()
	if !Equals(result, expected) {
		t.Errorf("sub failed expected %v, actual %v", expected, result.Resources)
	}

	// complex case: just checking the resource merge, values check is secondary
	res1 = NewResourceBuilder().
		AddResource("a", 0).
		AddResource("b", 1).
		Build()
	res2 := NewResourceBuilder().
		AddResource("a", 1).
		AddResource("c", 0).
		AddResource("d", -1).
		Build()
	res3 := Sub(res1, res2)

	expected = NewResourceBuilder().
		AddResource("a", -1).
		AddResource("b", 1).
		AddResource("c", 0).
		AddResource("d", 1).
		Build()

	if !Equals(res3, expected) {
		t.Errorf("sub failed expected %v, actual %v", expected, res3.Resources)
	}
}

func TestParseResourceString(t *testing.T) {
	testCases := []struct {
		cpu          string
		mem          string
		cpuExist     bool
		memoryExist  bool
		expectCPU    int64
		expectMemory int64
	}{
		// empty values
		{"", "", false, false, 0, 0},
		// cpu values
		{"1", "", true, false, 1000, 0},
		{"0.5", "", true, false, 500, 0},
		{"0.33", "", true, false, 330, 0},
		{"1000", "", true, false, 1000000, 0},
		{"-10", "", true, false, -10000, 0},
		{"100m", "", true, false, 100, 0},
		// memory values
		{"", "65536", false, true, 0, 65536},
		{"", "129M", false, true, 0, 129 * 1000 * 1000},
		{"", "123Mi", false, true, 0, 123 * 1024 * 1024},
		{"", "128974848", false, true, 0, 128974848},
		{"", "1G", false, true, 0, 1000 * 1000 * 1000},
		{"", "1Gi", false, true, 0, 1024 * 1024 * 1024},
		{"", "1T", false, true, 0, 1000 * 1000 * 1000 * 1000},
		{"", "1P", false, true, 0, 1000 * 1000 * 1000 * 1000 * 1000},
		{"", "1E", false, true, 0, 1000 * 1000 * 1000 * 1000 * 1000 * 1000},
		// cpu and memory
		{"0.5", "64M", true, true, 500, 64 * 1000 * 1000},
		// parsing error on cpu
		{"xyz", "64M", false, false, 0, 0},
		// parsing error on memory
		{"100m", "64MiB", false, false, 0, 0},
		// parsing failed for both cpu and memory
		{"xyz", "64MiB", false, false, 0, 0},
	}

	for _, tc := range testCases {
		t.Run(fmt.Sprintf("cpu: %s, memory: %s", tc.cpu, tc.mem), func(t *testing.T) {
			siResource := ParseResource(tc.cpu, tc.mem)
			cpuRes, hasCPU := siResource.GetResources()[siCommon.CPU]
			assert.Equal(t, hasCPU, tc.cpuExist)
			assert.Equal(t, cpuRes.GetValue(), tc.expectCPU)
			memRes, hasMem := siResource.GetResources()[siCommon.Memory]
			assert.Equal(t, hasMem, tc.memoryExist)
			assert.Equal(t, memRes.GetValue(), tc.expectMemory)
		})
	}
}

func TestGetResource(t *testing.T) {
	tests := []struct {
		name        string
		resMap      map[string]string
		expectedRes map[string]int64
	}{
		{
			name:        "empty resMap",
			resMap:      map[string]string{},
			expectedRes: map[string]int64{},
		},
		{
			name: "single resource",
			resMap: map[string]string{
				v1.ResourceCPU.String(): "100m",
			},
			expectedRes: map[string]int64{
				siCommon.CPU: 100,
			},
		},
		{
			name: "multiple resources",
			resMap: map[string]string{
				v1.ResourceCPU.String():    "1",
				v1.ResourceMemory.String(): "1G",
			},
			expectedRes: map[string]int64{
				siCommon.CPU:    1000,
				siCommon.Memory: 1000 * 1000 * 1000,
			},
		},
		{
			name: "invalid cpu resources",
			resMap: map[string]string{
				v1.ResourceCPU.String(): "xyz",
			},
			expectedRes: nil,
		},
		{
			name: "invalid memory resources",
			resMap: map[string]string{
				v1.ResourceMemory.String(): "64MiB",
			},
			expectedRes: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actualRes := GetResource(tt.resMap)
			if tt.expectedRes == nil {
				assert.Assert(t, actualRes == nil)
			} else {
				assert.Equal(t, len(actualRes.Resources), len(tt.expectedRes))
				if len(tt.expectedRes) > 0 {
					for name, value := range tt.expectedRes {
						assert.Equal(t, actualRes.Resources[name].GetValue(), value)
					}
				}
			}
		})
	}
}

func TestGetTGResource(t *testing.T) {
	tests := []struct {
		name        string
		resMap      map[string]resource.Quantity
		members     int64
		expectedRes map[string]int64
	}{
		{
			name:    "empty resMap",
			resMap:  map[string]resource.Quantity{},
			members: 2,
			expectedRes: map[string]int64{
				"pods": 2,
			},
		},
		{
			name: "single resource",
			resMap: map[string]resource.Quantity{
				v1.ResourceCPU.String(): resource.MustParse("100m"),
			},
			members: 2,
			expectedRes: map[string]int64{
				"pods":       2,
				siCommon.CPU: 2 * 100,
			},
		},
		{
			name: "multiple resources",
			resMap: map[string]resource.Quantity{
				v1.ResourceCPU.String():    resource.MustParse("1"),
				v1.ResourceMemory.String(): resource.MustParse("1G"),
			},
			members: 2,
			expectedRes: map[string]int64{
				"pods":          2,
				siCommon.CPU:    2 * 1000,
				siCommon.Memory: 2 * 1000 * 1000 * 1000,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			actualRes := GetTGResource(tt.resMap, tt.members)
			assert.Equal(t, len(actualRes.Resources), len(tt.expectedRes))
			for name, value := range tt.expectedRes {
				assert.Equal(t, actualRes.Resources[name].GetValue(), value)
			}
		})
	}
}
